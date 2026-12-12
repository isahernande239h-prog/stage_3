"""Ingestion and indexing benchmark: submits a set of books and measures how fast they are crawled
and indexed by the whole cluster.

    python bench/ingest.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-ing-r1 [--first 400]

The cluster must be fresh (no books yet). The script polls GET /internal/tasks every 0.25 s with its
own clock, so the times don't depend on the clocks of the machines:
- ingestion completion point: every book is CRAWLED (or later) or FAILED;
- indexing completion point: every book is INDEXED or FAILED (the update is published);
- searchable point: every search backend sees all the indexed books. In design B this is almost the
  indexing point; in design A each replica still has to apply the updates, so it can come later.
Rates: documents/s for both, plus tokens/s and postings/s for indexing (same unit in paired runs).

Output in results/<run-id>/: ingest.json (summary), timeline.csv (task counts over time),
tasks.json (final state of every task: who crawled and who indexed it) and matrix.csv
(node-by-task counts).
"""
import argparse
import csv
import time
from collections import Counter

from lib import (any_worker, get, ids_from, load, log, post, register_run, run_dir, try_get, worker_url, workers,
                 write_json, REPO)


def is_search(w):
    return any(r in ("search", "all") for r in w["roles"].split(","))


def visible(w):
    """Books the backend can answer for (its local copy in design A, the catalog in design B)."""
    s = try_get(worker_url(w) + "/internal/status", timeout=2)
    if not s:
        return -1
    return s["index"].get("books_local", s["index"].get("books_in_catalog", -1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--ids", default=str(REPO / "bench" / "corpus_ids.txt"))
    ap.add_argument("--first", type=int, default=0)
    ap.add_argument("--timeout", type=float, default=1800)
    ap.add_argument("--notes", default="")
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)
    ids = ids_from(a.ids, a.first)
    api = any_worker(cfg)

    before = get(api + "/internal/tasks")
    if before["total"]:
        raise SystemExit(f"the cluster already has {before['total']} tasks: start from a fresh deployment")

    backends = [w for w in workers(cfg) if is_search(w)]
    rows, t_crawled, t_indexed, t_visible = [], None, None, None
    t0 = time.time()
    post(api + "/internal/tasks", {"book_ids": ids})
    log(f"submitted {len(ids)} books in {time.time() - t0:.2f} s")
    while time.time() - t0 < a.timeout:
        c = try_get(api + "/internal/tasks", timeout=5) or try_get(any_worker(cfg) + "/internal/tasks", timeout=5)
        t = time.time() - t0
        seen = {f"visible_{w['id']}": visible(w) for w in backends}
        rows.append({"t_s": round(t, 3), **c, **seen})
        crawled = c["crawled"] + c["indexing"] + c["indexed"] + c["failed"]
        if t_crawled is None and crawled == len(ids):
            t_crawled = t
            log(f"all crawled at {t:.1f} s")
        if t_indexed is None and c["indexed"] + c["failed"] == len(ids):
            t_indexed = t
            log(f"all indexed at {t:.1f} s")
        if t_indexed is not None and all(v == c["indexed"] for v in seen.values()):
            t_visible = t
            log(f"all backends see {c['indexed']} books at {t:.1f} s")
            break
        time.sleep(0.25)
    if t_visible is None:
        raise SystemExit("timed out")

    with open(out / "timeline.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        wr.writeheader()
        wr.writerows(rows)

    tasks = get(api + "/internal/tasks/all", timeout=30)
    write_json(out / "tasks.json", tasks)
    # cost of the data replicas: size of each local copy (A) or memory of the postings and backups (B),
    # heap and threads of every worker, and the partitions (and backups) each one holds
    write_json(out / "status.json", {w["id"]: try_get(worker_url(w) + "/internal/status", timeout=5)
                                     for w in workers(cfg)})
    write_json(out / "placement.json", {w["id"]: try_get(worker_url(w) + "/internal/placement", timeout=10)
                                        for w in workers(cfg)})
    summary = get(worker_url(backends[0]) + "/internal/index/summary", timeout=30)
    crawl_by = Counter(t["crawledBy"] for t in tasks if t["state"] == "INDEXED")
    index_by = Counter(t["indexedBy"] for t in tasks if t["state"] == "INDEXED")
    with open(out / "matrix.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["worker", "node", "crawl_tasks", "index_tasks", "example_crawl_task", "example_index_task"])
        for w in workers(cfg):
            ex_c = next((t["crawlTask"] for t in tasks if t.get("crawledBy") == w["id"]), "")
            ex_i = next((t["indexTask"] for t in tasks if t.get("indexedBy") == w["id"]), "")
            wr.writerow([w["id"], w["node"], crawl_by.get(w["id"], 0), index_by.get(w["id"], 0), ex_c, ex_i])

    failed = [t for t in tasks if t["state"] == "FAILED"]
    ok = len(ids) - len(failed)
    result = {
        "run_id": a.run_id, "design": cfg["design"], "books": len(ids), "indexed": ok, "failed": len(failed),
        "failed_reasons": dict(Counter(t["error"] for t in failed)),
        "ingestion_s": round(t_crawled, 2), "indexing_s": round(t_indexed, 2), "searchable_s": round(t_visible, 2),
        "ingestion_docs_per_s": round(ok / t_crawled, 2),
        "indexing_docs_per_s": round(ok / t_indexed, 2),
        "searchable_docs_per_s": round(ok / t_visible, 2),
        "indexing_tokens_per_s": round(summary["tokens"] / t_indexed),
        "indexing_postings_per_s": round(summary["postings"] / t_indexed),
        "tokens": summary["tokens"], "postings": summary["postings"], "index_digest": summary["digest"],
        "crawl_by_worker": dict(crawl_by), "index_by_worker": dict(index_by),
        "workers": [w["id"] for w in workers(cfg)],
    }
    write_json(out / "ingest.json", result)
    register_run(a.run_id, cfg, "ingest", {"books": len(ids)}, a.notes)
    log(f"ingestion {result['ingestion_docs_per_s']} docs/s, indexing {result['indexing_docs_per_s']} docs/s "
        f"({result['indexing_postings_per_s']} postings/s), searchable everywhere "
        f"{result['searchable_docs_per_s']} docs/s, {len(failed)} failed")
    for w in workers(cfg):
        s = try_get(worker_url(w) + "/internal/index/summary", timeout=10)
        if s:
            log(f"  {w['id']}: sees {s['books']} books, digest {s['digest']}")


if __name__ == "__main__":
    main()

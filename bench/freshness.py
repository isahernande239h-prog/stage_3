"""Index freshness: time from a completed index update until every eligible backend returns it.

    python bench/freshness.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-fresh --skip 380 --books 20

Takes books of the corpus that are not indexed yet (after the first --skip), submits them one at a
time and, with this machine's clock:
- t_indexed: the task reaches INDEXED (polled every 20 ms), i.e. the update is published;
- t_visible(w): GET /books/<id> on worker w answers 200 (polled every 10 ms on every ready worker).
freshness = t_visible - t_indexed, per book and backend. In design A it is the time a replica takes
to apply the update; in design B the time the catalog entry takes to reach that member.
"""
import argparse
import csv
import statistics
import time
import urllib.error
import urllib.request

from lib import (REPO, any_worker, get, ids_from, load, log, post, register_run, run_dir, try_get, worker_url,
                 workers, write_json)


def status(url):
    try:
        with urllib.request.urlopen(url, timeout=1) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except (urllib.error.URLError, OSError):
        return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--ids", default=str(REPO / "bench" / "corpus_ids.txt"))
    ap.add_argument("--skip", type=int, required=True, help="books already indexed (the first N of --ids)")
    ap.add_argument("--books", type=int, default=20)
    ap.add_argument("--notes", default="")
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)
    api = any_worker(cfg)
    ids = ids_from(a.ids)[a.skip:a.skip + a.books]
    backends = [w for w in workers(cfg) if (try_get(worker_url(w) + "/internal/ready") or {}).get("ready")]
    log(f"{len(ids)} books, backends {[w['id'] for w in backends]}")
    rows = []
    for book in ids:
        t_submit = time.time()
        post(api + "/internal/tasks", {"book_ids": [book]})
        while True:
            t = try_get(f"{api}/internal/tasks/{book}", timeout=2)
            if t and t["state"] in ("INDEXED", "FAILED"):
                break
            time.sleep(0.02)
        t_indexed = time.time()
        if t["state"] == "FAILED":
            log(f"book {book} failed ({t['error']}), skipped")
            continue
        pending = {w["id"]: worker_url(w) for w in backends}
        while pending and time.time() - t_indexed < 60:
            for wid, url in list(pending.items()):
                if status(f"{url}/books/{book}") == 200:
                    rows.append({"book_id": book, "worker": wid, "indexed_by": t["indexedBy"],
                                 "submit_to_indexed_ms": round((t_indexed - t_submit) * 1000, 1),
                                 "freshness_ms": round((time.time() - t_indexed) * 1000, 1)})
                    del pending[wid]
            time.sleep(0.01)
        for wid in pending:
            rows.append({"book_id": book, "worker": wid, "indexed_by": t["indexedBy"],
                         "submit_to_indexed_ms": round((t_indexed - t_submit) * 1000, 1), "freshness_ms": None})
    with open(out / "freshness.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        wr.writeheader()
        wr.writerows(rows)
    fr = sorted(r["freshness_ms"] for r in rows if r["freshness_ms"] is not None)
    # the time until the LAST backend sees the book is what matters for "all eligible backends"
    worst = [max(r["freshness_ms"] for r in rows if r["book_id"] == b and r["freshness_ms"] is not None)
             for b in {r["book_id"] for r in rows}]
    summary = {"run_id": a.run_id, "design": cfg["design"], "books": len({r["book_id"] for r in rows}),
               "backends": [w["id"] for w in backends], "never_visible": sum(r["freshness_ms"] is None for r in rows),
               "freshness_mean_ms": round(statistics.mean(fr), 1), "freshness_p95_ms": fr[int(0.95 * (len(fr) - 1))],
               "freshness_max_ms": fr[-1], "all_backends_mean_ms": round(statistics.mean(worst), 1),
               "all_backends_max_ms": max(worst),
               "submit_to_indexed_mean_ms": round(statistics.mean(r["submit_to_indexed_ms"] for r in rows), 1)}
    write_json(out / "freshness.json", summary)
    register_run(a.run_id, cfg, "freshness", {"books": a.books, "skip": a.skip}, a.notes)
    log(f"freshness mean {summary['freshness_mean_ms']} ms, p95 {summary['freshness_p95_ms']} ms, "
        f"all backends {summary['all_backends_mean_ms']} ms (max {summary['all_backends_max_ms']})")


if __name__ == "__main__":
    main()

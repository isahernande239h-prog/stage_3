"""Data integrity check: nothing lost, nothing duplicated, nothing stale.

    python bench/integrity.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-int --first 380 \
        --cache ~/bd_work/raw_cache --expected bench/expected_380.json

For the books that were submitted (the first --first of --ids) it checks, with the internal API:
- tasks: every book has a task and it is final (INDEXED or FAILED); none is stuck in between;
- documents: every indexed book still has its document in the cluster, the document is intact
  (its content checksum matches) and, with --cache, the raw checksum is the one of the original file;
- publication: every indexed book is published with the version of its task, and nothing that is
  not indexed is published;
- backends: every ready search backend sees the same books with the same metadata (index digest);
- queries: with --expected, every backend gives the reference results, and no result list repeats
  a book.
The script exits with code 1 if anything is wrong. fault.py calls check() after each experiment.
"""
import argparse
import hashlib
import json
import sys
import urllib.parse
from collections import Counter
from pathlib import Path

from lib import REPO, any_worker, get, ids_from, load, log, queries, register_run, run_dir, try_get, worker_url, \
    workers, write_json


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ready_backends(cfg):
    return [w for w in workers(cfg) if (try_get(worker_url(w) + "/internal/ready", timeout=2) or {}).get("ready")]


def check(cfg, ids, cache=None, expected=None, limit=10):
    api = any_worker(cfg)
    problems = []
    tasks = {t["bookId"]: t for t in get(api + "/internal/tasks/all", timeout=30)}
    states = Counter(t["state"] for i, t in tasks.items() if i in ids)
    missing_tasks = [i for i in ids if i not in tasks]
    not_final = [i for i in ids if i in tasks and tasks[i]["state"] not in ("INDEXED", "FAILED")]
    failed = {i: tasks[i]["error"] for i in ids if i in tasks and tasks[i]["state"] == "FAILED"}
    indexed = [i for i in ids if i in tasks and tasks[i]["state"] == "INDEXED"]
    if missing_tasks:
        problems.append(f"{len(missing_tasks)} books without a task")
    if not_final:
        problems.append(f"{len(not_final)} tasks not finished")

    lost_docs, corrupt_docs, wrong_raw = [], [], []
    for i in indexed:
        d = try_get(f"{api}/internal/documents/{i}", timeout=5)
        if d is None:
            lost_docs.append(i)
            continue
        if not d["intact"]:
            corrupt_docs.append(i)
        if cache:
            f = Path(cache).expanduser() / f"pg{i}.txt"
            if f.exists() and sha256_file(f) != d["raw_sha256"]:
                wrong_raw.append(i)
    for name, lst in (("documents lost", lost_docs), ("documents corrupt", corrupt_docs),
                      ("documents differ from the original file", wrong_raw)):
        if lst:
            problems.append(f"{len(lst)} {name}")

    published = {int(k): v for k, v in get(api + "/internal/published/all", timeout=30).items()}
    not_published = [i for i in indexed if i not in published]
    wrong_version = [i for i in indexed if i in published and published[i] != tasks[i]["version"]]
    published_not_indexed = [i for i in published if tasks.get(i, {}).get("state") != "INDEXED"]
    for name, lst in (("indexed books not published", not_published),
                      ("published versions different from the task", wrong_version),
                      ("published books that are not indexed", published_not_indexed)):
        if lst:
            problems.append(f"{len(lst)} {name}")

    backends = ready_backends(cfg)
    summaries = {w["id"]: get(worker_url(w) + "/internal/index/summary", timeout=30) for w in backends}
    digests = Counter(s["digest"] for s in summaries.values())
    reference_digest = digests.most_common(1)[0][0] if digests else None
    stale = {wid: s["books"] for wid, s in summaries.items()
             if s["books"] != len(published) or s["digest"] != reference_digest}
    if not backends:
        problems.append("no ready search backend")
    if stale:
        problems.append(f"backends with a different index: {stale}")

    query_diffs, repeated = [], []
    if expected:
        for w in backends:
            for q in queries():
                r = get(f"{worker_url(w)}/search?limit={limit}&q={urllib.parse.quote(q)}", timeout=10)
                got = [x["book_id"] for x in r["results"]]
                if got != expected.get(q):
                    query_diffs.append({"worker": w["id"], "query": q})
                if len(got) != len(set(got)):
                    repeated.append({"worker": w["id"], "query": q})
        if query_diffs:
            problems.append(f"{len(query_diffs)} answers different from the reference")
        if repeated:
            problems.append(f"{len(repeated)} answers with a repeated book")

    return {
        "ok": not problems, "problems": problems, "books": len(ids), "task_states": dict(states),
        "failed": failed, "missing_tasks": missing_tasks, "not_final": not_final,
        "documents_checked": len(indexed), "documents_lost": lost_docs, "documents_corrupt": corrupt_docs,
        "documents_differ_from_source": wrong_raw, "raw_checked_against_source": bool(cache),
        "published": len(published), "not_published": not_published, "wrong_version": wrong_version,
        "published_not_indexed": published_not_indexed,
        "reindexed": sorted(i for i in indexed if not tasks[i]["indexTask"].endswith("-1")),
        "backends": summaries, "stale_backends": stale,
        "queries_checked": bool(expected), "query_differences": query_diffs, "repeated_results": repeated,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id")
    ap.add_argument("--ids", default=str(REPO / "bench" / "corpus_ids.txt"))
    ap.add_argument("--first", type=int, default=0)
    ap.add_argument("--cache", help="folder with the original pg<id>.txt files (to check the raw checksums)")
    ap.add_argument("--expected", help="reference results saved with equivalence.py --save")
    a = ap.parse_args()
    cfg = load(a.config)
    expected = json.load(open(a.expected)) if a.expected else None
    report = check(cfg, ids_from(a.ids, a.first), a.cache, expected)
    if a.run_id:
        write_json(run_dir(a.run_id) / "integrity.json", report)
        register_run(a.run_id, cfg, "integrity", {"books": report["books"]})
    log(f"{report['books']} books: {report['task_states']}, {report['documents_checked']} documents checked, "
        f"{report['published']} published, {len(report['backends'])} backends")
    log("integrity OK" if report["ok"] else "integrity PROBLEMS: " + "; ".join(report["problems"]))
    sys.exit(0 if report["ok"] else 1)


if __name__ == "__main__":
    main()

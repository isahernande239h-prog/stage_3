"""Node-by-task matrix and inventory of the deployment.

    python bench/matrix.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-matrix

Run it after an ingestion (bench/ingest.py). It writes to results/<run-id>/:
- inventory.csv: for every application worker, the machine, host, pid, roles and internal threads
  (crawl, index and HTTP), and separately the supporting processes of the gateway machine;
- matrix.csv: for every worker, how many crawl, index and search operations it did, with one
  identifier of each as evidence: the crawl and index task ids come from the tasks map, and the
  search request id from a search sent through the gateway (header X-Request-Id, and X-Worker-Id
  says which worker answered). Searches are sent until every search worker has answered one.
"""
import argparse
import csv
import json
import urllib.parse
import urllib.request
from collections import Counter

from lib import (any_worker, gateway_host, gateway_url, get, load, log, queries, register_run, run_dir, try_get,
                 worker_url, workers, write_json)
import node


def search_through_gateway(cfg, q):
    url = f"{gateway_url(cfg)}/api/search?q={urllib.parse.quote(q)}&limit=5"
    with urllib.request.urlopen(url, timeout=5) as r:
        body = json.loads(r.read())
        return r.headers.get("X-Worker-Id"), r.headers.get("X-Request-Id"), body["count"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--max-searches", type=int, default=500)
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)

    inventory = []
    for w in workers(cfg, include_spare=True):
        s = try_get(worker_url(w) + "/internal/status", timeout=3)
        if s is None:
            inventory.append({"kind": "worker", "id": w["id"], "machine": w["node"], "host": w["host"],
                              "port": w["port"], "pid": "", "roles": "(not running)", "threads": "",
                              "heap_max_MB": ""})
            continue
        t = s["threads"]
        inventory.append({"kind": "worker", "id": w["id"], "machine": w["node"], "host": w["host"],
                          "port": w["port"], "pid": s["pid"], "roles": "+".join(s["roles"]),
                          "threads": f"crawl {t['crawl']}, index {t['index']}, http max {t['http_max']}",
                          "heap_max_MB": s["heap_max_MB"]})
    rd = node.run_dir(cfg, cfg["gateway"]["node"])
    for name in ("mirror", "consul", "consul-template", "nginx"):
        pid = (rd / f"{name}.pid").read_text().strip() if (rd / f"{name}.pid").exists() else ""
        inventory.append({"kind": "infrastructure", "id": name, "machine": cfg["gateway"]["node"],
                          "host": gateway_host(cfg), "port": cfg["gateway"].get(f"{name}_port", ""),
                          "pid": pid, "roles": "", "threads": "", "heap_max_MB": ""})
    with open(out / "inventory.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(inventory[0].keys()))
        wr.writeheader()
        wr.writerows(inventory)

    tasks = get(any_worker(cfg) + "/internal/tasks/all", timeout=30)
    crawl, index = Counter(), Counter()
    crawl_ex, index_ex = {}, {}
    for t in sorted(tasks, key=lambda t: t["bookId"]):
        if t.get("crawledBy"):
            crawl[t["crawledBy"]] += 1
            crawl_ex.setdefault(t["crawledBy"], (t["crawlTask"], t["bookId"]))
        if t.get("indexedBy"):
            index[t["indexedBy"]] += 1
            index_ex.setdefault(t["indexedBy"], (t["indexTask"], t["bookId"]))

    searchers = {w["id"] for w in workers(cfg, include_spare=True)
                 if (try_get(worker_url(w) + "/internal/ready") or {}).get("ready")}
    search, search_ex = Counter(), {}
    qs = queries()
    for i in range(a.max_searches):
        wid, rid, _ = search_through_gateway(cfg, qs[i % len(qs)])
        search[wid] += 1
        search_ex.setdefault(wid, (rid, qs[i % len(qs)]))
        if searchers <= set(search_ex):
            break

    rows = []
    for w in workers(cfg, include_spare=True):
        wid = w["id"]
        rows.append({"worker": wid, "machine": w["node"], "host": w["host"],
                     "crawl_ops": crawl[wid], "crawl_example": "{} (book {})".format(*crawl_ex[wid]) if wid in crawl_ex else "",
                     "index_ops": index[wid], "index_example": "{} (book {})".format(*index_ex[wid]) if wid in index_ex else "",
                     "search_ops": search[wid],
                     "search_example": "request {} ('{}')".format(*search_ex[wid]) if wid in search_ex else ""})
    with open(out / "matrix.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        wr.writeheader()
        wr.writerows(rows)
    write_json(out / "matrix.json", {"inventory": inventory, "matrix": rows})
    register_run(a.run_id, cfg, "matrix", {"searches": sum(search.values())})
    print(f"{'worker':<10}{'machine':<9}{'crawl':>6}  {'index':>6}  {'search':>6}  evidence")
    for r in rows:
        print(f"{r['worker']:<10}{r['machine']:<9}{r['crawl_ops']:>6}  {r['index_ops']:>6}  {r['search_ops']:>6}  "
              f"{r['crawl_example']} | {r['index_example']} | {r['search_example']}")
    log(f"saved {out / 'matrix.csv'} and {out / 'inventory.csv'}")


if __name__ == "__main__":
    main()

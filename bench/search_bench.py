"""Search benchmark through the gateway, at several concurrency levels.

    python bench/search_bench.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-search-r1 \
        --concurrency 1,4,16,64 --warmup 10 --duration 60 --expected bench/expected_400.json

For each level it runs the load generator (loadgen.jar, on this machine) against /api/search and,
meanwhile, reads GET /internal/metrics of every worker once per second (process CPU, heap, threads).
Output in results/<run-id>/: c<N>/summary.json and timeline.csv from the load generator,
c<N>/metrics.csv, and search.csv with one row per level.
"""
import argparse
import csv
import json
import subprocess
import threading
from datetime import datetime

from lib import REPO, gateway_url, load, log, register_run, run_dir, try_get, worker_url, workers


class MetricsPoller(threading.Thread):
    def __init__(self, cfg):
        super().__init__(daemon=True)
        self.cfg = cfg
        self.rows = []
        self.stop = threading.Event()

    def run(self):
        while not self.stop.wait(1.0):
            for w in workers(self.cfg):
                m = try_get(worker_url(w) + "/internal/metrics")
                if m:
                    self.rows.append({"ts_ms": m["ts_ms"], "worker": w["id"], "node": w["node"],
                                      "process_cpu": m["process_cpu"], "system_cpu": m["system_cpu"],
                                      "heap_used_MB": m["heap_used_MB"], "rss_MB": m["rss_MB"],
                                      "threads": m["threads"]})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--concurrency", default="1,4,16,64")
    ap.add_argument("--warmup", type=float, default=10)
    ap.add_argument("--duration", type=float, default=60)
    ap.add_argument("--expected")
    ap.add_argument("--url", help="default: the gateway of the deployment file")
    ap.add_argument("--notes", default="")
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)
    url = a.url or gateway_url(cfg) + "/api"
    jar = REPO / "loadgen" / "target" / "loadgen.jar"
    rows = []
    for c in [int(x) for x in a.concurrency.split(",")]:
        d = out / f"c{c}"
        log(f"concurrency {c}: {a.warmup:.0f} s warm-up + {a.duration:.0f} s")
        poller = MetricsPoller(cfg)
        poller.start()
        cmd = ["java", "-jar", str(jar), "--url", url, "--queries", str(REPO / "bench" / "queries.txt"),
               "--concurrency", str(c), "--warmup", str(a.warmup), "--duration", str(a.duration),
               "--out", str(d), "--label", f"{a.run_id}-c{c}"]
        if a.expected:
            cmd += ["--expected", a.expected]
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)
        poller.stop.set()
        poller.join()
        s = json.load(open(d / "summary.json"))
        start_ms = datetime.fromisoformat(s["measured_from"].replace("Z", "+00:00")).timestamp() * 1000
        measured = [r for r in poller.rows if r["ts_ms"] >= start_ms]
        if poller.rows:
            with open(d / "metrics.csv", "w", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=list(poller.rows[0].keys()))
                wr.writeheader()
                wr.writerows(poller.rows)
        cpu = {}
        for r in measured:
            cpu.setdefault(r["worker"], []).append(r["process_cpu"])
        row = {"run_id": a.run_id, "design": cfg["design"], "concurrency": c, "throughput_ok_per_s":
               s["throughput_ok_per_s"], "mean_ms": s["mean_ms"], "p95_ms": s["p95_ms"], "p99_ms": s["p99_ms"],
               "max_ms": s["max_ms"], "errors": s["http_errors"] + s["timeouts"] + s["connection_errors"],
               "mismatches": s["mismatches"], "by_worker": json.dumps(s["by_worker"]),
               "mean_process_cpu": json.dumps({k: round(sum(v) / len(v), 3) for k, v in cpu.items()})}
        rows.append(row)
        log(f"  {row['throughput_ok_per_s']} req/s, mean {row['mean_ms']} ms, p95 {row['p95_ms']} ms, "
            f"errors {row['errors']}, mismatches {row['mismatches']}")
    with open(out / "search.csv", "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        wr.writeheader()
        wr.writerows(rows)
    register_run(a.run_id, cfg, "search", {"concurrency": a.concurrency, "warmup": a.warmup,
                                           "duration": a.duration}, a.notes)


if __name__ == "__main__":
    main()

"""A new worker joins while the cluster serves searches: how long until it gets traffic.

    # local deployment (the spare worker is on this machine)
    python bench/join.py --config deploy/local/shared.json --run-id dev-join --worker w4

    # lab: the spare worker is on pc2
    python bench/join.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-join --worker pc2-w3 \
        --start-cmd "ssh pc2 'cd stage_3 && python3 scripts/node.py start --config deploy/lab/shared-2m-2w.json --node pc2 --worker pc2-w3'"

    # without ssh: start it by hand on its machine when the script asks, and press Enter
    python bench/join.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-join --worker pc2-w3 --manual

The worker must be a spare one ("spare": true in the deployment file), so it is not running at the
start. With a steady search load through the gateway, it is started at --join-at and the script
records (with the same monitor as fault.py, every 0.5 s) when it joins the Hazelcast cluster, when
its Consul check passes, when consul-template puts it in the nginx pool and when it answers its first
request (load/requests.csv has the worker of every request). In design A the worker first has to
build its local copy of the index, in design B it only reads the shared one.
"""
import argparse
import csv
import os
import subprocess
import threading
import time

from fault import Monitor, first_after, monitor_row
from lib import REPO, gateway_url, load, log, register_run, run_dir, workers, write_json
import node


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--worker", required=True)
    ap.add_argument("--start-cmd", help="shell command that starts the worker on its machine")
    ap.add_argument("--manual", action="store_true",
                    help="the worker is started by hand on its machine (press Enter at that moment)")
    ap.add_argument("--join-at", type=float, default=10)
    ap.add_argument("--duration", type=float, default=45)
    ap.add_argument("--rate", type=float, default=200)
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--notes", default="")
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)
    w = next((x for x in workers(cfg, include_spare=True) if x["id"] == a.worker), None)
    if w is None:
        raise SystemExit(f"{a.worker} is not in {a.config}")

    mon = Monitor(cfg, include_spare=True)
    mon.start()
    load_dir = out / "load"
    cmd = [os.environ.get("JAVA", "java"), "-jar", str(REPO / "loadgen" / "target" / "loadgen.jar"),
           "--url", gateway_url(cfg) + "/api", "--queries", str(REPO / "bench" / "queries.txt"),
           "--concurrency", str(a.concurrency), "--rate", str(a.rate), "--warmup", "0",
           "--duration", str(a.duration), "--timeout-ms", "2000", "--log-requests", "--out", str(load_dir),
           "--label", a.run_id]
    t0 = time.time()
    loadgen = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=open(out / "loadgen.log", "w"))
    log(f"load: {a.rate} searches/s for {a.duration} s")
    time.sleep(max(0.0, t0 + a.join_at - time.time()))
    if a.manual:
        input(f">>> start {a.worker} on {w['node']} now and press Enter at that moment ")
    t_start = time.time()
    if a.start_cmd:
        threading.Thread(target=subprocess.run, args=(a.start_cmd,), kwargs={"shell": True}, daemon=True).start()
    elif not a.manual:
        threading.Thread(target=node.start, args=(cfg, w["node"], w["id"]), daemon=True).start()
    log(f"{a.worker} started at {t_start - t0:.2f} s")
    loadgen.wait()
    mon.stopped.set()
    mon.join()

    rows = mon.rows
    wid = a.worker
    served = [r for r in csv.DictReader(open(load_dir / "requests.csv")) if r["worker"] == wid]
    first = min(served, key=lambda r: int(r["epoch_ms"])) if served else None
    bad = [r for r in csv.DictReader(open(load_dir / "requests.csv")) if r["status"] != "200"]
    result = {
        "run_id": a.run_id, "design": cfg["design"], "worker": wid, "machine": w["node"],
        "started_at_s": round(t_start - t0, 2),
        "joined_cluster_s": first_after(rows, t_start, lambda r: wid in (r["members"] or [])),
        "http_up_s": first_after(rows, t_start, lambda r: r["ready"].get(wid) is not None),
        "ready_s": first_after(rows, t_start, lambda r: r["ready"].get(wid) is True),
        "consul_registered_s": first_after(rows, t_start, lambda r: wid in r["consul"]),
        "consul_passing_s": first_after(rows, t_start, lambda r: r["consul"].get(wid) == "passing"),
        "in_pool_s": first_after(rows, t_start, lambda r: wid in r["pool"]),
        "first_request_s": round(int(first["epoch_ms"]) / 1000 - t_start, 2) if first else None,
        "first_request_id": first["request_id"] if first else None,
        "requests_served": len(served), "failed_requests": len(bad),
    }
    with open(out / "monitor.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["t_s", "members", "consul_passing", "pool", "http_up", "ready"])
        for r in rows:
            wr.writerow(monitor_row(r, t0))
    write_json(out / "join.json", result)
    register_run(a.run_id, cfg, "join", {"worker": wid, "rate": a.rate}, a.notes)
    log(", ".join(f"{k} {v}" for k, v in result.items() if k.endswith("_s")))
    log(f"first request {result['first_request_id']}; {len(served)} requests served by {wid}, "
        f"{len(bad)} failed requests in the whole run")


if __name__ == "__main__":
    main()

"""Fault tests: a worker (or a whole machine) dies while the cluster serves searches and indexes
books. Records how the system notices it, routes around it and recovers, and checks the data after.

    # local deployment: kill -9 of w2 at 20 s, restart it at 50 s
    python bench/fault.py --config deploy/local/shared.json --run-id dev-kill-w2 --kill w2 --restart-local

    # lab: every worker of pc2 at once (fault.py runs on a client machine, the kill on pc2)
    python bench/fault.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-fault-r1 --victims pc2-w1,pc2-w2 \
        --fault-cmd "ssh pc2 'cd stage_3 && python3 scripts/node.py kill --config deploy/lab/shared-2m-2w.json --node pc2'" \
        --restore-cmd "ssh pc2 'cd stage_3 && python3 scripts/node.py start --config deploy/lab/shared-2m-2w.json --node pc2'"

    # without ssh: the kill and the restart are done by hand on pc2 when the script asks (press Enter)
    python bench/fault.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-fault-r1 --victims pc2-w1,pc2-w2 \
        --manual --manual-restore

Timeline, with this machine's clock:
    0 .. --fault-at       steady load of --rate searches/s through the gateway
    --ingest-at           --ingest N new books are submitted (the N after --skip in --ids); by default
                          1 s before the fault, so crawl and index tasks are running on the victims
    --fault-at            fault
    --restore-at          restore (restart of the victims), if a restore action is given
    --duration            end of the load; then the script waits until every task is final and runs
                          the integrity check (bench/integrity.py) over all the submitted books
Every 0.5 s it records the Hazelcast members, the Consul check of every worker, the gateway pool,
the task counts and the ready flag of every worker (monitor.csv). The load generator logs every
request (load/requests.csv), so the failed ones can be put next to the fault.
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

import integrity
from lib import (REPO, consul_url, gateway_url, get, ids_from, load, log, post, ready_state, register_run, run_dir,
                 try_get, worker_url, workers, write_json)
import node


def text(url, timeout=1.0):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.read().decode()
    except OSError:
        return None


class Monitor(threading.Thread):
    """Samples the state of the cluster every `every` seconds until stopped."""

    def __init__(self, cfg, every=0.5, include_spare=False):
        super().__init__(daemon=True)
        self.cfg, self.every, self.rows, self.spare = cfg, every, [], include_spare
        self.stopped = threading.Event()

    def sample(self):
        ws = workers(self.cfg, self.spare)
        ready, members, tasks = {}, None, None
        for w in ws:
            ready[w["id"]] = ready_state(w)
            if members is None and ready[w["id"]] is not None:
                m = try_get(worker_url(w) + "/internal/members", timeout=1)
                members = None if m is None else sorted(x["worker"] for x in m)
                tasks = try_get(worker_url(w) + "/internal/tasks", timeout=1)
        health = try_get(consul_url(self.cfg) + "/v1/health/service/search", timeout=1) or []
        consul = {e["Service"]["ID"]: e["Checks"][-1]["Status"] for e in health}
        pool_txt = text(gateway_url(self.cfg) + "/gateway/backends") or ""
        pool = sorted(line.split()[0] for line in pool_txt.splitlines()[1:] if line.strip())
        return {"epoch": time.time(), "members": members, "consul": consul, "pool": pool, "ready": ready,
                "tasks": tasks}

    def run(self):
        while not self.stopped.is_set():
            t = time.time()
            self.rows.append(self.sample())
            self.stopped.wait(max(0.0, self.every - (time.time() - t)))


def monitor_row(r, t0):
    return [round(r["epoch"] - t0, 2), " ".join(r["members"] or []),
            " ".join(k for k, v in sorted(r["consul"].items()) if v == "passing"), " ".join(r["pool"]),
            " ".join(k for k, v in sorted(r["ready"].items()) if v is not None),
            " ".join(k for k, v in sorted(r["ready"].items()) if v)]


def first_after(rows, t, cond):
    for r in rows:
        if r["epoch"] >= t and cond(r):
            return round(r["epoch"] - t, 2)
    return None


def run_action(label, a, cfg, victims, kind):
    """kind = 'fault' or 'restore'. Returns the epoch when the action was done."""
    if kind == "fault":
        if a.manual:
            input(f">>> {label}: provoke the fault now and press Enter at that moment ")
            return time.time()
        t = time.time()
        if a.fault_cmd:
            subprocess.run(a.fault_cmd, shell=True, check=False)
        elif a.stop:
            for w in victims:
                node.stop(cfg, w["node"], w["id"])
        else:
            for w in victims:
                node.kill(cfg, w["id"])
        return t
    if a.manual_restore:
        input(f">>> {label}: restore the victims now and press Enter at that moment ")
        return time.time()
    t = time.time()
    if a.restore_cmd:
        threading.Thread(target=subprocess.run, args=(a.restore_cmd,), kwargs={"shell": True}, daemon=True).start()
    elif a.restart_local:
        for w in victims:
            threading.Thread(target=node.start, args=(cfg, w["node"], w["id"]), daemon=True).start()
    return t


def errors_from(requests_csv, t_fault):
    rows = list(csv.DictReader(open(requests_csv)))
    bad = [r for r in rows if r["status"] != "200"]
    rel = [int(r["epoch_ms"]) / 1000 - t_fault for r in bad]
    by_status = {}
    for r in bad:
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
    return {"requests": len(rows), "failed": len(bad), "failed_pct": round(100 * len(bad) / max(1, len(rows)), 3),
            "failed_by_status": by_status, "first_failure_s": round(min(rel), 2) if rel else None,
            "last_failure_s": round(max(rel), 2) if rel else None}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id", required=True)
    what = ap.add_mutually_exclusive_group(required=True)
    what.add_argument("--kill", help="workers of this machine to kill -9 (comma separated)")
    what.add_argument("--kill-node", help="kill -9 every worker of this node (it must be this machine)")
    what.add_argument("--stop", help="workers of this machine to stop gracefully (SIGTERM)")
    what.add_argument("--victims", help="workers that the --fault-cmd or --manual fault takes down")
    ap.add_argument("--fault-cmd", help="shell command that provokes the fault (e.g. ssh to another machine)")
    ap.add_argument("--manual", action="store_true", help="the fault is provoked by hand (press Enter)")
    ap.add_argument("--restore-cmd")
    ap.add_argument("--restart-local", action="store_true", help="restart the victims with scripts/node.py")
    ap.add_argument("--manual-restore", action="store_true")
    ap.add_argument("--fault-at", type=float, default=20)
    ap.add_argument("--restore-at", type=float, default=50)
    ap.add_argument("--duration", type=float, default=80)
    ap.add_argument("--rate", type=float, default=200, help="searches per second (open loop)")
    ap.add_argument("--concurrency", type=int, default=16)
    ap.add_argument("--ids", default=str(REPO / "bench" / "corpus_ids.txt"))
    ap.add_argument("--skip", type=int, default=0, help="books already indexed (the first N of --ids)")
    ap.add_argument("--ingest", type=int, default=0, help="new books submitted before the fault")
    ap.add_argument("--ingest-at", type=float, help="when to submit them (default: 1 s before the fault)")
    ap.add_argument("--cache", help="original pg<id>.txt files, for the integrity check")
    ap.add_argument("--expected", help="reference results (only used when --ingest is 0)")
    ap.add_argument("--notes", default="")
    a = ap.parse_args()
    cfg = load(a.config)
    out = run_dir(a.run_id)
    names = (a.kill or a.stop or a.victims or "").split(",")
    victims = [w for w in workers(cfg) if w["id"] in names or (a.kill_node and w["node"] == a.kill_node)]
    if not victims:
        raise SystemExit("no victim matches the deployment file")
    if a.victims and not (a.fault_cmd or a.manual):
        raise SystemExit("--victims needs --fault-cmd or --manual")
    vids = [w["id"] for w in victims]
    survivors = [w for w in workers(cfg) if w["id"] not in vids]
    all_ids = ids_from(a.ids)
    known, new = all_ids[:a.skip], all_ids[a.skip:a.skip + a.ingest]
    expected = json.load(open(a.expected)) if a.expected and not a.ingest else None

    mon = Monitor(cfg)
    mon.start()
    load_dir = out / "load"
    cmd = [os.environ.get("JAVA", "java"), "-jar", str(REPO / "loadgen" / "target" / "loadgen.jar"),
           "--url", gateway_url(cfg) + "/api", "--queries", str(REPO / "bench" / "queries.txt"),
           "--concurrency", str(a.concurrency), "--rate", str(a.rate), "--warmup", "0",
           "--duration", str(a.duration), "--timeout-ms", "2000", "--log-requests", "--out", str(load_dir),
           "--label", a.run_id]
    if expected:
        cmd += ["--expected", a.expected]
    t0 = time.time()
    loadgen = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=open(out / "loadgen.log", "w"))
    log(f"load: {a.rate} searches/s for {a.duration} s; victims {vids}")

    ingest_at = a.fault_at - 1 if a.ingest_at is None else a.ingest_at
    time.sleep(max(0.0, t0 + ingest_at - time.time()))
    api = worker_url(survivors[0]) if survivors else worker_url(victims[0])
    if new:
        post(api + "/internal/tasks", {"book_ids": new})
        log(f"submitted {len(new)} new books at {time.time() - t0:.2f} s")
    time.sleep(max(0.0, t0 + a.fault_at - 0.3 - time.time()))
    # with every backup in sync the declared tolerance applies (backup_count lost members)
    placement = try_get(api + "/internal/placement", timeout=1) or {}
    safe = placement.get("cluster_safe")
    if not safe:
        log(f"warning: cluster not safe just before the fault ({safe}), a loss now may go beyond the tolerance")
    time.sleep(max(0.0, t0 + a.fault_at - time.time()))
    t_fault = run_action("FAULT", a, cfg, victims, "fault")
    log(f"fault at {t_fault - t0:.2f} s")

    t_restore = None
    if a.restore_cmd or a.restart_local or a.manual_restore:
        time.sleep(max(0.0, t0 + a.restore_at - time.time()))
        t_restore = run_action("RESTORE", a, cfg, victims, "restore")
        log(f"restore at {t_restore - t0:.2f} s")
    loadgen.wait()
    log("load finished")

    # wait until the tasks are final (the reaper gives back the steps of the dead workers)
    t_end = time.time()
    while time.time() - t_end < 300:
        c = next((x for x in (try_get(worker_url(w) + "/internal/tasks", timeout=2) for w in survivors + victims)
                  if x), None)
        if c and c["queued"] + c["crawling"] + c["crawled"] + c["indexing"] == 0:
            break
        time.sleep(1)
    time.sleep(3)   # a full sync period, so the replicas of design A have the last updates
    mon.stopped.set()
    mon.join()

    rows = mon.rows
    with open(out / "monitor.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["t_s", "members", "consul_passing", "pool", "http_up", "ready", "tasks"])
        for r in rows:
            wr.writerow(monitor_row(r, t0) + [json.dumps(r["tasks"])])

    per_victim = {}
    for v in vids:
        d = {"left_cluster_s": first_after(rows, t_fault, lambda r: r["members"] is not None and v not in r["members"]),
             "consul_not_passing_s": first_after(rows, t_fault, lambda r: r["consul"].get(v) != "passing"),
             "out_of_pool_s": first_after(rows, t_fault, lambda r: v not in r["pool"])}
        if t_restore:
            d["back_in_cluster_s"] = first_after(rows, t_restore, lambda r: v in (r["members"] or []))
            d["ready_again_s"] = first_after(rows, t_restore, lambda r: r["ready"].get(v) is True)
            d["back_in_pool_s"] = first_after(rows, t_restore, lambda r: v in r["pool"])
        per_victim[v] = d

    load_summary = json.load(open(load_dir / "summary.json"))
    errs = errors_from(load_dir / "requests.csv", t_fault)
    live = next(worker_url(w) for w in survivors + victims if try_get(worker_url(w) + "/internal/health"))
    tasks = {t["bookId"]: t for t in get(live + "/internal/tasks/all", timeout=30)}
    retried = {i: {"crawl": tasks[i]["crawlTask"], "index": tasks[i]["indexTask"]} for i in new
               if i in tasks and tasks[i]["state"] == "INDEXED"
               and not (tasks[i]["crawlTask"].endswith("-1") and tasks[i]["indexTask"].endswith("-1"))}
    check = integrity.check(cfg, known + new, a.cache, expected)

    result = {"run_id": a.run_id, "design": cfg["design"], "victims": vids,
              "fault": "manual" if a.manual else (a.fault_cmd or ("stop" if a.stop else "kill -9")),
              "fault_at_s": round(t_fault - t0, 2), "restore_at_s": round(t_restore - t0, 2) if t_restore else None,
              "cluster_safe_before_fault": safe, "backup_count": cfg["backup_count"],
              "backups_on": placement.get("backups_on"),
              "rate": a.rate, "per_victim": per_victim, "requests": errs,
              "load": {k: load_summary.get(k) for k in ("ok", "http_errors", "timeouts", "connection_errors",
                                                        "mismatches", "throughput_ok_per_s", "p95_ms", "p99_ms",
                                                        "max_ms", "by_worker")},
              "books_ingested_during_fault": len(new),
              # seconds after the fault until every submitted book (the old ones and the new ones) is final
              "all_tasks_final_at_s": first_after(rows, t_fault, lambda r: bool(r["tasks"])
                                                  and r["tasks"]["total"] >= len(known) + len(new)
                                                  and r["tasks"]["indexed"] + r["tasks"]["failed"] == r["tasks"]["total"]),
              "tasks_taken_over": len(retried), "taken_over": retried,
              "integrity_ok": check["ok"], "integrity_problems": check["problems"]}
    write_json(out / "fault.json", result)
    write_json(out / "integrity.json", check)
    register_run(a.run_id, cfg, "fault", {"victims": vids, "rate": a.rate, "ingest": a.ingest,
                                          "fault_at": a.fault_at, "restore_at": a.restore_at}, a.notes)
    for v, d in per_victim.items():
        log(f"{v}: " + ", ".join(f"{k} {x}" for k, x in d.items()))
    log(f"requests: {errs['failed']} of {errs['requests']} failed ({errs['failed_pct']} %), "
        f"first {errs['first_failure_s']} s / last {errs['last_failure_s']} s after the fault")
    log(f"{len(retried)} of {len(new)} new books had a step taken over by another worker; "
        f"all tasks final {result['all_tasks_final_at_s']} s after the fault")
    log("integrity OK" if check["ok"] else "integrity PROBLEMS: " + "; ".join(check["problems"]))
    sys.exit(0 if check["ok"] else 1)


if __name__ == "__main__":
    main()

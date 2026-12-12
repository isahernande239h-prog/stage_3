"""Resource usage of one machine during an experiment (needs psutil: pip install psutil).

    python bench/monitor.py --config deploy/lab/shared-2m-2w.json --node pc2 --run-id B-2m-2w-res --duration 300

Run it on every machine at the same time as the experiment. Every --every seconds it writes a row to
results/<run-id>/resources_<node>.csv with the CPU and memory of the machine, the network traffic
(KB/s sent and received by the network cards) and the CPU and resident memory of each process
started by scripts/node.py on this node (workers; on the gateway also nginx, consul and the mirror).
Stops after --duration seconds or with Ctrl+C.
"""
import argparse
import csv
import time

import psutil

from lib import RESULTS, load, log
import node


def processes(cfg, node_name):
    rd = node.run_dir(cfg, node_name)
    found = {}
    for pid_file in sorted(rd.glob("*.pid")):
        try:
            found[pid_file.stem] = psutil.Process(int(pid_file.read_text()))
        except (psutil.NoSuchProcess, ValueError):
            pass
    return found


def network():
    """Bytes sent and received by the network cards (without the loopback, which is local traffic)."""
    sent = recv = 0
    for nic, c in psutil.net_io_counters(pernic=True).items():
        if not nic.startswith("lo"):
            sent, recv = sent + c.bytes_sent, recv + c.bytes_recv
    return sent, recv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--node", required=True)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--every", type=float, default=1.0)
    ap.add_argument("--duration", type=float, default=3600)
    a = ap.parse_args()
    cfg = load(a.config)
    out = RESULTS / a.run_id
    out.mkdir(parents=True, exist_ok=True)
    procs = processes(cfg, a.node)
    names = sorted(procs)
    log(f"{a.node}: {psutil.cpu_count()} CPUs, {psutil.virtual_memory().total / 2**30:.1f} GB, processes {names}")
    for p in procs.values():
        p.cpu_percent(None)   # the first call only sets the starting point
    psutil.cpu_percent(None)
    net0, t_prev = network(), time.time()
    t_end = t_prev + a.duration
    with open(out / f"resources_{a.node}.csv", "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(["epoch", "node", "cpu_pct", "mem_used_mb", "net_sent_kb_s", "net_recv_kb_s"]
                    + [f"{n}_{m}" for n in names for m in ("cpu_pct", "rss_mb")])
        try:
            while time.time() < t_end:
                time.sleep(a.every)
                now, net = time.time(), network()
                dt = now - t_prev
                row = [round(now, 3), a.node, psutil.cpu_percent(None),
                       round((psutil.virtual_memory().total - psutil.virtual_memory().available) / 2**20),
                       round((net[0] - net0[0]) / 1024 / dt, 1),
                       round((net[1] - net0[1]) / 1024 / dt, 1)]
                for n in names:
                    try:
                        row += [procs[n].cpu_percent(None), round(procs[n].memory_info().rss / 2**20)]
                    except psutil.NoSuchProcess:   # killed during a fault test: look for the new one
                        row += ["", ""]
                        again = processes(cfg, a.node).get(n)
                        if again is not None and again.pid != procs[n].pid:
                            again.cpu_percent(None)
                            procs[n] = again
                wr.writerow(row)
                f.flush()
                net0, t_prev = net, now
        except KeyboardInterrupt:
            pass
    log(f"saved {out / f'resources_{a.node}.csv'}")


if __name__ == "__main__":
    main()

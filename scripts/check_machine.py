"""Checks that a lab computer has what it needs before the experiments, and that it can reach the others.

    python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --node pc1     # a server
    python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --client       # a client
    python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --client --running

Before starting anything, on each computer: Java 17 or newer, Python, the jars, psutil (servers, for
bench/monitor.py), consul, consul-template and nginx (gateway machine), the corpus (gateway machine
and the client that runs the fault tests), that the IP address of the node in the deployment file
belongs to this computer and that the ports it will use are free.
With --running (once the cluster is started), it connects to the gateway, Consul and every worker
from this computer, which shows if a firewall is in the way.
Exits with 1 if something is missing.
"""
import argparse
import importlib.util
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import node  # noqa: E402

REPO = node.REPO
problems = []


def report(ok, what, detail=""):
    print(f"  [{'ok' if ok else 'NO'}] {what}" + (f": {detail}" if detail else ""))
    if not ok:
        problems.append(what)


def java_version():
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True, timeout=20).stderr
    except (OSError, subprocess.TimeoutExpired):
        return None, "java not found in PATH"
    m = re.search(r'version "(\d+)(?:\.(\d+))?', out)
    if not m:
        return None, out.strip().splitlines()[0] if out.strip() else "unknown version"
    major = int(m.group(1)) if m.group(1) != "1" else int(m.group(2))
    return major, out.strip().splitlines()[0]


def find_tool(name):
    try:
        return node.tool(name)
    except SystemExit:
        return None


def port_free(port, host="0.0.0.0"):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((host, port))
            return True
        except OSError:
            return False


def is_local_address(ip):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind((ip, 0))
            return True
        except OSError:
            return False


def reachable(host, port, timeout=2.0):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def corpus_count(cfg):
    cache = REPO / Path(cfg["corpus_cache"]).expanduser()
    ids = [line.strip() for line in open(REPO / "bench" / "corpus_ids.txt") if line.strip()]
    have = sum(1 for i in ids if (cache / f"pg{i}.txt").exists())
    return cache, have, len(ids)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", required=True)
    who = ap.add_mutually_exclusive_group(required=True)
    who.add_argument("--node", help="server name in the deployment file (pc1, pc2...)")
    who.add_argument("--client", action="store_true", help="a client computer (load generator and checks)")
    ap.add_argument("--running", action="store_true", help="the cluster is started: check the connections")
    a = ap.parse_args()
    cfg = node.load(a.config)
    g = cfg["gateway"]
    gw_host = node.gateway_host(cfg)
    print(f"{socket.gethostname()}, {'client' if a.client else a.node}, {Path(a.config).name}, "
          f"clock {time.strftime('%H:%M:%S')} ({time.time():.3f})")

    if not a.running:
        print("software:")
        major, text = java_version()
        report(major is not None and major >= 17, "Java 17 or newer", text)
        report(sys.version_info >= (3, 10), "Python 3.10 or newer", sys.version.split()[0])
        jar = "loadgen" if a.client else "worker"
        report((REPO / jar / "target" / f"{jar}.jar").exists(), f"{jar}/target/{jar}.jar",
               "" if (REPO / jar / "target" / f"{jar}.jar").exists() else "run mvn install or copy the jar")
        if a.client:
            cache, have, total = corpus_count(cfg)
            print(f"  [--] corpus for the integrity check of fault.py: {have} of {total} books in {cache}")
        else:
            report(importlib.util.find_spec("psutil") is not None, "psutil (for bench/monitor.py)",
                   "" if importlib.util.find_spec("psutil") else "pip install psutil")
            if a.node not in cfg["nodes"]:
                sys.exit(f"{a.node} is not in {a.config}")
            n = cfg["nodes"][a.node]
            print("network:")
            report(is_local_address(n["host"]), f"{n['host']} is an address of this computer",
                   "" if is_local_address(n["host"]) else "wrong IP in machines.json, or wrong --node")
            ports = [w["port"] for w in n.get("workers", [])] + list(range(5701, 5701 + len(n.get("workers", []))))
            if a.node == g["node"]:
                ports += [g["nginx_port"], g["consul_port"], g["mirror_port"]]
                print("gateway:")
                for t in ("consul", "consul-template", "nginx"):
                    path = find_tool(t)
                    report(path is not None, t, path or "not found (install it or set S3_TOOLS)")
                cache, have, total = corpus_count(cfg)
                report(have == total, "corpus for the mirror", f"{have} of {total} books in {cache}")
            busy = [p for p in ports if not port_free(p)]
            report(not busy, "ports free", ", ".join(map(str, sorted(ports))) if not busy
                   else f"in use: {busy} (something else is running, or the cluster is already started)")
    else:
        print("connections from this computer:")
        report(reachable(gw_host, g["nginx_port"]), f"gateway nginx {gw_host}:{g['nginx_port']}")
        report(reachable(gw_host, g["consul_port"]), f"Consul {gw_host}:{g['consul_port']}")
        report(reachable(gw_host, g["mirror_port"]), f"mirror {gw_host}:{g['mirror_port']}")
        for w in node.workers(cfg):
            if w.get("spare"):
                continue
            report(reachable(w["host"], w["port"]), f"worker {w['id']} {w['host']}:{w['port']}")
    print("everything OK" if not problems else f"{len(problems)} problem(s): " + "; ".join(problems))
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()

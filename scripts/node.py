"""Starts and stops what a machine of the cluster has to run, according to a deployment file.

Every machine runs the same command with its own node name:

    python scripts/node.py start  --config deploy/lab/shared-2m-2w.json --node pc2
    python scripts/node.py stop   --config deploy/lab/shared-2m-2w.json --node pc2
    python scripts/node.py status --config deploy/lab/shared-2m-2w.json            (from any machine)
    python scripts/node.py submit --config deploy/lab/shared-2m-2w.json --ids sample_data/ids.txt
    python scripts/node.py kill   --config deploy/lab/shared-2m-2w.json --worker pc2-w1   (kill -9, fault tests)
    python scripts/node.py kill   --config deploy/lab/shared-2m-2w.json --node pc2        (all the workers of pc2)
    python scripts/node.py start  --config deploy/lab/shared-2m-2w.json --node pc2 --worker pc2-w1   (only one)
    python scripts/node.py clean  --config deploy/lab/shared-2m-2w.json --node pc2        (delete its data)

The node marked as gateway also runs the supporting infrastructure: Consul (discovery and
readiness checks), consul-template + nginx (routing) and the Gutenberg mirror.

Binaries: java, consul, consul-template and nginx are looked up in PATH, or in the folder given
by the S3_TOOLS environment variable (S3_TOOLS/bin/consul, S3_TOOLS/nginx/sbin/nginx).
Logs, pids and data go to data/<design>/<node>/ inside the repository.
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def load(config):
    with open(config) as f:
        cfg = json.load(f)
    defaults = cfg.get("worker_defaults", {})
    for name, node in cfg["nodes"].items():
        for w in node.get("workers", []):
            for k, v in defaults.items():
                w.setdefault(k, v)
            w["node"] = name
            w["host"] = node["host"]
    return cfg


def workers(cfg):
    return [w for node in cfg["nodes"].values() for w in node.get("workers", [])]


def gateway_host(cfg):
    return cfg["nodes"][cfg["gateway"]["node"]]["host"]


# what Hazelcast asks for on Java 9+ to use its faster internal paths (it works without them, slower)
HZ_JVM_ARGS = ["--add-modules", "java.se", "--add-exports", "java.base/jdk.internal.ref=ALL-UNNAMED",
               "--add-opens", "java.base/java.lang=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
               "--add-opens", "java.management/sun.management=ALL-UNNAMED",
               "--add-opens", "jdk.management/com.sun.management.internal=ALL-UNNAMED"]


def run_dir(cfg, node):
    d = REPO / "data" / cfg["design"] / node
    d.mkdir(parents=True, exist_ok=True)
    return d


def tool(name):
    tools = os.environ.get("S3_TOOLS")
    if tools:
        for p in (Path(tools) / "bin" / name, Path(tools) / "nginx" / "sbin" / name):
            if p.exists():
                return str(p)
    found = shutil.which(name)
    if not found:
        sys.exit(f"{name} not found (install it or set S3_TOOLS)")
    return found


def http_json(url, data=None, method=None, timeout=2.0):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(url, data=body, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read() or b"null")


def spawn(name, cmd, rd, env=None):
    """Starts a background process with its log and pid file in the run dir."""
    pid_file = rd / f"{name}.pid"
    if pid_file.exists() and alive(int(pid_file.read_text())):
        print(f"  {name} is already running (pid {pid_file.read_text().strip()})")
        return
    log = open(rd / f"{name}.log", "ab")
    p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env={**os.environ, **(env or {})},
                         cwd=REPO, start_new_session=True)
    pid_file.write_text(str(p.pid))
    print(f"  {name}: pid {p.pid}")


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def stop_process(rd, name, sig=signal.SIGTERM, wait=20):
    pid_file = rd / f"{name}.pid"
    if not pid_file.exists():
        return
    pid = int(pid_file.read_text())
    if alive(pid):
        os.kill(pid, sig)
        deadline = time.time() + wait
        while alive(pid) and time.time() < deadline:
            time.sleep(0.2)
        print(f"  {name} (pid {pid}) {'stopped' if not alive(pid) else 'still running'}")
    pid_file.unlink(missing_ok=True)


def wait_http(url, what, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            return http_json(url, timeout=1)
        except (urllib.error.URLError, OSError, ValueError):
            time.sleep(0.5)
    sys.exit(f"{what} did not come up ({url})")


def start_gateway(cfg, rd):
    g = cfg["gateway"]
    host = gateway_host(cfg)
    print("gateway (supporting infrastructure):")
    cache = REPO / Path(cfg["corpus_cache"]).expanduser()   # relative to the repo, or absolute
    spawn("mirror", [sys.executable, "scripts/mirror_server.py", "--cache", str(cache),
                     "--host", "0.0.0.0", "--port", str(g["mirror_port"])], rd)
    spawn("consul", [tool("consul"), "agent", "-server", "-bootstrap-expect=1", "-ui", "-node=gateway",
                     f"-bind={host}", "-client=0.0.0.0", f"-http-port={g['consul_port']}",
                     f"-data-dir={rd / 'consul'}", "-log-level=warn"], rd)
    consul = f"http://127.0.0.1:{g['consul_port']}"
    deadline = time.time() + 30
    while time.time() < deadline:   # wait for the leader election (a single server elects itself)
        try:
            if http_json(consul + "/v1/status/leader"):
                break
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(0.5)

    ngx = rd / "nginx"
    for sub in ("logs", "temp"):
        (ngx / sub).mkdir(parents=True, exist_ok=True)
    nginx = tool("nginx")
    tmpl = REPO / "deploy" / "gateway" / "nginx.conf.ctmpl"
    conf = ngx / "nginx.conf"
    env = {"GATEWAY_PORT": str(g["nginx_port"])}
    ct = tool("consul-template")
    # first render, then nginx, then consul-template keeps the file up to date and reloads nginx
    subprocess.run([ct, f"-consul-addr=127.0.0.1:{g['consul_port']}", f"-template={tmpl}:{conf}", "-once"],
                   check=True, env={**os.environ, **env}, cwd=REPO)
    spawn("nginx", [nginx, "-p", str(ngx), "-c", "nginx.conf", "-g", "daemon off;"], rd)
    reload_cmd = f"{nginx} -p {ngx} -c nginx.conf -s reload"
    spawn("consul-template", [ct, f"-consul-addr=127.0.0.1:{g['consul_port']}",
                              f"-template={tmpl}:{conf}:{reload_cmd}", "-log-level=info"], rd, env)
    print(f"  Consul UI: http://{host}:{g['consul_port']}/ui   search API: http://{host}:{g['nginx_port']}/api/search?q=...")


def worker_env(cfg, w, rd):
    g = cfg["gateway"]
    gw = gateway_host(cfg)
    hosts = sorted({n["host"] for n in cfg["nodes"].values() if n.get("workers")})
    return {
        "WORKER_ID": w["id"], "NODE_NAME": w["node"], "PUBLIC_HOST": w["host"], "PORT": str(w["port"]),
        "DESIGN": cfg["design"], "ROLES": w["roles"], "CLUSTER_NAME": cfg["cluster_name"],
        "CLUSTER_MEMBERS": ",".join(hosts), "BACKUP_COUNT": str(cfg["backup_count"]),
        "DATA_DIR": str(rd / w["id"]), "GUTENBERG_BASE_URL": f"http://{gw}:{g['mirror_port']}",
        "CRAWL_MIN_INTERVAL_MS": "0", "CONSUL_URL": f"http://{gw}:{g['consul_port']}",
        "CRAWL_THREADS": str(w["crawl_threads"]), "INDEX_THREADS": str(w["index_threads"]),
        "HTTP_MAX_THREADS": str(w["http_threads"]), "READY_MAX_LAG": str(w["ready_max_lag"]),
        "LEASE_SECONDS": str(w["lease_seconds"]),
    }


def start(cfg, node, only=None):
    rd = run_dir(cfg, node)
    if cfg["gateway"]["node"] == node and only is None:
        start_gateway(cfg, rd)
    jar = REPO / "worker" / "target" / "worker.jar"
    if not jar.exists():
        sys.exit("worker/target/worker.jar not found: run mvn install first")
    java = os.environ.get("JAVA", "java")
    # a spare worker ("spare": true) only starts when it is named, to show a new instance joining
    mine = [w for w in workers(cfg) if w["node"] == node and (only == w["id"] or (only is None and not w.get("spare")))]
    if mine:
        print(f"workers on {node} (design {cfg['design']}):")
    for w in mine:
        spawn(w["id"], [java, f"-Xmx{w['heap']}", *HZ_JVM_ARGS, "-jar", str(jar)], rd, worker_env(cfg, w, rd))
    for w in mine:
        wait_http(f"http://{w['host']}:{w['port']}/internal/health", w["id"], timeout=90)
    if mine:
        print("  all workers answer /internal/health")


def stop(cfg, node, only=None):
    rd = run_dir(cfg, node)
    for w in [w for w in workers(cfg) if w["node"] == node and only in (None, w["id"])]:
        stop_process(rd, w["id"], wait=40)
    if cfg["gateway"]["node"] == node and only is None:
        stop_process(rd, "consul-template", sig=signal.SIGINT)   # it ignores SIGTERM
        for name in ("nginx", "consul", "mirror"):
            stop_process(rd, name)


def clean(cfg, node):
    """Deletes the data of this node (local copies, datalake, logs) so the next start is a fresh cluster."""
    rd = run_dir(cfg, node)
    running = [f.stem for f in rd.glob("*.pid") if alive(int(f.read_text()))]
    if running:
        sys.exit(f"stop the node first, still running: {running}")
    shutil.rmtree(rd)
    print(f"removed {rd}")


def kill(cfg, worker_id=None, node=None):
    """kill -9 of one worker, or of every worker of a node (as if the machine had died)."""
    victims = [w for w in workers(cfg) if w["id"] == worker_id or (node and w["node"] == node)]
    if not victims:
        sys.exit("give an existing --worker or --node")
    for w in victims:
        rd = run_dir(cfg, w["node"])
        t = time.time()
        stop_process(rd, w["id"], sig=signal.SIGKILL, wait=5)
        print(f"killed {w['id']} at {t:.3f}")


def status(cfg):
    print(f"design {cfg['design']}")
    print(f"{'worker':<12}{'node':<10}{'roles':<22}{'ready':<7}{'books':>6}{'crawl':>7}{'index':>7}{'search':>9}")
    reachable = None
    for w in workers(cfg):
        url = f"http://{w['host']}:{w['port']}"
        try:
            s = http_json(url + "/internal/status", timeout=1.5)
            idx = s["index"]
            books = idx.get("books_local", idx.get("books_in_catalog"))
            d = s["done"]
            print(f"{w['id']:<12}{w['node']:<10}{','.join(s['roles']):<22}{str(s['ready']):<7}{books:>6}"
                  f"{d['crawl']:>7}{d['index']:>7}{d['search']:>9}")
            reachable = reachable or url
        except (urllib.error.URLError, OSError, ValueError):
            print(f"{w['id']:<12}{w['node']:<10}{'(not reachable)'}")
    if reachable:
        print("tasks:", http_json(reachable + "/internal/tasks"))
    g = cfg["gateway"]
    gw = gateway_host(cfg)
    try:
        health = http_json(f"http://{gw}:{g['consul_port']}/v1/health/service/search")
        states = {e["Service"]["ID"]: e["Checks"][-1]["Status"] for e in health}
        print("consul checks:", states)
        with urllib.request.urlopen(f"http://{gw}:{g['nginx_port']}/gateway/backends", timeout=2) as r:
            print("gateway pool:", r.read().decode().strip().replace("\n", " | "))
    except (urllib.error.URLError, OSError):
        print("gateway not reachable")


def submit(cfg, ids_file, first):
    ids = [int(x) for x in Path(ids_file).read_text().split()]
    if first:
        ids = ids[:first]
    for w in workers(cfg):
        try:
            r = http_json(f"http://{w['host']}:{w['port']}/internal/tasks", {"book_ids": ids}, "POST", timeout=30)
            print(f"submitted {len(ids)} books through {w['id']}: {r}")
            return
        except (urllib.error.URLError, OSError):
            continue
    sys.exit("no worker reachable")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["start", "stop", "status", "submit", "kill", "clean"])
    ap.add_argument("--config", required=True)
    ap.add_argument("--node")
    ap.add_argument("--worker", help="start, stop or kill only this worker")
    ap.add_argument("--ids", default="sample_data/ids.txt")
    ap.add_argument("--first", type=int, default=0, help="submit only the first N ids")
    a = ap.parse_args()
    cfg = load(a.config)
    if a.command in ("start", "stop", "clean") and a.node not in cfg["nodes"]:
        sys.exit(f"--node must be one of {list(cfg['nodes'])}")
    {"start": lambda: start(cfg, a.node, a.worker), "stop": lambda: stop(cfg, a.node, a.worker),
     "status": lambda: status(cfg), "submit": lambda: submit(cfg, a.ids, a.first),
     "kill": lambda: kill(cfg, a.worker, a.node), "clean": lambda: clean(cfg, a.node)}[a.command]()


if __name__ == "__main__":
    main()

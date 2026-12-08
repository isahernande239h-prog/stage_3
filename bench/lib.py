"""Helpers shared by the experiment scripts (only the standard library)."""
import csv
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "results"
sys.path.insert(0, str(REPO / "scripts"))
import node  # noqa: E402
from node import load, gateway_host  # noqa: E402,F401


def workers(cfg, include_spare=False):
    """Workers of the deployment file. Spare workers only start in the join test (bench/join.py)."""
    return [w for w in node.workers(cfg) if include_spare or not w.get("spare")]


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def get(url, timeout=2.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read())


def post(url, body, timeout=30.0):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def try_get(url, timeout=1.0):
    try:
        return get(url, timeout)
    except (urllib.error.URLError, OSError, ValueError):
        return None


def ready_state(w, timeout=0.3):
    """True if the worker is ready, False if it answers but is not ready (503), None if it doesn't answer."""
    try:
        with urllib.request.urlopen(worker_url(w) + "/internal/ready", timeout=timeout) as r:
            return json.loads(r.read()).get("ready", False)
    except urllib.error.HTTPError as e:
        return False if e.code == 503 else None
    except (urllib.error.URLError, OSError, ValueError):
        return None


def worker_url(w):
    return f"http://{w['host']}:{w['port']}"


def gateway_url(cfg):
    return f"http://{gateway_host(cfg)}:{cfg['gateway']['nginx_port']}"


def consul_url(cfg):
    return f"http://{gateway_host(cfg)}:{cfg['gateway']['consul_port']}"


def any_worker(cfg):
    """URL of the first worker that answers (the internal API is the same on all of them)."""
    for w in workers(cfg):
        if try_get(worker_url(w) + "/internal/health"):
            return worker_url(w)
    raise SystemExit("no worker answers")


def run_dir(run_id):
    d = RESULTS / run_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def register_run(run_id, cfg, kind, params, notes=""):
    """results/runs.csv: one line per run, to map run ids to tables and figures."""
    f = RESULTS / "runs.csv"
    new = not f.exists()
    RESULTS.mkdir(exist_ok=True)
    nodes = sorted({w["node"] for w in workers(cfg)})
    with open(f, "a", newline="") as out:
        wr = csv.writer(out)
        if new:
            wr.writerow(["run_id", "date", "kind", "design", "machines", "workers", "backup_count", "params", "notes"])
        wr.writerow([run_id, time.strftime("%Y-%m-%d %H:%M"), kind, cfg["design"], len(nodes), len(workers(cfg)),
                     cfg["backup_count"], json.dumps(params, sort_keys=True), notes])


def write_json(path, data):
    Path(path).write_text(json.dumps(data, indent=2, sort_keys=False))


def ids_from(file, first=0):
    ids = [int(x) for x in Path(file).read_text().split()]
    return ids[:first] if first else ids


def queries(file=REPO / "bench" / "queries.txt"):
    return [q.strip() for q in Path(file).read_text().splitlines() if q.strip() and not q.startswith("#")]

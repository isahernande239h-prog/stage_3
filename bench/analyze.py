"""Summary tables (and figures) of all the runs in results/, for the report.

    python3 bench/analyze.py            (after bench/collect.py has put together the lab computers)

The design and configuration of each run come from its id, <A|B>-<config>-<test>[-r<n>], for
example B-2m-2w-search-r1 (design B, config 2m-2w, search test, repetition 1). It writes:
    results/summary/ingest.csv      ingestion and indexing per run (+ cost of the index copies)
    results/summary/ingest_mean.csv the same, mean and standard deviation of the repetitions
    results/summary/search.csv      search per run and concurrency level (+ CPU of the servers)
    results/summary/search_mean.csv the same, mean of the repetitions
    results/summary/freshness.csv   index freshness
    results/summary/equivalence.csv equivalence of the backends and with the expected results
    results/summary/join.csv        timeline of a new worker joining
    results/summary/fault.csv       fault tests: timeline of each victim, failed requests, takeover, integrity
    results/summary/fault_load.csv  requests per second (ok / failed) during each fault test
    results/summary/figures/*.png   (if matplotlib is installed)
    results/RUNS.md                 every run, what it is and the files where it is summarized
"""
import csv
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "results"
OUT = RESULTS / "summary"
TESTS = {"ing", "pre", "eq", "matrix", "roles", "search", "fresh", "join", "fault", "res", "int", "demo"}
DESIGNS = {"A": "replicated", "B": "shared"}


def parse_id(run_id):
    """B-2m-2w-fault-r1-eq -> ('B', '2m-2w', 'fault', 'r1')."""
    t = run_id.split("-")
    i = next((k for k in range(1, len(t)) if t[k] in TESTS), len(t))
    rep = next((x for x in t[i + 1:] if x[:1] == "r" and x[1:].isdigit()), "")
    return t[0], "-".join(t[1:i]), t[i] if i < len(t) else "", rep


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def read_csv(path):
    try:
        with open(path, newline="") as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


def write_csv(name, rows):
    if not rows:
        return
    OUT.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with open(OUT / name, "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=fields)
        wr.writeheader()
        wr.writerows(rows)
    print(f"results/summary/{name}: {len(rows)} rows")


def mean_sd(values):
    values = [v for v in values if v is not None]
    if not values:
        return None, None
    return round(statistics.mean(values), 2), round(statistics.stdev(values), 2) if len(values) > 1 else None


def runs():
    info = {}
    for r in read_csv(RESULTS / "runs.csv"):
        info[r["run_id"]] = r
    for d in sorted(p for p in RESULTS.iterdir() if p.is_dir() and p.name not in ("summary", "logs", "hosts")):
        info.setdefault(d.name, {"run_id": d.name})
    return info


def base(run_id, info):
    letter, config, test, rep = parse_id(run_id)
    r = info.get(run_id, {})
    return {"run_id": run_id, "design": DESIGNS.get(letter, r.get("design", "")), "config": config, "rep": rep,
            "machines": r.get("machines", ""), "workers": r.get("workers", ""), "backups": r.get("backup_count", "")}


# ------------------------------------------------------------------ ingestion and copies of the index

def ingest_rows(info):
    rows = []
    for run_id in info:
        d = RESULTS / run_id
        j = read_json(d / "ingest.json")
        if not j:
            continue
        status = read_json(d / "status.json") or {}
        placement = read_json(d / "placement.json") or {}
        copies, maps = 0.0, defaultdict(float)
        for s in status.values():
            ix = (s or {}).get("index", {})
            copies += ix.get("local_index_MB", 0) + ix.get("postings_owned_MB", 0) + ix.get("postings_backup_MB", 0)
        for p in placement.values():
            for name, m in ((p or {}).get("maps") or {}).items():
                maps[name] += (m.get("owned_MB") or 0) + (m.get("backup_MB") or 0)
        rows.append({**base(run_id, info), "test": parse_id(run_id)[2], "books": j["books"], "failed": j["failed"],
                     "ingestion_s": j["ingestion_s"], "ingestion_docs_per_s": j["ingestion_docs_per_s"],
                     "indexing_s": j["indexing_s"], "indexing_docs_per_s": j["indexing_docs_per_s"],
                     "indexing_tokens_per_s": j["indexing_tokens_per_s"],
                     "indexing_postings_per_s": j["indexing_postings_per_s"],
                     "searchable_s": j["searchable_s"], "searchable_docs_per_s": j["searchable_docs_per_s"],
                     "index_copies_MB": round(copies, 1),
                     "cluster_maps_MB": round(sum(maps.values()), 1),
                     "documents_map_MB": round(maps.get("documents", 0), 1), "index_digest": j["index_digest"]})
    return rows


def ingest_means(rows):
    groups = defaultdict(list)
    for r in rows:
        if r["test"] == "ing":
            groups[(r["design"], r["config"])].append(r)
    out = []
    for (design, config), rs in sorted(groups.items()):
        row = {"design": design, "config": config, "machines": rs[0]["machines"], "workers": rs[0]["workers"],
               "repetitions": len(rs), "runs": " ".join(r["run_id"] for r in rs)}
        for k in ("ingestion_docs_per_s", "indexing_docs_per_s", "searchable_docs_per_s", "indexing_postings_per_s",
                  "index_copies_MB", "cluster_maps_MB"):
            row[k], row[k + "_sd"] = mean_sd([r[k] for r in rs])
        out.append(row)
    return out


# ------------------------------------------------------------------ search, with the CPU of the servers

def epoch(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()


def resources(info, design_letter, config):
    """resources_<node>.csv of the monitor run of that design and config (B-2m-2w-res)."""
    d = RESULTS / f"{design_letter}-{config}-res"
    return {f.stem.split("_", 1)[1]: read_csv(f) for f in sorted(d.glob("resources_*.csv"))} if d.is_dir() else {}


def window(rows, t0, t1):
    return [r for r in rows if t0 <= float(r["epoch"]) <= t1]


def search_rows(info):
    rows = []
    for run_id in info:
        d = RESULTS / run_id
        levels = read_csv(d / "search.csv")
        if not levels:
            continue
        letter, config, _, _ = parse_id(run_id)
        res = resources(info, letter, config)
        for lv in levels:
            s = read_json(d / f"c{lv['concurrency']}" / "summary.json") or {}
            row = {**base(run_id, info), "concurrency": int(lv["concurrency"]),
                   "throughput_ok_per_s": float(lv["throughput_ok_per_s"]), "mean_ms": float(lv["mean_ms"]),
                   "p95_ms": float(lv["p95_ms"]), "p99_ms": float(lv["p99_ms"]), "max_ms": float(lv["max_ms"]),
                   "errors": int(lv["errors"]), "mismatches": int(lv["mismatches"]),
                   "requests_by_worker": lv["by_worker"]}
            if s.get("measured_from") and res:
                t0 = epoch(s["measured_from"])
                t1 = t0 + float(s.get("duration_s", 0))
                for nodename, samples in res.items():
                    w = window(samples, t0, t1)
                    if w:
                        row[f"cpu_pct_{nodename}"] = round(statistics.mean(float(x["cpu_pct"]) for x in w), 1)
                        row[f"mem_used_MB_{nodename}"] = max(int(float(x["mem_used_mb"])) for x in w)
                        row[f"net_kB_s_{nodename}"] = round(statistics.mean(
                            float(x["net_sent_kb_s"]) + float(x["net_recv_kb_s"]) for x in w), 1)
            rows.append(row)
    return rows


def search_means(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[(r["design"], r["config"], r["concurrency"])].append(r)
    out = []
    for (design, config, c), rs in sorted(groups.items()):
        row = {"design": design, "config": config, "concurrency": c, "machines": rs[0]["machines"],
               "workers": rs[0]["workers"], "repetitions": len(rs), "runs": " ".join(r["run_id"] for r in rs)}
        for k in ("throughput_ok_per_s", "mean_ms", "p95_ms"):
            row[k], row[k + "_sd"] = mean_sd([r[k] for r in rs])
        row["max_ms"] = max(r["max_ms"] for r in rs)
        row["errors"] = sum(r["errors"] for r in rs)
        row["mismatches"] = sum(r["mismatches"] for r in rs)
        out.append(row)
    return out


# ------------------------------------------------------------------ freshness, equivalence, join

def simple_rows(info, filename, fields):
    rows = []
    for run_id in info:
        j = read_json(RESULTS / run_id / filename)
        if j:
            rows.append({**base(run_id, info), **{k: (json.dumps(j[k]) if isinstance(j.get(k), (list, dict))
                                                      else j.get(k)) for k in fields}})
    return rows


# ------------------------------------------------------------------ fault tests

def fault_rows(info):
    rows, load = [], []
    for run_id in info:
        d = RESULTS / run_id
        j = read_json(d / "fault.json")
        if not j:
            continue
        req = j.get("requests", {})
        row = {**base(run_id, info), "victims": " ".join(j["victims"]), "fault": j["fault"],
               "fault_at_s": j["fault_at_s"], "restore_at_s": j["restore_at_s"],
               "backups_on": j.get("backups_on"), "cluster_safe_before_fault": j.get("cluster_safe_before_fault"),
               "rate": j["rate"], "requests": req.get("requests"), "failed": req.get("failed"),
               "failed_pct": req.get("failed_pct"), "first_failure_s": req.get("first_failure_s"),
               "last_failure_s": req.get("last_failure_s"),
               "p95_ms": (j.get("load") or {}).get("p95_ms"), "max_ms": (j.get("load") or {}).get("max_ms"),
               "books_ingested_during_fault": j["books_ingested_during_fault"],
               "tasks_taken_over": j["tasks_taken_over"], "all_tasks_final_at_s": j["all_tasks_final_at_s"],
               "integrity_ok": j["integrity_ok"], "integrity_problems": "; ".join(j["integrity_problems"])}
        for key in ("left_cluster_s", "consul_not_passing_s", "out_of_pool_s", "back_in_cluster_s", "ready_again_s",
                    "back_in_pool_s"):
            vals = [v.get(key) for v in j["per_victim"].values() if v.get(key) is not None]
            row[key + "_max"] = max(vals) if vals else None
        eq = read_json(RESULTS / f"{run_id}-eq" / "equivalence.json")
        if eq:
            row["answers_after_recovery_ok"] = not eq["differences_between_backends"] and not eq.get(
                "differences_with_expected")
        rows.append(row)
        # requests per second around the fault (from the load generator log)
        per_s = defaultdict(lambda: [0, 0])
        reqs = read_csv(d / "load" / "requests.csv")
        if reqs:
            t0 = min(int(r["epoch_ms"]) for r in reqs) / 1000
            for r in reqs:
                sec = int(int(r["epoch_ms"]) / 1000 - t0)
                per_s[sec][0 if r["status"] == "200" else 1] += 1
            for sec in sorted(per_s)[:-1]:   # the last second is not complete
                load.append({"run_id": run_id, "t_s": sec, "ok": per_s[sec][0], "failed": per_s[sec][1]})
    return rows, load


# ------------------------------------------------------------------ figures (optional)

def figures(search_mean, ingest_mean, fault, fault_load):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed: no figures")
        return []
    figdir = OUT / "figures"
    figdir.mkdir(parents=True, exist_ok=True)
    colors = {"replicated": "#2A78D6", "shared": "#EB6834"}
    made = []
    if search_mean:
        for metric, label, name in (("throughput_ok_per_s", "successful queries per second", "search_throughput"),
                                    ("p95_ms", "p95 latency (ms)", "search_p95")):
            fig, ax = plt.subplots(figsize=(7, 4))
            styles = ["-", "--", ":", "-."]
            configs = sorted({r["config"] for r in search_mean})
            for design in ("replicated", "shared"):
                for i, config in enumerate(configs):
                    rs = sorted((r for r in search_mean if r["design"] == design and r["config"] == config),
                                key=lambda r: r["concurrency"])
                    if rs:
                        ax.plot([r["concurrency"] for r in rs], [r[metric] for r in rs], marker="o",
                                linestyle=styles[i % len(styles)], color=colors[design], label=f"{design} {config}")
            ax.set_xscale("log", base=2)
            ax.set_xlabel("concurrent clients")
            ax.set_ylabel(label)
            ax.grid(alpha=0.3)
            ax.legend(fontsize=8)
            fig.tight_layout()
            fig.savefig(figdir / f"{name}.png", dpi=150)
            plt.close(fig)
            made.append(f"{name}.png")
    if ingest_mean:
        fig, ax = plt.subplots(figsize=(7, 4))
        configs = sorted({r["config"] for r in ingest_mean})
        for k, design in enumerate(("replicated", "shared")):
            vals = [next((r["searchable_docs_per_s"] for r in ingest_mean
                          if r["design"] == design and r["config"] == c), 0) or 0 for c in configs]
            ax.bar([i + (k - 0.5) * 0.38 for i in range(len(configs))], vals, width=0.36, color=colors[design],
                   label=design)
        ax.set_xticks(range(len(configs)), configs)
        ax.set_ylabel("books searchable on every backend per second")
        ax.grid(axis="y", alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(figdir / "ingest.png", dpi=150)
        plt.close(fig)
        made.append("ingest.png")
    for f in fault:
        pts = [r for r in fault_load if r["run_id"] == f["run_id"]]
        if not pts:
            continue
        fig, ax = plt.subplots(figsize=(7, 3.2))
        ax.plot([p["t_s"] for p in pts], [p["ok"] for p in pts], color="#2A78D6", label="ok")
        ax.plot([p["t_s"] for p in pts], [p["failed"] for p in pts], color="#D62728", label="failed")
        for t, txt in ((f["fault_at_s"], "fault"), (f["restore_at_s"], "restore")):
            if t is not None:
                ax.axvline(t, color="#595959", linestyle="--", linewidth=1)
                ax.text(t, ax.get_ylim()[1] * 0.95, " " + txt, fontsize=8, va="top")
        ax.set_xlabel("time since the start of the load (s)")
        ax.set_ylabel("requests per second")
        ax.set_title(f["run_id"], fontsize=9)
        ax.grid(alpha=0.3)
        ax.legend(fontsize=8)
        fig.tight_layout()
        fig.savefig(figdir / f"{f['run_id']}.png", dpi=150)
        plt.close(fig)
        made.append(f"{f['run_id']}.png")
    print(f"results/summary/figures: {len(made)} figures")
    return made


# ------------------------------------------------------------------ run list

WHERE = {"ing": "summary/ingest.csv, ingest_mean.csv", "pre": "summary/ingest.csv (books indexed before a fault test)",
         "eq": "summary/equivalence.csv", "matrix": "matrix.csv, inventory.csv (node-by-task matrix)",
         "roles": "roles.txt (role changed at run time)", "search": "summary/search.csv, search_mean.csv",
         "fresh": "summary/freshness.csv", "join": "summary/join.csv", "fault": "summary/fault.csv, fault_load.csv",
         "res": "resources_<node>.csv (CPU, memory and network per node, used in summary/search.csv)",
         "int": "integrity.json", "demo": "run recorded in the video"}


def runs_md(info):
    lines = ["# Runs", "", "Generated by `bench/analyze.py`. Every folder in `results/` is one run; this table says "
             "what each one is and where it is summarized. The report refers to the runs by these ids.", "",
             "| run id | date | test | design | config | machines | workers | backups | summarized in |",
             "|---|---|---|---|---|---|---|---|---|"]
    for run_id, r in sorted(info.items()):
        letter, config, test, _ = parse_id(run_id)
        if test == "fault" and run_id.endswith("-eq"):
            test, where = "eq", "summary/fault.csv (answers after the recovery)"
        else:
            where = WHERE.get(test, "")
        lines.append(f"| {run_id} | {r.get('date', '')} | {test} | {DESIGNS.get(letter, '')} | {config} | "
                     f"{r.get('machines', '')} | {r.get('workers', '')} | {r.get('backup_count', '')} | {where} |")
    (RESULTS / "RUNS.md").write_text("\n".join(lines) + "\n")
    print(f"results/RUNS.md: {len(info)} runs")


def main():
    if not RESULTS.is_dir():
        sys.exit("no results/ folder yet")
    info = runs()
    ingest = ingest_rows(info)
    ingest_mean = ingest_means(ingest)
    search = search_rows(info)
    search_mean = search_means(search)
    fault, fault_load = fault_rows(info)
    write_csv("ingest.csv", ingest)
    write_csv("ingest_mean.csv", ingest_mean)
    write_csv("search.csv", search)
    write_csv("search_mean.csv", search_mean)
    write_csv("freshness.csv", simple_rows(info, "freshness.json", [
        "books", "never_visible", "freshness_mean_ms", "freshness_p95_ms", "freshness_max_ms", "all_backends_mean_ms",
        "all_backends_max_ms", "submit_to_indexed_mean_ms"]))
    write_csv("equivalence.csv", simple_rows(info, "equivalence.json", [
        "backends", "queries", "differences_between_backends", "results_digest", "differences_with_expected"]))
    write_csv("join.csv", simple_rows(info, "join.json", [
        "worker", "machine", "started_at_s", "joined_cluster_s", "http_up_s", "ready_s", "consul_registered_s",
        "consul_passing_s", "in_pool_s", "first_request_s", "first_request_id", "requests_served",
        "failed_requests"]))
    write_csv("fault.csv", fault)
    write_csv("fault_load.csv", fault_load)
    figures(search_mean, ingest_mean, fault, fault_load)
    runs_md(info)


if __name__ == "__main__":
    main()

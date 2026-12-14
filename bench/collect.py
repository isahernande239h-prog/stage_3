"""Puts together the results of the lab computers in results/ of this repository.

Each computer writes its own runs in its own results/ folder: the clients the load, ingestion and
fault runs, and each server the resources_<node>.csv of bench/monitor.py and its logs. At the end of
a session every computer makes `tar czf ~/s3_$(hostname)_$(date +%F).tgz results`, and here:

    python3 bench/collect.py ~/usb/s3_*.tgz            (or folders that contain a results/ folder)

Run folders with the same id are merged (a file that already exists with different content is kept
with the computer name added to its name), and the lines of the runs.csv files are joined without
repeating any, sorted by date.
"""
import argparse
import csv
import filecmp
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "results"


def results_dir(src, tmp):
    src = Path(src).expanduser()
    if src.is_file():
        dest = Path(tmp) / src.name.split(".")[0]
        with tarfile.open(src) as t:
            try:
                t.extractall(dest, filter="data")
            except TypeError:   # Python without extraction filters (before 3.10.12)
                t.extractall(dest)
        src = dest
    found = src if (src / "runs.csv").exists() or src.name == "results" else src / "results"
    if not found.is_dir():
        sys.exit(f"no results/ folder in {src}")
    return found


def merge_tree(src, dest, origin):
    copied = 0
    for f in src.rglob("*"):
        if f.is_dir() or f.name == "runs.csv" and f.parent == src:
            continue
        target = dest / f.relative_to(src)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if filecmp.cmp(f, target, shallow=False):
                continue
            target = target.with_name(f"{target.stem}_{origin}{target.suffix}")
        shutil.copy2(f, target)
        copied += 1
    return copied


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("sources", nargs="+", help=".tgz files or folders with the results of each computer")
    a = ap.parse_args()
    RESULTS.mkdir(exist_ok=True)
    header, rows = None, []
    if (RESULTS / "runs.csv").exists():
        with open(RESULTS / "runs.csv") as f:
            r = csv.reader(f)
            header = next(r)
            rows = [tuple(x) for x in r]
    with tempfile.TemporaryDirectory() as tmp:
        for src in a.sources:
            d = results_dir(src, tmp)
            origin = Path(src).name.split(".")[0]
            n = merge_tree(d, RESULTS, origin)
            new = 0
            if (d / "runs.csv").exists():
                with open(d / "runs.csv") as f:
                    r = csv.reader(f)
                    h = next(r)
                    header = header or h
                    for x in r:
                        if tuple(x) not in rows:
                            rows.append(tuple(x))
                            new += 1
            print(f"{src}: {n} files, {new} new runs")
    if header:
        rows.sort(key=lambda x: (x[1], x[0]))
        with open(RESULTS / "runs.csv", "w", newline="") as f:
            wr = csv.writer(f)
            wr.writerow(header)
            wr.writerows(rows)
        print(f"results/runs.csv: {len(rows)} runs")


if __name__ == "__main__":
    main()

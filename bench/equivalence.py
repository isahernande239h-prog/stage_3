"""Checks that every search backend gives the same answers before comparing speeds.

    python bench/equivalence.py --config deploy/lab/shared-2m-2w.json --run-id B-2m-2w-eq
    python bench/equivalence.py --config ... --save bench/expected_400.json     (reference results)
    python bench/equivalence.py --config ... --expected bench/expected_400.json  (compare with them)

Each query of bench/queries.txt is sent directly to every worker (not through the gateway) and the
lists of book ids are compared. With --expected they are also compared with a reference file, so the
two designs can be checked against the same logical index state.
"""
import argparse
import hashlib
import json
import urllib.parse

from lib import get, load, log, queries, register_run, run_dir, try_get, worker_url, workers, write_json


def results(url, q, limit):
    r = get(f"{url}/search?limit={limit}&q={urllib.parse.quote(q)}", timeout=10)
    return [x["book_id"] for x in r["results"]], r["total"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--run-id")
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--save")
    ap.add_argument("--expected")
    a = ap.parse_args()
    cfg = load(a.config)
    qs = queries()
    backends = [w for w in workers(cfg) if (try_get(worker_url(w) + "/internal/ready") or {}).get("ready")]
    if not backends:
        raise SystemExit("no ready backend")
    answers = {w["id"]: {q: results(worker_url(w), q, a.limit)[0] for q in qs} for w in backends}
    reference = answers[backends[0]["id"]]
    differences = [(w, q) for w, ans in answers.items() for q in qs if ans[q] != reference[q]]
    digest = hashlib.sha256(json.dumps(reference, sort_keys=True).encode()).hexdigest()[:16]
    report = {"backends": [w["id"] for w in backends], "queries": len(qs), "differences_between_backends":
              [{"worker": w, "query": q} for w, q in differences], "results_digest": digest}
    if a.expected:
        expected = json.load(open(a.expected))
        report["differences_with_expected"] = [q for q in qs if reference[q] != expected.get(q)]
    if a.save:
        write_json(a.save, reference)
        log(f"reference results saved in {a.save}")
    log(f"{len(backends)} backends, {len(qs)} queries, {len(differences)} differences between backends, "
        f"digest {digest}" + (f", {len(report['differences_with_expected'])} differences with the expected results"
                              if a.expected else ""))
    if a.run_id:
        write_json(run_dir(a.run_id) / "equivalence.json", report)
        register_run(a.run_id, cfg, "equivalence", {"limit": a.limit})


if __name__ == "__main__":
    main()

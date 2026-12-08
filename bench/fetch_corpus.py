"""Downloads the benchmark books from Project Gutenberg once, so the experiments don't depend on it.

    python bench/fetch_corpus.py --cache corpus

The ids are the ones of bench/corpus_ids.txt (the same 400 books used in stage 1 and stage 2). The
files are saved as they come (pg<id>.txt) and the gateway serves them with scripts/mirror_server.py.
It waits --delay seconds between requests, and books already in the folder are not downloaded again.
"""
import argparse
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
URL = "https://www.gutenberg.org/cache/epub/{id}/pg{id}.txt"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cache", default=str(REPO / "corpus"))
    ap.add_argument("--ids", default=str(REPO / "bench" / "corpus_ids.txt"))
    ap.add_argument("--delay", type=float, default=1.0)
    a = ap.parse_args()
    cache = Path(a.cache).expanduser()
    cache.mkdir(parents=True, exist_ok=True)
    ids = [int(x) for x in Path(a.ids).read_text().split()]
    todo = [i for i in ids if not (cache / f"pg{i}.txt").exists()]
    print(f"{len(ids)} books, {len(ids) - len(todo)} already in {cache}")
    failed = []
    for n, book in enumerate(todo, 1):
        req = urllib.request.Request(URL.format(id=book), headers={"User-Agent": "ulpgc-bigdata-stage3/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                data = r.read()
            tmp = cache / f"pg{book}.txt.part"
            tmp.write_bytes(data)
            tmp.rename(cache / f"pg{book}.txt")
        except (urllib.error.URLError, OSError) as e:
            failed.append((book, str(e)))
        if n % 25 == 0:
            print(f"{n}/{len(todo)}", flush=True)
        time.sleep(a.delay)
    print(f"done, {len(failed)} failed")
    for book, err in failed:
        print(f"  {book}: {err}")


if __name__ == "__main__":
    main()

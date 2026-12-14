# Stage 3 - Distributed search cluster

[![tests](https://github.com/isahernande239h-prog/stage_3/actions/workflows/tests.yml/badge.svg)](https://github.com/isahernande239h-prog/stage_3/actions/workflows/tests.yml)

Third stage of the Big Data project (Degree in Data Science and Engineering, ULPGC). The search
engine from [stage 1](https://github.com/isahernande239h-prog/stage_1) and
[stage 2](https://github.com/isahernande239h-prog/stage_2) now runs as a cluster of several
computers, with every service replicated, and two designs of the index are compared.

Demonstration video: *(link added after the recording in the lab)*

## The two designs

Both designs use the same program (`worker.jar`), the same crawler, tokenizer and ranking as stage 2,
and the same coordination (Hazelcast). What changes is where the index lives and how an update gets
to the searches.

| | Design A: `replicated` | Design B: `shared` |
|---|---|---|
| Index placement | every search worker has a complete copy on its disk (SQLite) | one logical index in the RAM of the cluster: postings partitioned by term, with backups on other members |
| Update propagation | the indexer stores the update in the cluster and each copy fetches and applies it | the indexer writes the postings directly (entry processors run on the members that own the terms) |
| Where a query runs | locally, on the worker that gets the request | on the worker that gets the request, after fetching the postings of its terms from their owners |
| A search sees an update | when that worker has applied it to its copy | as soon as the book is in the catalog, on every worker at once |
| Ready to serve | the copy is built, the sync is making progress and it is at most `READY_MAX_LAG` books behind the best copy | the worker is in the cluster and its catalog copy is at most `READY_MAX_LAG` books behind |

## How it works

**Workers.** There is a single application, `worker.jar`. Every worker can crawl, index and search;
which of these it does is configuration (`ROLES`) and can also be changed while it runs with
`PUT /internal/roles`. Every worker is a Hazelcast member (embedded), so the shared state lives in the
memory of the workers themselves, with `BACKUP_COUNT` backups of each partition on other members
(on another machine when there are several: host-aware partition groups).

**Finding and claiming work.** `POST /internal/tasks` adds books to the `tasks` map (one entry per
book, nothing is added twice) and to the crawl queue. A crawler takes an id from the queue and claims
the book with a compare-and-set on its task (`IMap.replace(id, old, new)`), which gives it a lease.
When the document is stored, the task becomes `CRAWLED` and the id goes to the index queue, so an
indexer only gets books whose document is ready. Indexing ends with `INDEXED` and a version number.
The task keeps who crawled and indexed it and the attempt id (`crawl-1342-1`, `index-1342-2`...).

**Failures.** Every member checks the tasks it owns every 2 s: a step whose owner is no longer in the
cluster (or whose lease has expired) goes back to the queue and another worker does it. The owner
is the worker id plus the start time of the process, so the steps of a worker that died are not
confused with the same worker started again. Permanent errors (book not found, no START/END markers)
go to `FAILED`; other errors are retried up to 3 times.

**Documents.** Stored in the `documents` map (partitioned, with backups), with the checksum of the
file as downloaded and of the content. Each crawler also keeps a copy on its local disk (range layout
from stage 1), which it puts back in the cluster when it starts if the cluster has lost it; if a
document is missing when an indexer needs it, the book is downloaded again. Any indexer, on any
machine, reads the document from the map: nothing has to be copied by hand.

**What the cluster still depends on.** The gateway machine runs a single Consul server, nginx and the
Gutenberg mirror used in the experiments. If it goes down, the workers keep their data and keep
working, but the public API (nginx) is not reachable and new instances can't be discovered.

## Discovery and routing

- Each worker registers itself in Consul when it starts (`search` service, id = worker id, tags with
  the design and the machine) with an HTTP check on `GET /internal/ready` every 1 s. The check
  answers 200 only when the worker has the search role and its index state is good enough (see the
  table above), and 503 with the reason otherwise.
- consul-template renders the nginx upstream from the instances whose check is passing
  (`service "search|passing"`) and reloads nginx when the set changes:
  [deploy/gateway/nginx.conf.ctmpl](deploy/gateway/nginx.conf.ctmpl).
- nginx retries once on another backend if one fails before answering (`proxy_next_upstream`), adds
  `X-Request-Id` to every request and returns `X-Upstream`. The worker answers with `X-Worker-Id`.
  The nginx access log has one line per request with the backend and the request id.

### Public API (through the gateway, port 8080)

| Public route | Worker route | |
|---|---|---|
| `GET /api/search?q=...&author=&language=&year=&offset=&limit=` | `GET /search` | search with filters and pagination (same as stage 2) |
| `GET /api/search/filters` | `GET /search/filters` | languages and years that can be used as filters |
| `GET /api/books/{id}` | `GET /books/{id}` | metadata of an indexed book |

Anything else returns 404 at the gateway. The `/internal/...` routes of the workers (health,
readiness, status, tasks, documents, placement, roles, metrics) are only reachable on the worker
ports, inside the lab network. `GET /gateway/backends` on the gateway shows the pool that is
currently rendered (used by the experiments).

## Repository

```
worker/          the application (Java 17, Javalin, Hazelcast, SQLite) -> worker/target/worker.jar
loadgen/         load generator for the search API                   -> loadgen/target/loadgen.jar
deploy/gateway/  nginx template for consul-template
deploy/local/    the two designs on one machine (only for development)
deploy/lab/      machines.example.json and make_configs.py (deployment files of the experiments)
scripts/         node.py (starts and stops what a machine runs), check_machine.py and the Gutenberg mirror
bench/           experiment scripts, corpus ids, queries and expected results
sample_data/     12 books for the tests and the local deployment
results/         raw results of the experiments, one folder per run id (results/runs.csv, results/RUNS.md)
```

## Requirements

| | Version used | Needed on |
|---|---|---|
| Java (JDK) | 17.0.21 | every machine |
| Maven | 3.9.9 | every machine (or copy the jars) |
| Python | 3.10 or newer (3.12 used), standard library only; `psutil` for `bench/monitor.py`, `matplotlib` (optional) for the figures of `bench/analyze.py` | every machine |
| Consul | 2.1.1 | gateway machine |
| consul-template | 0.43.1 | gateway machine |
| nginx | 1.30.8 (any recent version with the rewrite module) | gateway machine |

Libraries (downloaded by Maven): Hazelcast 5.7.0, Javalin 6.1.3, Gson 2.11.0, sqlite-jdbc 3.46.1.0,
slf4j-simple 2.0.9, JUnit 5.10.2.

Consul and consul-template are single binaries from releases.hashicorp.com; nginx can come from the
package manager (`apt install nginx`, `brew install nginx`). `scripts/node.py` looks for them in the
`PATH`, or in the folder given by `S3_TOOLS` (`$S3_TOOLS/bin/consul`, `$S3_TOOLS/nginx/sbin/nginx`).
The scripts use POSIX signals, so the machines must run Linux or macOS.

## Building

```bash
mvn install     # builds worker.jar and loadgen.jar and runs the tests
```

## Running both designs on one machine (development)

```bash
python3 scripts/node.py start  --config deploy/local/shared.json --node local
python3 scripts/node.py submit --config deploy/local/shared.json --ids sample_data/ids.txt
python3 scripts/node.py status --config deploy/local/shared.json
curl 'http://127.0.0.1:8080/api/search?q=king+england'
python3 scripts/node.py stop   --config deploy/local/shared.json --node local
```

`deploy/local/replicated.json` is the same for design A. This only checks that everything works:
all the workers are on one computer, so it is not a cluster.

## Deploying on the lab machines

The lab setup uses four computers: two servers and two clients.

| Computer | Name in the files | Runs |
|---|---|---|
| server 1 | `pc1` | gateway (Consul, consul-template, nginx and the Gutenberg mirror) and its workers |
| server 2 | `pc2` | workers (the fault tests take this machine down) |
| client 1 | - | search load: `search_bench.py`, `fault.py`, `join.py` (always through the gateway) |
| client 2 | - | ingestion and checks: `ingest.py`, `equivalence.py`, `matrix.py`, `freshness.py` |

1. On every machine: clone the repository and run `mvn install` (or copy the two jars).
2. On server 1 and client 1: put the books in `corpus/`, either with `python3 bench/fetch_corpus.py`
   (400 books, 1 s between requests) or by copying the folder. Server 1 serves them to the crawlers
   and client 1 uses them to check the checksums after the fault tests.
3. Copy `deploy/lab/machines.example.json` to `deploy/lab/machines.json`, write the IP addresses of
   the two servers and run `python3 deploy/lab/make_configs.py`. It writes one file per design and
   configuration: `baseline` (one worker on pc1), `2m-1w`, `2m-2w` and `2m-3w` (one, two or three
   workers on each server) and `split`. Copy the same files to all the machines.
4. Check every machine before starting anything. It looks for Java, Python, the jar, the tools of
   the gateway and the corpus, checks that the IP address of the node belongs to that computer and
   that the ports are free:
   ```bash
   python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --node pc1   # on server 1
   python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --node pc2   # on server 2
   python3 scripts/check_machine.py --config deploy/lab/shared-2m-2w.json --client     # on the clients
   ```
   With `--running` it checks instead that nginx, Consul, the mirror and every worker answer from
   that computer.
5. Start the gateway machine first and then the other one, each with its own name:
   ```bash
   python3 scripts/node.py start --config deploy/lab/shared-2m-2w.json --node pc1   # gateway + its workers
   python3 scripts/node.py start --config deploy/lab/shared-2m-2w.json --node pc2
   python3 scripts/node.py status --config deploy/lab/shared-2m-2w.json             # from any machine
   ```
6. To switch design or configuration: `stop` and `clean` on both servers, then `start` with the
   other file. The ports used are 8080 (nginx), 8500 (Consul), 8765 (mirror), 8081-8084 (workers)
   and 5701-5720 (Hazelcast); they must be open between the four machines.

### Configuration of the tools

- **Consul**: one server agent on the gateway machine,
  `consul agent -server -bootstrap-expect=1 -ui -bind=<gateway ip> -client=0.0.0.0`. The workers use
  its HTTP API to register (`PUT /v1/agent/service/register`, check every 1 s with a 1 s timeout,
  deregistered on shutdown or after 10 min critical).
- **consul-template**: `-template=nginx.conf.ctmpl:nginx.conf:"nginx -s reload"`.
- **nginx**: [deploy/gateway/nginx.conf.ctmpl](deploy/gateway/nginx.conf.ctmpl) (upstream with
  `max_fails=1 fail_timeout=2s`, keepalive, one retry on another backend, 1 s connect timeout).
- **Hazelcast** (embedded in the workers): TCP/IP join with the machines of the deployment file,
  multicast off, heartbeat every 1 s, a member is removed after 10 s without heartbeats, graceful
  shutdown on SIGTERM, `BACKUP_COUNT` synchronous backups, host-aware partition groups.
- **Workers**: environment variables, set by `node.py` from the deployment file:

| Variable | Default | |
|---|---|---|
| `WORKER_ID`, `NODE_NAME` | `<host>-<port>`, host name | identity of the worker and of its machine |
| `PUBLIC_HOST`, `PORT` | 127.0.0.1, 8081 | address the others use to reach it |
| `DESIGN` | replicated | `replicated` (A) or `shared` (B) |
| `ROLES` | crawl,index,search | any combination, `all` or `none` |
| `CLUSTER_NAME`, `CLUSTER_MEMBERS` | search-engine, 127.0.0.1 | Hazelcast cluster |
| `BACKUP_COUNT` | 1 | backups of each partition |
| `CRAWL_THREADS`, `INDEX_THREADS` | 2, 2 | threads of each role |
| `HTTP_MAX_THREADS` | 0 (Javalin default, 8-250) | |
| `LEASE_SECONDS`, `MAX_ATTEMPTS` | 60, 3 | task leases and retries |
| `READY_MAX_LAG` | 25 | readiness threshold (books) |
| `GUTENBERG_BASE_URL`, `CRAWL_MIN_INTERVAL_MS` | gutenberg.org, 1000 | the experiments use the mirror with no wait |
| `CONSUL_URL` | (empty: no registration) | |
| `DATA_DIR` | data/<worker id> | local datalake and (design A) local index |

## Experiments

All the scripts are in `bench/` and only need the deployment file. Each run writes to
`results/<run-id>/` and adds a line to `results/runs.csv` (run id, date, kind, design, machines,
workers, backups, parameters), which is what the tables and figures of the report refer to.

| Script | What it measures |
|---|---|
| `ingest.py` | ingestion (documents stored per second until all are `CRAWLED`), indexing (documents, tokens and postings per second until all are `INDEXED`) and the time until every search backend sees all the books |
| `equivalence.py` | that every backend gives the same answers, and the same as `bench/expected_*.json` |
| `search_bench.py` | search throughput, mean/p95/p99/max latency, errors and timeouts at several concurrency levels, through the gateway |
| `freshness.py` | time from an update being published until each backend returns the book |
| `matrix.py` | node-by-task matrix (with task and request ids) and inventory of hosts, processes and threads |
| `join.py` | a new worker joins under load: cluster, Consul, nginx pool and first request served |
| `fault.py` | kills workers or a whole machine under load and during an ingestion; records the routing pool, Consul checks, failed requests, tasks taken over and the integrity check |
| `integrity.py` | lost, corrupt, duplicated or stale documents, tasks, publications and answers |
| `monitor.py` | CPU, memory and network of a machine and of each of its processes (run on every machine) |

The corpus is the 400 books of `bench/corpus_ids.txt` (the same as in stages 1 and 2); the first 380
are used in the ingestion runs and the last 20 in the freshness runs. The queries are the 24 of
`bench/queries.txt`, and `bench/expected_380.json` / `expected_400.json` have their expected results.

Example of a full run of one configuration:

```bash
C=deploy/lab/shared-2m-2w.json
python3 bench/monitor.py      --config $C --node pc1 --run-id B-2m-2w-res     # on pc1 (and the same on pc2)
python3 bench/ingest.py       --config $C --run-id B-2m-2w-ing-r1 --first 380
python3 bench/equivalence.py  --config $C --run-id B-2m-2w-eq --expected bench/expected_380.json
python3 bench/matrix.py       --config $C --run-id B-2m-2w-matrix
python3 bench/search_bench.py --config $C --run-id B-2m-2w-search-r1 --concurrency 1,8,32,64 \
        --warmup 10 --duration 30 --expected bench/expected_380.json
python3 bench/freshness.py    --config $C --run-id B-2m-2w-fresh --skip 380 --books 20
python3 bench/join.py         --config $C --run-id B-2m-2w-join --worker pc2-w3 \
        --start-cmd "ssh pc2 'cd stage_3 && python3 scripts/node.py start --config $C --node pc2 --worker pc2-w3'"
```

Fault test (from a clean deployment with the first 200 books indexed; the other 200 are submitted
1 s before the fault, so there are crawl and index tasks on the victims when they die):

```bash
python3 bench/ingest.py --config $C --run-id B-2m-2w-pre-f1 --first 200
python3 bench/fault.py  --config $C --run-id B-2m-2w-fault-r1 --skip 200 --ingest 200 \
        --victims pc2-w1,pc2-w2 --fault-at 20 --restore-at 50 --duration 80 --cache corpus \
        --fault-cmd   "ssh pc2 'cd stage_3 && python3 scripts/node.py kill  --config $C --node pc2'" \
        --restore-cmd "ssh pc2 'cd stage_3 && python3 scripts/node.py start --config $C --node pc2'"
python3 bench/equivalence.py --config $C --run-id B-2m-2w-fault-r1-eq --expected bench/expected_400.json
```

Without ssh between the machines, `join.py --manual` and `fault.py --manual --manual-restore` ask
for the action to be done by hand on pc2 and for Enter to be pressed at that moment.

## Results

Every machine writes its runs to its own `results/` folder. At the end of a session they are put
together and summarized on one machine:

```bash
tar czf ~/s3_$(hostname).tgz results    # on every computer that ran something
python3 bench/collect.py ~/s3_*.tgz     # merges the run folders and runs.csv into this repository
python3 bench/analyze.py                # results/summary/*.csv, figures and results/RUNS.md
```

`collect.py` never overwrites a file with different content: it keeps both and adds the name of the
machine to the second one. `analyze.py` reads the run ids (`<A|B>-<config>-<test>[-r<n>]`) and
writes one CSV per measurement in `results/summary/` (ingestion, search, freshness, equivalence,
join and fault tests, with the CPU, memory and network of each server during the search runs) and
`results/RUNS.md`, the list of all the runs and the table or figure of the report where each one is
used.

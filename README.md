# Stage 3 - Distributed search cluster

Third stage of the Big Data project (Degree in Data Science and Engineering, ULPGC). The search
engine from [stage 1](https://github.com/isahernande239h-prog/stage_1) and
[stage 2](https://github.com/isahernande239h-prog/stage_2) now runs on several machines.

Work in progress.

## Worker

There is a single program, `worker.jar`, that can crawl, index and search. Every worker is also a
Hazelcast member, so the shared state (tasks, documents and the index) lives in the memory of the
cluster, with backups on other members.

```bash
mvn install     # builds worker/target/worker.jar and runs the tests
```

# Database comparison

`compare` measures databases against each other on equal terms: the same rows and queries, the same CPUs and memory, and the same promise behind a write acknowledgement. It starts each system in Docker on an empty disk, checks its answers, measures it, and writes a JSON report.

```bash
./run-all.sh                                        # everything, several hours
go run . run -workload docs -system cassandra       # one run
go run . report results/*.json                      # Markdown tables
```

It needs Linux, Docker, Go, `strace` and root (to trace the servers). Datasets are downloaded once to `~/.cache/logpose-yardstick`. `go run . run -h` lists the systems and flags.

## Workloads

| Workload | Rows | Measures |
| --- | --- | --- |
| `docs` | 1M rows of about 1 KB | Durable load, point reads and writes, primary key ranges, equality and range indexes, two predicates, read/write mixes |
| `tiny` | 200M rows of a key and 8 bytes, with 2 GiB of server memory | How a store copes when bookkeeping per row outgrows memory |
| `vectors` | 100k or 1M Cohere Wikipedia embeddings, 768 dimensions, cosine | Throughput and latency at recall 0.90, 0.95 and 0.99, unfiltered and with filters that match 0.1% to 99% of rows, search during rewrites, and the time until a write is searchable |
| `words` | 1M Wikipedia passages, 1,000 real questions | BM25 top 10 |
| `sparse` | 1M SPLADE vectors of MS MARCO passages | Inner product top 10 |

Vector filters come in two kinds. `rank` is independent of the vectors. `near` keeps the rows closest to one point, so most queries are far from every match, which is the hard case for a graph index.

## What makes it fair

- **CPUs.** The server gets CPUs 0 and 1, and the client gets 2 and 3. Reports record the cores each side used. A dagger in the tables marks figures where the client used over 80% of its CPUs, so the server might have done more. Bulk loads use eight clients for every system, so they compare that setup and not each system's best.
- **Durability.** With `-durability fsync`, the default, a write is on disk before it is acknowledged. For `docs`, the harness checks this with `strace`, stores what it saw, and stops if writes are acknowledged without a sync. `-durability default` is what each vendor ships.
- **Recall.** Exact answers come from a brute-force scan. Each system is measured at the cheapest setting tried that reaches the target.
- **Answers.** `docs` rows are a function of their key, so the harness checks index queries row by row before it times them. A system without an index for a query is reported as such, not timed on a full scan.
- **Steady state.** Loading ends with each system's own flush, compaction and index build, timed separately. Every operation runs unmeasured first, to warm caches and compilers.

## Reading the results

- Only compare results with the same `machine` and `limits`.
- Clients send their next request when the last one returns. Latency at high client counts is mostly queueing.
- `mount_options` with `nobarrier` means the disk acknowledges syncs without flushing its cache. Synced writes are then faster than on ordinary hardware, for every system.
- Everything fits in memory except in `tiny`. These runs say nothing about large disk-resident data, clusters or replication.

## Adding a system

Implement the interfaces in `adapter.go` for the workloads it supports, and add an entry to `systems` in `server.go`.

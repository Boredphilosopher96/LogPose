# Database comparison

`compare` measures databases against each other on equal terms: the same rows and queries, the same CPUs and memory, and the same promise behind a write acknowledgement. It starts each system in Docker on an empty disk, checks its answers, measures it, and writes a JSON report.

```bash
./run-all.sh                                        # everything, three rounds, a day or more
go run . run -workload docs -system cassandra       # one run
go run . report results/*.json                      # Markdown tables
```

It needs Linux, Docker, Go, `strace` and root (to trace the servers). Datasets are downloaded once to `~/.cache/logpose-yardstick`. `go run . run -h` lists the systems and flags.

## Workloads

| Workload | Rows | Measures |
| --- | --- | --- |
| `docs` | 1M or 8M rows of about 1 KB | Durable load, point reads and writes, 100 keys at once, primary key ranges, equality and range indexes, two predicates, read/write mixes |
| `tiny` | 200M rows of a key and 8 bytes, with 2 GiB of server memory | How a store copes when bookkeeping per row outgrows memory |
| `vectors` | 100k or 1M Cohere Wikipedia embeddings, 768 dimensions, cosine | Throughput and latency at recall 0.90, 0.95 and 0.99, unfiltered and with filters that match 0.1% to 99% of rows, search during rewrites, and the time until a write is searchable |
| `words` | 1M Wikipedia passages, 1,000 real questions | BM25 top 10 |
| `sparse` | 1M SPLADE vectors of MS MARCO passages | Inner product top 10 |

Vector filters come in two kinds. `rank` is independent of the vectors. `near` keeps the rows closest to one point, so most queries are far from every match, which is the hard case for a graph index.

## What makes it fair

- **CPUs.** The server gets CPUs 0 and 1, and the client gets 2 and 3. Reports record the cores each side used. A dagger in the tables marks figures where the client used over 80% of its CPUs, so the server might have done more. Bulk loads use eight clients for every system, so they compare that setup and not each system's best.
- **Durability.** With `-durability fsync`, the default, a write is on disk before it is acknowledged. For `docs`, the harness checks this with `strace`, stores what it saw, and stops if writes are acknowledged without a sync. It can't see an acknowledgement sent before its sync ends. To test that by hand, slow every sync with `strace -f -p PID -e trace=fsync,fdatasync,msync -e inject=fsync,fdatasync,msync:delay_enter=20000`: a single client's writes must then take over 20 ms. They do for LogPose, Cassandra and Milvus. `-durability default` is what each vendor ships.
- **Recall.** Exact answers come from a brute-force scan. Each system is measured at the cheapest setting tried that reaches the target.
- **Answers.** `docs` rows are a function of their key, so the harness checks index queries row by row before it times them. A system without an index for a query is reported as such, not timed on a full scan.
- **Steady state.** Loading ends with each system's own flush, compaction and index build, timed separately. Every operation runs unmeasured first, to warm caches and compilers.

## Reading the results

- Only compare results with the same `machine` and `limits`.
- LogPose has no client library, so its adapter uses `fasthttp` and `sonic`. With Go's own HTTP client and JSON decoder, the client runs out of CPU at about 57k point reads/s while the server uses one of its two cores. `wrk`, which decodes nothing, gets up to 151k from the same server.
- Point reads hide what a system does well with many rows. Milvus does nearly the same work for one key as for 100, so look at `100 random keys` too.
- Clients send their next request when the last one returns. Latency at high client counts is mostly queueing.
- `mount_options` with `nobarrier` means the disk acknowledges syncs without flushing its cache. Synced writes are then faster than on ordinary hardware, for every system.
- `docs` at 1M rows and `vectors` fit in memory. `docs` at 8M rows with 6 GiB doesn't, but this cloud disk answers a random read in about 0.1 ms, so expect a larger drop on slower disks. No run says anything about clusters or replication.
- Cassandra runs twice. `cassandra-mmap` reads uncompressed files through memory maps, which is its faster setup in memory. `cassandra` keeps its default file access, which is faster once data outgrows memory. Compare with the better one.
- Its index queries go through SAI. A Cassandra user would more likely keep a second table in the order of the query, and then `primary key range` is the figure to look at.

## What the published results cover

`results/` holds LogPose, Cassandra and Milvus on `docs` (three rounds at 1M rows, one at 8M without Milvus), and LogPose and Milvus on `vectors` at 100k rows, `words` and `sparse` (two rounds) and on `vectors` at 1M rows (one). All ran on one 4-CPU cloud machine, with a LogPose built from 5a0f608.

LogPose doesn't win everything. At 1M vectors, Milvus is 1.3x faster when a filter keeps 0.1% of rows, and its compressed index is faster at 1% and recall 0.90.

These replace the results of 2026-12-25, which favored LogPose: Cassandra had only its default file access, Milvus used a sparse algorithm five times slower than another it offers, nothing asked for many keys at once, and each figure came from one run.

These have not been measured, so the results make no claim about them:

- ScyllaDB and MongoDB, on any workload.
- Cassandra's vector search, and `tiny` on any system.
- Any system with its vendor's default durability.
- Servers with more than two CPUs. Milvus and Cassandra are designed for more.

## Adding a system

Implement the interfaces in `adapter.go` for the workloads it supports, and add an entry to `systems` in `server.go`.

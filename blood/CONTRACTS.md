# LogPose engine: module contracts

The interfaces are the `.blood` files under `lp/`. They type-check with Blood 0.0.22 (`blood check`), and the bodies are stubs or slow reference versions. This page gives what a signature can't: who owns what, the invariants, the tests that prove a module, and the build order. The reasons are in the design doc, "LogPose engine design".

## Rules for every module

1. Change bodies and `priv` items freely. A change to a `pub` item, in your own package or another, goes in a pull request of its own that updates this file first, because other lanes build against it. `lp.types` is the strictest case: every package depends on it.
2. Only `lp.disk_os` touches files, and only it and `lp.engine` may start threads. Everything else takes `Disk` or `Tasks` through `needs`.
3. Everything published to readers is immutable. The key map is the only structure that readers and the committer share and that changes in place.
4. A hot path does not allocate after warm-up. Prove it with `@budget(max_heap_allocs: 0)` on a test wrapper.
5. Every fast path has a slow twin, and a seeded test compares them. The twin is the specification.
6. Bytes read from disk are checked before use. A bad byte gives `Error.Corrupt`, never a trap.
7. A trap is a bug. Expected failures use `fails { lp.types.Error }`.

## Terms

| Term | Meaning |
| --- | --- |
| Unit | An immutable set of rows with its indexes, in memory or in a file |
| Version | The units, dead rows and routers that a reader pins |
| Router | The centroid tree of a vector field, shared by all units |
| Node | One cluster in the router |
| Dead rows | Rows of a unit that were later replaced or deleted |
| Key map | Primary key to the row's current place |
| Committer | The one task per collection that applies writes and installs merges |

## Modules

| Package | Does | Depends on |
| --- | --- | --- |
| `lp.types` | Ids, schema, values, filters, batches, errors, key encoding | none |
| `lp.rowset` | Row bitsets, copy-on-write dead rows | none |
| `lp.kern` | SIMD kernels and scalar twins | none |
| `lp.quant` | Vector codes, block scan, top-k | kern, types |
| `lp.router` | Centroid tree: assign, walk, split | kern, types |
| `lp.codec` | Column pages | types, rowset |
| `lp.oindex` | Ordered index for all non-vector fields | types, rowset |
| `lp.tindex` | Scored index for words and sparse vectors | types, rowset, quant (`TopK` only) |
| `lp.keymap` | Key to place | types |
| `lp.disk` | The disk service | types |
| `lp.disk_os`, `lp.disk_sim` | Real and simulated disks | disk, types |
| `lp.wal` | The shared log | disk, types |
| `lp.unit` | Build, read, merge, persist units | rowset, kern, quant, router, codec, oindex, tindex, keymap (`hash` only), disk |
| `lp.collection` | Versions, commits, merges, flush, manifest, recovery | unit, wal, keymap, router, rowset, disk |
| `lp.query` | Plan, run, explain | unit, collection (types and service only), router, quant, oindex, tindex |
| `lp.engine` | Catalog, memory budget, background work | collection, query, wal, disk |

## Invariants and proofs

### types

- Byte order of `encode_key` equals value order, for tuples of the same kinds. `decode_key` inverts it and accepts nothing else. `-0.0` equals `0.0`; NaN is refused at validation.
- Only the `Scalar` kinds can be a key or an index term. The byte layout is in the comment on `encode_key`. `prefix_end` turns a string prefix into a range.
- Proof: property test over random tuples, including empty strings, embedded zero bytes and integer limits.

### rowset

- Bits past `rows` are zero after every operation, so `count` never needs a mask.
- `Dead.with` changes only the pages it touches; an older `Dead` still reads the same.
- `Dead` is linear: each version takes its own handle with `share` and gives it back with `release`.
- `next` visits set rows in order; `or_bits` and `or_bytes` add rows a word at a time.
- Proof: compare with a `Set<u32>` under random operations.

### kern, quant

- Kernel and twin agree exactly for integers, and within 4 units in the last place per 256 dimensions for floats.
- Results are the same bits on every CPU target, so codes from two machines can be merged.
- Distances are on one scale everywhere, smaller is nearer: squared L2, `1 - cos`, `-dot`. This holds for `quant.exact`, `Hit.dist`, `TopK.bound` and the router's `Step.key`.
- A code depends only on (spec, centroid, vector). So a copied code equals a re-encoded one, byte for byte. `copy_row` moves one row's codes between nodes with the same centroid, wherever the row sits in its block.
- `Query.aim` takes the plain centroid, as `Router.centroid` returns it. The lookup table does not depend on the node, so aiming costs one distance and no allocation. `Query.set` and `TopK.clear` reuse memory between queries.
- `encode` and `Query` scale cosine vectors to unit length themselves.
- `scan_block` drops a row only when its lower bound passes `top.bound()`. On random unit vectors the bound fails for fewer than 1 row in 1,000.
- Proof: twins; and scanning every block then taking exact distances gives the exact top 10 in at least 99.9% of queries.

### router

- Ids are never reused, and a split keeps every other node unchanged.
- `walk` yields each leaf once, in ascending key order.
- For any vector, each older router's assigned node is a leaf of the newer router or an ancestor of leaves there.
- Proof: random split sequences against a plain array model.

### oindex, codec

- `build` takes its terms as one buffer with end offsets, sorted by the caller. A row may be under many terms.
- `select` equals a scan of the decoded values, for every operator and both layouts.
- `estimate` always brackets the true count.
- `walk` visits rows by (term, row), and `desc` is the exact reverse.
- Null rows have no term, and `codec.select` never sets one, whatever the operator. `Ne` and `Not` are complements over live rows and are applied by `Unit.select`, not here.

### tindex

- `search` returns the same scores and rows as scoring every row in `keep`. Pruning never changes a result.
- A row's score does not depend on which unit holds it: the query sums `totals` and `holders` over all units first.
- `words` is one function for writes and queries, and its output is part of the file format.
- Proof: compare with a scorer that visits every row, on random text and random sparse vectors.

### keymap

- Fingerprint matches are hints. `find` returns a place only after `is_it` accepted it.
- Only the committer writes. Readers take one stripe lock per lookup.
- Tables take at most 16 bytes per key above 100,000 keys, averaged over stripes, which grow and shrink one at a time. Each unit that holds live keys adds up to 24 bytes per stripe, 6 KB in all.
- A reader whose pinned version lacks a place must look again, because `find` can't tell that from a missing key.
- A row number is below `MAX_ROWS` (2^24), so `max_unit_rows` may not pass it. At most 65,536 units may hold live keys at once; past that `move_to` traps, so the collection refuses writes long before.
- `hash` is XXH64 with seed 0. Units store it, so it can't change. It is not seeded: someone who picks keys to collide can slow lookups of those keys.
- Proof: random inserts, moves and removes against a list of places, with and without colliding hashes; readers racing the committer through rebuilds.

### disk, wal

- Every byte goes through `Disk`, io_uring included, so the crash tests cover all of it.
- Atomic orderings are written as literals. A variable ordering hid a race from the race detector.
- `sync` is the only durability point. After a failed `sync` the file is never written again.
- `lp.disk_sim` is meaner than a file system. Unsynced sectors land in any subset, a name can land without its bytes, and a failed `sync` drops some of them while readers still see them. Tests steer it with `lp.disk_sim.Power`: `cut(n)` stops the machine during the nth change, and `crash(seed)` restarts it.
- Both disks refuse writes and syncs on a file whose `sync` failed, until the process restarts. After that the kernel has forgotten the error, so recovery must write again what it relies on, not only sync it.
- One commit is one *group*: its frames under one checksum, padded to 4 KiB blocks. `Wal.commit` is all or nothing. Replay returns exactly the acknowledged groups, plus possibly a whole last group whose acknowledgement was lost.
- A damaged group is a torn tail only if no later block starts a group. Otherwise it is corruption. The test is on groups, because the sectors of one group land in any order.
- `Wal.open` writes the last group again and syncs it, so a restarted process never acts on a group that a later power cut removes.
- Positions count bytes. `Wal.open(from)` fails `Corrupt` if the file holding `from` is missing, so trim only to the lowest position in any durable manifest, and open from that.
- Committers of different collections call `lp.wal.Log`, which puts everything that arrives during one sync into the next group.
- Proof: `lp.disk_sim` with a power cut during every change, for thousands of seeds, then the same with failed syncs, full disks and killed processes.

### unit

- Rows are in (node, key) order, or key order without a vector field. A node is one contiguous row range, starting at any row. Its code blocks count from that start, and only its last block is padded.
- A persisted unit has the same bytes as the in-memory one. A unit whose fields are not those of its schema is `Corrupt`.
- `build` keeps the order of input that is already in key order. It does not check values: whoever accepts a write checks that each row fits the schema, and that its JSON parses, before the row is logged.
- When `persist` or `merge` fails, the caller removes the file.
- Every byte read from a file is checked first, a 4 KiB page at a time, so part of a section can be read on its own.
- `merge` keeps exactly the live rows, with the same values. `to` maps each input row to its new place or to `DROPPED`.
- `merge` re-encodes a row only if its node was split or is `ROOT`.
- A merge fails `Invalid` if two live rows share a key.
- Filters: `Ne` is the complement of `Eq` and `Not` of its operand, so null rows match both. Any other comparison with a null, or with `Null` as its argument, is false. `I64` and `F64` compare by exact value. Other mismatched types fail `Invalid` on a declared field and are false inside JSON.
- A JSON path is object keys joined by `.`. An array files its elements under its own path. A missing path and a JSON `null` are both null. The empty path is the whole document.
- Proof: `merge` against a sorted-map model; `select` against `matches` on fetched rows.

### collection

- Commit order: log is durable, key map moves, version is published, writer is acknowledged.
- Merge order: build from a pinned version; on the committer, apply deaths that happened since the pin and publish with `moved`; repoint the key map in slices of 4,096 between commits; drop `moved`.
- Each key has at most one live row in a version.
- A manifest names only files that are synced along with their directory. A checkpoint covers a log position only when every row before it is in a named file.
- Files are deleted when no manifest names them and the last version holding them is released.
- Proof: `protocol_tests.blood` checks every interleaving of the first two. Add a crash test that compares recovery with a model after each simulated power cut.

### query

- Deleted and filtered rows never reach `TopK`, so a result cannot be short while matches exist.
- The scan visits a node's rows in all units, plus rows filed under its ancestors, each once per query. `ROOT` rows are always scanned.
- `estimate`s and actuals both appear in `Explain`.
- Proof: with `beta` large enough to visit everything, results equal an exact scan for random filters.

## Build order

Work in one lane does not touch another lane's files.

| Lane | Packages | Can start | Done when |
| --- | --- | --- | --- |
| A | `disk_os`, `disk_sim`, `wal` | now | crash tests pass; group commit reaches the raw sync rate of the disk |
| B | `types`, `rowset`, `codec`, `oindex` | now | twin tests pass; a range over 1M rows selects in under 1 ms |
| C | `kern`, `quant`, `router` | now | recall and speed targets below, on real embeddings |
| D | `keymap`, `collection` | now, with a stub unit | protocol and crash tests pass |
| E | `unit` | now for scalar rows; vector part when C has encode and scan | merge and select match their models |
| F | `query` | now, with an in-memory `Collection` layer | exact when `beta` is large; the recall table below |
| G | `engine`, HTTP server, CLI | when D and F run together | every operation in `Engine` works over HTTP while a model checks its answers across restarts |
| H | Benchmarks against Milvus and Cassandra | now | one command reruns every comparison |
| I | `tindex` | now | results equal the full scorer; ranked queries beat Milvus on the same text |

Lane B lands `encode_key` and `RowSet` first, because D, E and F use them. The kernels here already work, slowly.

## Targets for lane C and F

Reference run: 549,000 real 768-dimension embeddings (arXiv abstracts, InstructorXL), recall at 10, 120 queries, 1,100 clusters, exact distances.

| `beta` | No filter | 10% match | 1% match | 0.1% match | 10%, none near the query |
| --- | --- | --- | --- | --- | --- |
| 0.00 | 0.884 | 0.972 | 0.993 | 0.997 | 0.894 |
| 0.05 | 0.943 | 0.990 | 0.999 | 0.999 | 0.972 |
| 0.10 | 0.982 | 0.998 | 1.000 | 1.000 | 0.995 |
| fixed 32 clusters | 0.959 | 0.938 | 0.827 | 0.560 | 0.395 |

- `scan32`: at most 10 ns per 768-dimension code from memory on AVX2, 6 ns on AVX-512.
- One core at recall 0.95 on 1M x 768: 2,500 queries per second or more.

## Settled by measurement

Measured with Blood 0.0.22 on a 4-core AVX-512 Xeon.

| Choice | Decision | Why |
| --- | --- | --- |
| `disk_os` layer | io_uring only | 4 KiB random reads: 20,000 to 22,000 per second one at a time, 154,000 to 169,000 with 32 in flight |
| Log files | Preallocated, overwritten with `O_DIRECT`, then `fdatasync` | about 19,000 commits per second against 5,000 to 7,000 when appending |
| Committer | A pool task that never yields its slot | group commit reached 385,000 to 448,000 records per second, and 0.0.22 has no dedicated threads |
| CPU target | Release builds set `BLOOD_CPU` | an int8 dot product takes 6.5 ns with VNNI and 88 ns on the default target |
| Large in-memory tables | Huge pages | random loads over 4 GiB take 214 ns instead of 420 |

The test disk is mounted without write barriers. Sync rates there are upper limits, and real power loss is untested.

## Open until measured

| Choice | Default now | Changes if |
| --- | --- | --- |
| `ext_bits` | 4 | recall without raw vectors is below 0.98 at 4, or equal at 3 |
| Key map for tables of tiny rows | in memory for every collection | Cassandra stores more rows per node than fit at 16 bytes per key in the benchmark's memory |
| Request format | HTTP, JSON for control, raw little-endian floats for vectors | parsing takes more than 5% of a query |

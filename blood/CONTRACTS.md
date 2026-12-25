# LogPose engine: module contracts

The interfaces are the `.blood` files under `lp/`, and each `package.blood` lists what its package may use. This page gives what a signature can't: the invariants, and the tests that prove them.

## Rules for every module

1. Everything needs a caller. Delete a `pub` item, file section, option or test once nothing uses it, and add none for later. When you change a `pub` item, fix its callers and this page in the same pull request.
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
| Committer | Whoever holds a collection's turn: it applies writes or installs a merge |

## Invariants and proofs

### types

- Byte order of `encode_key` equals value order, for tuples of the same kinds. Different tuples have different bytes. `-0.0` equals `0.0`; NaN is refused at validation.
- Only the `Scalar` kinds can be a key or an index term. The byte layout is in the comment on `encode_key`. `prefix_end` turns a string prefix into a range.
- A vector field has at most `MAX_DIM` dimensions. Validation refuses a vector whose squared length is not finite, so distances never overflow.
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
- A code depends only on (spec, centroid, vector). So a copied code equals a re-encoded one, byte for byte. `copy_row` copies one row's codes to any place of another node with the same centroid.
- `Query.aim` takes the plain centroid, as `Router.centroid` returns it. The lookup table does not depend on the node, so aiming costs one distance and no allocation. `Query.set` and `TopK.clear` reuse memory between queries.
- `encode` and `Query` scale cosine vectors to unit length themselves.
- `scan_block` drops a row only when its lower bound passes `top.bound()`. On random unit vectors the bound fails for fewer than 1 row in 1,000.
- `scan_block` and the router call the service `lp.kern.Ahead`, which loads the next block into cache meanwhile. Only `main` can provide the real one, `provide { lp.kern.LlvmPrefetch, lp.kern.Prefetch }`. Tests provide `lp.kern.NoAhead`.
- Proof: twins; and scanning every block then taking exact distances gives the exact top 10 in at least 99.9% of queries.

### router

- Ids are never reused, and a split keeps every other node unchanged.
- `walk` yields each leaf once, in ascending key order. Keys are estimates from the same codes as rows, good when leaves are not much closer to each other than to their mean. `assign` is exact.
- An infinite `beta` puts every key at minus infinity, so a scan never stops early and is exact.
- `ROOT` is a leaf, and a step of `walk`, until its first split.
- To split many nodes, `cluster` each on its own, in parallel if wanted, and `grow` once. A sample without two distinct vectors leaves its node a leaf.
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
- The term of a sparse dimension is its number as 4 big-endian bytes, in units and in queries.
- Stored weights are finite and above zero, and query weights are not negative. `lp.codec` refuses other sparse vectors, on the way in and on the way out.
- `merge` copies postings, so the text is never split again. It writes the same bytes as `build` on the rows that are left.
- Proof: compare with a scorer that visits every row, on random words and random sparse vectors.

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
- Both disks refuse writes and syncs on a file whose `sync` failed, until the process restarts. Sync a file from one task at a time, because the kernel reports a failure only once. After that the kernel has forgotten the error, so recovery must write again what it relies on, not only sync it.
- One commit is one *group*: its frames under one checksum, padded to 4 KiB blocks. `Wal.commit` is all or nothing. Replay returns exactly the acknowledged groups, plus possibly a whole last group whose acknowledgement was lost.
- A damaged group is a torn tail only if no later block starts a group. Otherwise it is corruption. The test is on groups, because the sectors of one group land in any order.
- `Wal.open` writes the last group again and syncs it, so a restarted process never acts on a group that a later power cut removes.
- Positions count bytes. `Wal.open(from)` fails `Corrupt` if the file holding `from` is missing, so trim only to the lowest position in any durable manifest, and open from that.
- Committers of different collections call `lp.wal.Log`, which puts everything that arrives during one sync into the next group.
- `lp.disk_os.Os` needs `lp.disk_os.Sys`, its C calls, which `main` provides. Whole blocks are written past the page cache, so write in 4 KiB blocks. A file is closed only after its last reader is done.
- A `read_many` whose reads are all 64 KiB at most goes through the page cache, and any other bypasses it. So the kernel keeps often read rows in the memory that the engine's budget leaves free, and merges don't push them out. This replaced a cache of our own. Gets of 1 KB rows through the server at 64 clients, 4 vCPU shared with the load, before and after:

| Data | Before | After |
| --- | --- | --- |
| Fits in memory | 52,000/s | 79,000/s (77,000/s on a memory file system) |
| 3 times the memory, uniform keys | 50,000/s | 51,000/s |
| 3 times the memory, Zipf 0.99 | 53,000/s | 65,000/s |
| Fits, with writes and merges running, 16 clients | 22,000/s | 41,000/s |

- A reactor never waits for a read or a commit. It answers a get whose row is in memory or in the page cache (`Disk.read_cached`, `Engine.get_cached`) and gives everything else to a worker. Handing over cost more than the get itself: 82,000/s before and 162,000/s after, with 2 CPUs and 64 clients. Doing the misses on the reactor too would halve gets from the disk, because one read then holds up every connection. The last user of a file that a merge replaced removes it, and that is, rarely, a reactor.
- Proof: `lp.disk_os` answers random calls as `lp.disk_sim` does, and the log survives a power cut in `lp.disk_sim` during every change, for thousands of seeds, then the same with failed syncs, full disks and killed processes.

### unit

- Rows are in (node, key) order, or key order without a vector field. The node is that of the first vector field, where a node is one contiguous row range. Any other vector field files its rows in an order of its own, and `node_rows` then gives places in that order and not rows.
- `build` files every row under `ROOT`. A row without a vector stays there, and no scan returns it.
- All fields of a row are in one block. Blocks are at most about 8 KiB on average, so reading one row from a file is one small read. Two cases are larger: rows that are larger themselves, and rows whose shared values or many fields would grow the file by over a quarter if split.
- After a merge to a path, what was already written is no longer in memory: row blocks, vectors, codes and scored indexes. Open the file again to choose what to hold.
- A persisted unit has the same bytes as the in-memory one. A unit whose fields are not those of its schema is `Corrupt`.
- `build` keeps the order of input that is already in key order. It does not check values: whoever accepts a write checks that each row fits the schema, and that `check_json` takes its JSON, before the row is logged.
- When `persist` or `merge` fails, the caller removes the file.
- Every byte read from a file is checked first, a 4 KiB page at a time, so part of a section can be read on its own.
- `merge` keeps exactly the live rows, with the same values. `to` maps each input row to its new place or to `DROPPED`.
- `merge` re-encodes a row only if its node was split or is `ROOT`.
- A merge fails `Invalid` if two live rows share a key.
- Filters: `Ne` is the complement of `Eq` and `Not` of its operand, so null rows match both. Any other comparison with a null, or with `Null` as its argument, is false. `I64` and `F64` compare by exact value. Other mismatched types fail `Invalid` on a declared field and are false inside JSON.
- A JSON path is object keys joined by `.`. An array files its elements under its own path. A missing path and a JSON `null` are both null. The empty path is the whole document.
- Proof: `merge` against a sorted-map model; `select` against `matches` on fetched rows.

### collection

- Commit order: log is durable, new places enter the key map, the version is published, places of deleted keys leave the key map, the writer is acknowledged.
- The committer is whichever writer holds the turn. It takes everything that queued behind it as one group, and one frame. Merges take turns too, so nothing else changes the key map or the version.
- Merge order: build from a pinned version; in a turn, apply deaths that happened since the pin and publish with `moved`; repoint the key map in slices of 4,096, each in its own turn; drop `moved`. A merge of at most one slice does it all in one turn, and then the key map moves first and nothing is `moved`.
- A read takes places from the key map first and pins second. `Version.spot` follows `moved`. If the version lacks a place, or has it as dead, the read starts again. So a get agrees with every scan around it.
- Give a pin back with `unpin`: the last holder of a unit closes its file and deletes it.
- Each key has at most one live row in a version.
- A manifest names only files that are synced along with their directory. A checkpoint covers a log position only when every row before it is in a named file.
- A merge keeps its own pin of the inputs until a manifest without them is durable, so a file outlives every manifest that may still name it. `start` writes a manifest before it removes leftovers, because one that a killed process renamed may not survive a power cut.
- `flush` and `start` move the checkpoint to the end of the log, in a turn. So an idle collection does not hold the log back.
- Unit ids start with a generation that `start` makes durable, so no id is used twice.
- Only `split` replaces routers, one task at a time, and a manifest holds every router that its units were filed by. A merge that could fill a cluster first splits those expected to hold over 1.5 times `leaf_rows`, counting rows that still wait under a split node. A leaf that can't be split is tried again when it has doubled, and never fails the merge.
- `Unknown` from the log ends writes until the engine is opened again. `Busy` means that merges and flushes are behind.
- Proof: `protocol_tests` checks every interleaving of commits and a merge. `store_tests` compares the store with a model across power cuts and kills at every change, failed syncs, and concurrent writers, readers and merges.

### query

- Deleted and filtered rows never reach `TopK`, so a result cannot be short while matches exist.
- The scan visits a node's rows in all units, plus rows filed under its ancestors, each once per query. `ROOT` rows are always scanned.
- `estimate`s and actuals both appear in `Explain`.
- A filter that bounds the key walks key order and stops at the limit, unless few rows in the range meet the other conditions.
- Rows are fetched in steps of at most 16 MiB, or one row. A page's fields and exact distances come from all units in one `read_many`. A page fails `Invalid` once its values pass 64 MiB, also when equal values are stored once.
- Exact distances are taken for the best `max(limit, 10)` candidates, then for those that could still get in, going by the worst error among the first. A tight cluster in front can hide a larger error behind it: 7 of 525 results were lost in a test built for that.
- `run`, `count` and `calibrate` check the whole request, also on an empty collection. Callers don't repeat it.
- The engine stores what `calibrate` returns, for all vector fields in one list, and passes the list to `run`.
- Calibration can only widen the search that the reference run below needed for a recall. It asks with stored rows, which lie closer to other rows than real queries do: at 1M rows a request for 0.95 got 0.892 when it could also narrow it.
- A higher `Row.score` is always better. `next` holds the order value and the key, so a scroll survives merges and restarts.
- Proof: against brute force over random versions of real units. A recall of 1 equals it for every filter. Visiting every cluster can still miss a row, because codes choose the pool that exact distances are taken for.

### engine

- `Engine.Live` answers as `Engine.Model` does. After a restart it has every acknowledged change, and an unacknowledged one as a whole or not at all.
- The catalog on disk is right before files are deleted or the log is trimmed. A collection's id is never used again.
- The log holds everything from the lowest checkpoint on.
- A request names a collection once. If it is dropped meanwhile the rest of the request is `NotFound`, also when a new one has its name.
- `Upkeep.guard` runs in a task of its own, so that a long merge or calibration never delays the flush that lets refused writes in again.
- Proof: `lp.server` sends both the same requests over HTTP, with restarts, kills, power cuts and failed syncs between and during them.

### server

- [HTTP.md](HTTP.md) is the API. A body with an unknown member is refused, so that a misspelt option is not silently ignored.
- JSON is fast enough: a query with 768 numbers takes 13 µs to parse, and 1.4 µs with base64. The limit was 5% of a 400 µs query.
- `Time` is nanoseconds since 1970.

## Vector search targets

Reference run: 549,000 real 768-dimension embeddings (arXiv abstracts, InstructorXL), recall at 10, 120 queries, 1,100 clusters, exact distances.

| `beta` | No filter | 10% match | 1% match | 0.1% match | 10%, none near the query |
| --- | --- | --- | --- | --- | --- |
| 0.00 | 0.884 | 0.972 | 0.993 | 0.997 | 0.894 |
| 0.05 | 0.943 | 0.990 | 0.999 | 0.999 | 0.972 |
| 0.10 | 0.982 | 0.998 | 1.000 | 1.000 | 0.995 |
| fixed 32 clusters | 0.959 | 0.938 | 0.827 | 0.560 | 0.395 |

- `scan32`: at most 10 ns per 768-dimension code from memory on AVX2, 6 ns on AVX-512.
- One core at recall 0.95 on 1M x 768: 2,500 queries per second or more.

## Open until measured

| Choice | Default now | Changes if |
| --- | --- | --- |
| Key map for tables of tiny rows | in memory for every collection | Cassandra stores more rows per node than fit at 16 bytes per key in the benchmark's memory |

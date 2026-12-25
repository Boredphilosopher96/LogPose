# Results

Each JSON file holds a full run, with its settings and notes.
† marks a run where the client was close to its limit, so the server may be faster.

## Docs, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| cassandra 5.0.9 | 27.1k | 17 | not measured | 4.74 |
| logpose 2026-12-25T21:18Z | 97.2k | 3 | 1.11 | 1.43 |
| milvus 2.6.24 | 15.6k | 49 | 3.82 | 2.81 |

Each cell: peak throughput, p99 in ms at that load, p50 in ms with one client.

| Operation | cassandra | logpose | milvus |
| --- | --- | --- | --- |
| point read | 34.1k/s, 6.6, 0.23 | 23.2k/s, 16.5, 0.23 | 1233/s, 30.2, 1.53 |
| primary key range, 100 rows | 4424/s, 80.2, 0.89 | 2215/s, 90.9, 1.66 | 911/s, 109.3, 2.33 |
| index equality, ~100 rows | 597/s, 76.3, 3.53 | 804/s, 29.6, 4.44 | 925/s, 104.4, 2.20 |
| index range, ~100 rows | 599/s, 263.4, 3.93 | 803/s, 116.7, 4.94 | 903/s, 36.3, 2.20 |
| two predicates, ~100 rows | 228/s, 478.2, 10.76 | 810/s, 27.3, 4.81 | 825/s, 117.1, 2.43 |
| 95% read, 5% write | 26.5k/s, 11.6, 0.29 | 29.7k/s, 10.3, 0.20 | 749/s, 140.8, 2.13 |
| 50% read, 50% write | 12.9k/s, 13.4, 0.45 | 24.0k/s, 9.1, 0.21 | 583/s, 5033.7, 27.65 |
| durable point write | 10.9k/s, 11.0, 0.50 | 23.5k/s, 8.0, 0.21 | 565/s, 5083.7, 32.11 |

## Sparse, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 29.9k | 3 | 1.80 | 3.20 |
| milvus 2.6.24 | 48.0k | 57 | 5.50 | 1.47 |

| System | Recall | Peak throughput, p99 ms, p50 ms with one client |
| --- | --- | --- |
| logpose | 1.000 | 810/s, 66.3, 2.82 |
| milvus | 1.000 | 40/s, 286.0, 22.90 |

## Vectors, 100000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 26.8k | 2 | 0.40 | 0.76 |
| milvus 2.6.24 | 20.6k | 153 | 1.94 | 0.54 |

Each cell: peak throughput, p99 in ms at that load, p50 in ms with one client, at the cheapest setting that reaches the recall.

| Filter | Recall | logpose | milvus |
| --- | --- | --- | --- |
| unfiltered | 0.90 | 2656/s, 13.4, 1.68 | 1610/s, 26.3, 1.85 |
| unfiltered | 0.95 | 2656/s, 13.4, 1.68 | 1243/s, 33.4, 2.14 |
| unfiltered | 0.99 | 2526/s, 14.0, 1.70 | 746/s, 42.8, 3.53 |
| rank 0.1% | 0.90 | 3264/s, 9.1, 1.59 | 1767/s, 21.1, 1.64 |
| rank 0.1% | 0.95 | 3264/s, 9.1, 1.59 | 1767/s, 21.1, 1.64 |
| rank 0.1% | 0.99 | 3264/s, 9.1, 1.59 | 1767/s, 21.1, 1.64 |
| rank 1% | 0.90 | 2062/s, 15.7, 1.99 | 1429/s, 28.2, 2.03 |
| rank 1% | 0.95 | 2062/s, 15.7, 1.99 | 1429/s, 28.2, 2.03 |
| rank 1% | 0.99 | 2062/s, 15.7, 1.99 | 1429/s, 28.2, 2.03 |
| rank 10% | 0.90 | 1778/s, 19.7, 2.15 | 1148/s, 28.4, 2.55 |
| rank 10% | 0.95 | 1778/s, 19.7, 2.15 | 978/s, 35.4, 2.88 |
| rank 10% | 0.99 | 1778/s, 19.7, 2.15 | 451/s, 58.3, 5.36 |
| rank 50% | 0.90 | 2303/s, 15.6, 1.88 | 1380/s, 30.2, 2.22 |
| rank 50% | 0.95 | 2303/s, 15.6, 1.88 | 1072/s, 35.5, 2.79 |
| rank 50% | 0.99 | 2303/s, 15.6, 1.88 | stops at 0.981 |
| rank 99% | 0.90 | 2581/s, 13.6, 1.79 | 1605/s, 24.4, 1.91 |
| rank 99% | 0.95 | 2581/s, 13.6, 1.79 | 1283/s, 33.6, 2.30 |
| rank 99% | 0.99 | 2307/s, 16.6, 1.89 | 744/s, 39.2, 3.83 |
| near 1% | 0.90 | 3007/s, 10.5, 1.74 | 1476/s, 28.6, 1.98 |
| near 1% | 0.95 | 3007/s, 10.5, 1.74 | 1476/s, 28.6, 1.98 |
| near 1% | 0.99 | 3007/s, 10.5, 1.74 | 1476/s, 28.6, 1.98 |
| near 10% | 0.90 | 2224/s, 15.6, 1.93 | 1487/s, 27.8, 1.99 |
| near 10% | 0.95 | 2224/s, 15.6, 1.93 | 1314/s, 29.3, 2.17 |
| near 10% | 0.99 | 2224/s, 15.6, 1.93 | 847/s, 38.7, 3.19 |

Unfiltered search by 4 clients while rows are rewritten, reading every acknowledged write.

| System | Rows/s rewritten | Search | p99, ms | Recall | Write to searchable, ms (p50 / max) |
| --- | --- | --- | --- | --- | --- |
| logpose | 497 | 1602/s | 5.1 | 0.987 | 5.2 / 5.6 |
| milvus | 361 | 469/s | 21.9 | 0.963 | 13.5 / 30.4 |

## Words, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 46.7k | 4 | 1.15 | 2.66 |
| milvus 2.6.24 | 17.3k | 40 | 3.67 | 1.59 |

| System | Recall | Peak throughput, p99 ms, p50 ms with one client |
| --- | --- | --- |
| logpose | 1.000 | 2093/s, 24.5, 1.44 |
| milvus | 1.000 | 531/s, 56.1, 3.36 |

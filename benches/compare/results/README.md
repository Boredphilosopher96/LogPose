# Results

Each JSON file holds a full run, with its settings and notes. † marks a figure the client may have limited. Anything without a row here was not measured.

## Docs, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| cassandra 5.0.9 | 27.1k | 17 | not measured | 4.74 |
| logpose 2026-12-25T22:14Z | 98.8k | 3 | 1.09 | 1.40 |
| milvus 2.6.24 | 15.6k | 49 | 3.82 | 2.81 |

Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client.

| Operation | cassandra | logpose | milvus |
| --- | --- | --- | --- |
| point read | 34.1k/s @64 (2.0+1.1), 6.6, 0.23 | 98.7k/s @64 (1.6+1.3), 4.9, 0.06 | 1233/s @16 (1.8+0.3), 30.2, 1.53 |
| primary key range, 100 rows | 4424/s @64 (2.0+1.3), 80.2, 0.89 | 7944/s @64 (2.0+1.4), 17.5, 1.00 | 911/s @64 (1.7+0.5), 109.3, 2.33 |
| index equality, ~100 rows | 597/s @16 (2.0+0.3), 76.3, 3.53 | 3067/s @64 (2.0+0.7), 76.2, 1.26 | 925/s @64 (1.8+0.5), 104.4, 2.20 |
| index range, ~100 rows | 599/s @64 (2.0+0.3), 263.4, 3.93 | 2959/s @64 (2.0+0.6), 87.7, 1.29 | 903/s @16 (1.8+0.5), 36.3, 2.20 |
| two predicates, ~100 rows | 228/s @64 (2.0+0.1), 478.2, 10.76 | 2822/s @64 (2.0+0.6), 87.4, 1.35 | 825/s @64 (1.8+0.4), 117.1, 2.43 |
| 95% read, 5% write | 26.5k/s @64 (2.0+0.9), 11.6, 0.29 | 59.0k/s @16 (1.7+1.1), 1.7, 0.06 | 749/s @64 (1.7+0.2), 140.8, 2.13 |
| 50% read, 50% write | 12.9k/s @64 (1.9+0.6), 13.4, 0.45 | 38.8k/s @64 (1.8+0.9), 6.9, 0.15 | 583/s @64 (1.3+0.1), 5033.7, 27.65 |
| durable point write | 10.9k/s @64 (1.8+0.6), 11.0, 0.50 | 20.5k/s @64 (1.6+0.6), 8.9, 0.17 | 565/s @64 (1.1+0.1), 5083.7, 32.11 |

## Sparse, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 29.9k | 3 | 1.80 | 3.20 |
| milvus 2.6.24 | 48.0k | 57 | 5.50 | 1.47 |

| System | Recall | Peak throughput @clients (server+client cores), p99 ms, p50 ms with one client |
| --- | --- | --- |
| logpose | 1.000 | 810/s @16 (2.0+0.1), 66.3, 2.82 |
| milvus | 1.000 | 40/s @4 (2.0+0.0), 286.0, 22.90 |

## Vectors, 100000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 26.8k | 2 | 0.40 | 0.76 |
| milvus 2.6.24 | 20.6k | 153 | 1.94 | 0.54 |

Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client, at the cheapest setting that reaches the recall.

| Filter | Recall | logpose | milvus |
| --- | --- | --- | --- |
| unfiltered | 0.90 | 2656/s @16 (1.9+0.4), 13.4, 1.68 | 1610/s @16 (1.7+0.3), 26.3, 1.85 |
| unfiltered | 0.95 | 2656/s @16 (1.9+0.4), 13.4, 1.68 | 1243/s @16 (1.7+0.2), 33.4, 2.14 |
| unfiltered | 0.99 | 2526/s @16 (2.0+0.4), 14.0, 1.70 | 746/s @16 (1.9+0.2), 42.8, 3.53 |
| rank 0.1% | 0.90 | 3264/s @16 (2.0+0.5), 9.1, 1.59 | 1767/s @16 (1.7+0.3), 21.1, 1.64 |
| rank 0.1% | 0.95 | 3264/s @16 (2.0+0.5), 9.1, 1.59 | 1767/s @16 (1.7+0.3), 21.1, 1.64 |
| rank 0.1% | 0.99 | 3264/s @16 (2.0+0.5), 9.1, 1.59 | 1767/s @16 (1.7+0.3), 21.1, 1.64 |
| rank 1% | 0.90 | 2062/s @16 (2.0+0.3), 15.7, 1.99 | 1429/s @16 (1.7+0.3), 28.2, 2.03 |
| rank 1% | 0.95 | 2062/s @16 (2.0+0.3), 15.7, 1.99 | 1429/s @16 (1.7+0.3), 28.2, 2.03 |
| rank 1% | 0.99 | 2062/s @16 (2.0+0.3), 15.7, 1.99 | 1429/s @16 (1.7+0.3), 28.2, 2.03 |
| rank 10% | 0.90 | 1778/s @16 (2.0+0.3), 19.7, 2.15 | 1148/s @16 (1.8+0.2), 28.4, 2.55 |
| rank 10% | 0.95 | 1778/s @16 (2.0+0.3), 19.7, 2.15 | 978/s @16 (1.9+0.2), 35.4, 2.88 |
| rank 10% | 0.99 | 1778/s @16 (2.0+0.3), 19.7, 2.15 | 451/s @16 (2.0+0.1), 58.3, 5.36 |
| rank 50% | 0.90 | 2303/s @16 (2.0+0.4), 15.6, 1.88 | 1380/s @16 (1.8+0.3), 30.2, 2.22 |
| rank 50% | 0.95 | 2303/s @16 (2.0+0.4), 15.6, 1.88 | 1072/s @16 (1.9+0.2), 35.5, 2.79 |
| rank 50% | 0.99 | 2303/s @16 (2.0+0.4), 15.6, 1.88 | 0.981 at the highest setting tried |
| rank 99% | 0.90 | 2581/s @16 (2.0+0.4), 13.6, 1.79 | 1605/s @16 (1.8+0.3), 24.4, 1.91 |
| rank 99% | 0.95 | 2581/s @16 (2.0+0.4), 13.6, 1.79 | 1283/s @16 (1.9+0.3), 33.6, 2.30 |
| rank 99% | 0.99 | 2307/s @16 (1.9+0.4), 16.6, 1.89 | 744/s @16 (2.0+0.2), 39.2, 3.83 |
| near 1% | 0.90 | 3007/s @16 (2.0+0.5), 10.5, 1.74 | 1476/s @16 (1.8+0.3), 28.6, 1.98 |
| near 1% | 0.95 | 3007/s @16 (2.0+0.5), 10.5, 1.74 | 1476/s @16 (1.8+0.3), 28.6, 1.98 |
| near 1% | 0.99 | 3007/s @16 (2.0+0.5), 10.5, 1.74 | 1476/s @16 (1.8+0.3), 28.6, 1.98 |
| near 10% | 0.90 | 2224/s @16 (2.0+0.3), 15.6, 1.93 | 1487/s @16 (1.8+0.3), 27.8, 1.99 |
| near 10% | 0.95 | 2224/s @16 (2.0+0.3), 15.6, 1.93 | 1314/s @16 (1.8+0.3), 29.3, 2.17 |
| near 10% | 0.99 | 2224/s @16 (2.0+0.3), 15.6, 1.93 | 847/s @16 (1.9+0.2), 38.7, 3.19 |

Unfiltered search by 4 clients while rows are rewritten, reading every acknowledged write.

| System | Rows/s rewritten | Search | p99, ms | Recall | Write to searchable, ms (p50 / max) |
| --- | --- | --- | --- | --- | --- |
| logpose | 497 | 1602/s | 5.1 | 0.987 | 5.2 / 5.6 |
| milvus | 361 | 469/s | 21.9 | 0.963 | 13.5 / 30.4 |

## Vectors, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T22:14Z | 18.0k | 115 | 3.67 | 2.71 |

Each cell: peak throughput @clients (server+client cores used, of 2+2), p99 in ms at that load, p50 in ms with one client, at the cheapest setting that reaches the recall.

| Filter | Recall | logpose |
| --- | --- | --- |
| unfiltered | 0.90 | 1343/s @16 (2.0+0.1), 80.7, 1.51 |
| unfiltered | 0.95 | 905/s @16 (2.0+0.1), 108.1, 1.93 |
| unfiltered | 0.99 | 318/s @16 (2.0+0.1), 179.8, 6.70 |
| rank 0.1% | 0.90 | 557/s @16 (2.0+0.1), 87.5, 4.58 |
| rank 0.1% | 0.95 | 557/s @16 (2.0+0.1), 87.5, 4.58 |
| rank 0.1% | 0.99 | 557/s @16 (2.0+0.1), 87.5, 4.58 |
| rank 1% | 0.90 | 373/s @16 (2.0+0.1), 116.3, 7.08 |
| rank 1% | 0.95 | 373/s @16 (2.0+0.1), 116.3, 7.08 |
| rank 1% | 0.99 | 373/s @16 (2.0+0.1), 116.3, 7.08 |
| rank 10% | 0.90 | 621/s @16 (2.0+0.1), 107.3, 3.85 |
| rank 10% | 0.95 | 621/s @16 (2.0+0.1), 107.3, 3.85 |
| rank 10% | 0.99 | 374/s @16 (2.0+0.1), 140.0, 5.98 |
| rank 50% | 0.90 | 1161/s @16 (2.0+0.1), 78.5, 1.86 |
| rank 50% | 0.95 | 790/s @16 (2.0+0.1), 107.5, 2.45 |
| rank 50% | 0.99 | 241/s @16 (2.0+0.0), 187.7, 10.17 |
| rank 99% | 0.90 | 1170/s @16 (2.0+0.1), 78.4, 1.71 |
| rank 99% | 0.95 | 822/s @16 (2.0+0.1), 106.7, 2.27 |
| rank 99% | 0.99 | 335/s @16 (2.0+0.1), 170.8, 6.72 |
| near 1% | 0.90 | 644/s @16 (2.0+0.1), 89.3, 3.93 |
| near 1% | 0.95 | 644/s @16 (2.0+0.1), 89.3, 3.93 |
| near 1% | 0.99 | 644/s @16 (2.0+0.1), 89.3, 3.93 |
| near 10% | 0.90 | 868/s @16 (2.0+0.1), 83.0, 2.38 |
| near 10% | 0.95 | 868/s @16 (2.0+0.1), 83.0, 2.38 |
| near 10% | 0.99 | 455/s @16 (2.0+0.1), 118.6, 4.81 |

Unfiltered search by 4 clients while rows are rewritten, reading every acknowledged write.

| System | Rows/s rewritten | Search | p99, ms | Recall | Write to searchable, ms (p50 / max) |
| --- | --- | --- | --- | --- | --- |
| logpose | 500 | 728/s | 25.1 | 0.958 | 51.2 / 57.0 |

## Words, 1000000 rows, 10240 MiB server memory on Intel(R) Xeon(R) Processor @ 2.10GHz

| System | Rows/s loaded | Then settling, s | Disk, GB | Memory, GB |
| --- | --- | --- | --- | --- |
| logpose 2026-12-25T21:18Z | 46.7k | 4 | 1.15 | 2.66 |
| milvus 2.6.24 | 17.3k | 40 | 3.67 | 1.59 |

| System | Recall | Peak throughput @clients (server+client cores), p99 ms, p50 ms with one client |
| --- | --- | --- |
| logpose | 1.000 | 2093/s @16 (1.9+0.2), 24.5, 1.44 |
| milvus | 1.000 | 531/s @16 (2.0+0.1), 56.1, 3.36 |

# Wire format comparison

One 4096-row batch per shape, all formats measured back to back in one
process (`WIRE_TABLE=1 WIRE_ITERS=40 go test -run TestWireFormatTable -v`).
Times are process CPU ns per row (getrusage), taken on a shared machine
with load average 54-170, so compare rows of one run, not runs.

- JSON rows: the shard result grammar of today (null flag, length, JSON spelling per cell) and the gateway's per-cell parse.
- colwire: internal/colwire. Encode takes the query cells a shard cursor yields. "cells" builds a result cell per value; "views" reads every value through the typed views.
- Arrow IPC (arrow/go v15) and ClickHouse Native (ch-go v0.74, block codec) get already-typed Go values. Their natural types are int64, decimal(18,2), timestamp seconds, bool, dictionary/LowCardinality strings for few distinct values, and strings. Decode reads every value through their accessors.
- jsondoc was measured in a later run than the other shapes, at load average about 170. Arrow and ClickHouse carry the documents as strings. colwire+shred (Options.Shred) splits them into nested columns; its views read those columns as typed vectors, and its cells render each document back to text.
- B/row covers one batch. It includes Arrow's schema message, and no format's column names.

| shape | format | B/row | enc cpu-ns/row | dec cpu-ns/row | enc allocs | dec allocs |
|---|---|---|---|---|---|---|
| ints3      | json rows (today)    |   29.80 |     15.1 |     37.7 |      0 |      0 |
| ints3      | colwire (cells)      |    3.38 |     34.6 |      8.6 |      0 |      0 |
| ints3      | colwire (views)      |    3.38 |     38.6 |      6.4 |      0 |      0 |
| ints3      | colwire+lz4 (cells)  |    3.38 |     24.4 |     11.8 |      0 |      0 |
| ints3      | colwire+lz4 (views)  |    3.38 |     34.7 |      6.8 |      0 |      0 |
| ints3      | arrow ipc            |   24.12 |     20.6 |     36.9 |    106 |     72 |
| ints3      | arrow ipc+lz4        |   11.80 |     64.8 |     20.8 |    125 |     85 |
| ints3      | arrow ipc+zstd       |    5.37 |    356.6 |    123.0 |    167 |     98 |
| ints3      | clickhouse+lz4       |   11.64 |     46.0 |     13.5 |      0 |     11 |
| ints3      | clickhouse+zstd      |    5.79 |    145.3 |     35.4 |      0 |     24 |
| orders6    | json rows (today)    |   94.00 |     30.3 |    135.1 |      0 |      0 |
| orders6    | colwire (cells)      |   23.04 |    112.5 |     45.4 |      0 |      0 |
| orders6    | colwire (views)      |   23.04 |    111.5 |     24.8 |      0 |      0 |
| orders6    | colwire+lz4 (cells)  |   12.76 |    133.1 |     67.5 |      0 |      0 |
| orders6    | colwire+lz4 (views)  |   12.76 |    135.5 |     36.1 |      0 |      0 |
| orders6    | arrow ipc            |   62.16 |    100.7 |     19.2 |   4326 |    144 |
| orders6    | arrow ipc+lz4        |   26.29 |    261.1 |     94.3 |   4376 |    182 |
| orders6    | arrow ipc+zstd       |   12.97 |    692.5 |    198.4 |   4427 |    212 |
| orders6    | clickhouse+lz4       |   24.25 |    177.4 |    165.1 |      0 |   7232 |
| orders6    | clickhouse+zstd      |   15.01 |    300.8 |    204.3 |      0 |   7256 |
| wide12     | json rows (today)    |  191.48 |     56.7 |    228.2 |      0 |      0 |
| wide12     | colwire (cells)      |   66.14 |    244.2 |    118.2 |      0 |      0 |
| wide12     | colwire (views)      |   66.14 |    254.2 |     65.7 |      0 |      0 |
| wide12     | colwire+lz4 (cells)  |   28.52 |    340.3 |    100.3 |      0 |      0 |
| wide12     | colwire+lz4 (views)  |   28.52 |    380.3 |     66.5 |      0 |      0 |
| wide12     | arrow ipc            |  138.74 |    283.6 |     65.5 |   8606 |    251 |
| wide12     | arrow ipc+lz4        |   52.99 |    503.8 |     84.0 |   8701 |    324 |
| wide12     | arrow ipc+zstd       |   29.91 |   1792.5 |    909.4 |   8761 |    353 |
| wide12     | clickhouse+lz4       |   46.30 |    304.5 |    155.4 |      0 |   8206 |
| wide12     | clickhouse+zstd      |   28.23 |    606.6 |    345.3 |      0 |   8232 |
| timestamps | json rows (today)    |   27.00 |      5.6 |     16.7 |      0 |      0 |
| timestamps | colwire (cells)      |    1.51 |     37.5 |     18.5 |      0 |      0 |
| timestamps | colwire (views)      |    1.51 |     37.8 |     14.1 |      0 |      0 |
| timestamps | colwire+lz4 (cells)  |    1.51 |     37.0 |     17.7 |      0 |      0 |
| timestamps | colwire+lz4 (views)  |    1.51 |     36.3 |     14.1 |      0 |      0 |
| timestamps | arrow ipc            |    8.07 |     28.1 |      4.7 |     59 |     49 |
| timestamps | arrow ipc+lz4        |    4.09 |     23.4 |      5.8 |     68 |     56 |
| timestamps | arrow ipc+zstd       |    1.13 |    227.6 |     27.4 |     94 |     69 |
| timestamps | clickhouse+lz4       |    4.02 |      4.2 |      2.3 |      0 |     11 |
| timestamps | clickhouse+zstd      |    4.01 |      4.8 |     28.3 |      0 |     19 |
| lowcard    | json rows (today)    |   23.35 |     11.4 |     25.6 |      0 |      0 |
| lowcard    | colwire (cells)      |    0.90 |     61.2 |      5.6 |      0 |      0 |
| lowcard    | colwire (views)      |    0.90 |     62.3 |      6.7 |      0 |      0 |
| lowcard    | colwire+lz4 (cells)  |    0.90 |     60.8 |      5.8 |      0 |      0 |
| lowcard    | colwire+lz4 (views)  |    0.90 |     58.7 |      6.5 |      0 |      0 |
| lowcard    | arrow ipc            |    4.23 |     81.5 |     18.8 |   8360 |    114 |
| lowcard    | arrow ipc+lz4        |    2.33 |     94.5 |     14.6 |   8399 |    144 |
| lowcard    | arrow ipc+zstd       |    1.42 |    570.4 |     56.9 |   8463 |    180 |
| lowcard    | clickhouse+lz4       |    1.99 |     34.5 |     33.4 |      0 |   8205 |
| lowcard    | clickhouse+zstd      |    0.90 |     47.9 |     97.2 |      0 |   8228 |
| jsondoc    | json rows (today)    |  127.20 |     38.1 |    199.9 |      0 |      0 |
| jsondoc    | colwire (cells)      |  105.48 |    123.6 |     38.1 |      0 |      0 |
| jsondoc    | colwire (views)      |  105.48 |    114.8 |     37.0 |      0 |      0 |
| jsondoc    | colwire+lz4 (cells)  |   32.07 |    431.5 |     68.7 |      0 |      0 |
| jsondoc    | colwire+lz4 (views)  |   32.07 |    425.3 |     56.8 |      0 |      0 |
| jsondoc    | colwire+shred (cells) |    8.59 |    732.4 |    251.3 |      0 |      0 |
| jsondoc    | colwire+shred (views) |    8.59 |    712.2 |     56.9 |      0 |      0 |
| jsondoc    | colwire+shred+lz4 (cells) |    8.59 |    718.3 |    241.3 |      0 |      0 |
| jsondoc    | colwire+shred+lz4 (views) |    8.59 |    664.0 |     52.1 |      0 |      0 |
| jsondoc    | arrow ipc            |  118.66 |    229.2 |    124.4 |   4263 |    103 |
| jsondoc    | arrow ipc+lz4        |   41.91 |    569.8 |    139.5 |   4297 |    129 |
| jsondoc    | arrow ipc+zstd       |   26.09 |   2969.0 |    901.3 |   4353 |    162 |
| jsondoc    | clickhouse+lz4       |   37.85 |    432.2 |    253.9 |      0 |   4110 |
| jsondoc    | clickhouse+zstd      |   23.74 |   1102.9 |    413.1 |      0 |   4134 |

# Stored rows to shard reply

The shard's whole cost of a reply, from stored leaves to finished reply bytes
(`BenchmarkScanToWire`, `BenchmarkInsertedScanToWire` and `BenchmarkQueryToWire`
in shardservice, 16,384-row tables, warm page cache). "json" builds query cells
and appends the JSON row grammar. "colwire" is `Statement.StreamColumns` into a
`colwire.StreamWriter`. Times are process CPU ns per row, the median of five
passes with json and colwire next to each other in each pass; the ratio is the
median of the per-pass ratios, with their range. Load average was 88-126 on 16
cores at the end of the runs, so the ratios are more reliable than the times.

**Column scan, not on a cluster path yet:** every "colwire" figure of the next
two sections. Shard replies still encode query cells, as in "Plans that produce
cells".

Nothing here caches encoded leaves, and every path runs without allocations
once warm.

## Unfiltered scans and primary ranges

"read" is a separate measurement that reads the stored columns and encodes
nothing, so noise can put it above colwire's own time. The rest of colwire's
time is encoding. sparse12 has twelve columns that are each absent in half the
rows, so most rows of a leaf have their own document shape.

Up to 4,096 rows are primary-key ranges on one worker. 16,384 rows is
`SELECT ... FROM t` with no filter, with the worker count the SQL driver
picks for that size (up to eight). On that parallel path json costs 1.3 to 3
times more CPU per row than at 4,096 rows for six of the seven shapes, and half
as much for jsondoc; colwire hardly changes. The cause was not investigated, so
read the 4,096-row ratios as the format's gain.

| shape | rows | json | colwire | read | json / colwire | B/row json | B/row colwire |
|---|---|---|---|---|---|---|---|
| ints3 | 1 | 5,131 | 5,005 | 4,141 | 1.00 (0.72-1.34) | 76.0 | 23.00 |
| ints3 | 32 | 512 | 216 | 187 | 2.51 (2.38-2.59) | 31.2 | 4.12 |
| ints3 | 256 | 370 | 41.2 | 33.9 | 8.28 (7.76-10.02) | 30.0 | 3.47 |
| ints3 | 4,096 | 342 | 22.8 | 9.1 | 15.75 (13.25-16.64) | 29.8 | 3.38 |
| ints3 | 16,384 | 1,015 | 20.9 | 8.0 | 48.59 (46.84-54.48) | 29.8 | 3.38 |
| orders6 | 1 | 8,319 | 5,419 | 4,909 | 1.63 (1.39-1.72) | 187.0 | 106.00 |
| orders6 | 32 | 1,802 | 464 | 294 | 3.47 (3.25-3.88) | 94.8 | 25.06 |
| orders6 | 256 | 1,415 | 241 | 151 | 5.36 (5.02-5.88) | 94.0 | 23.12 |
| orders6 | 4,096 | 1,375 | 209 | 120 | 5.61 (5.29-6.59) | 93.7 | 22.76 |
| orders6 | 16,384 | 1,741 | 268 | 137 | 6.76 (6.45-7.03) | 93.6 | 22.72 |
| wide12 | 1 | 11,149 | 6,472 | 5,791 | 1.71 (1.56-1.96) | 323.0 | 167.00 |
| wide12 | 32 | 2,966 | 1,039 | 591 | 2.85 (2.52-2.96) | 197.7 | 72.09 |
| wide12 | 256 | 2,834 | 664 | 297 | 4.26 (3.57-4.68) | 192.6 | 67.17 |
| wide12 | 4,096 | 2,198 | 519 | 260 | 4.53 (4.24-4.96) | 191.6 | 66.19 |
| wide12 | 16,384 | 4,020 | 561 | 281 | 7.32 (6.34-7.87) | 191.4 | 66.23 |
| timestamps | 1 | 4,953 | 3,519 | 3,476 | 1.43 (1.35-1.71) | 53.0 | 37.00 |
| timestamps | 32 | 432 | 206 | 144 | 2.13 (2.09-2.31) | 27.8 | 2.16 |
| timestamps | 256 | 298 | 87.8 | 36.5 | 3.33 (3.12-4.44) | 27.1 | 1.68 |
| timestamps | 4,096 | 266 | 68.7 | 25.0 | 3.84 (3.49-4.30) | 27.0 | 1.51 |
| timestamps | 16,384 | 503 | 66.6 | 23.4 | 7.08 (6.47-8.02) | 27.0 | 1.51 |
| lowcard | 1 | 4,533 | 2,943 | 2,736 | 1.38 (1.23-1.74) | 60.0 | 34.00 |
| lowcard | 32 | 340 | 115 | 88.1 | 2.73 (2.66-2.95) | 24.7 | 4.34 |
| lowcard | 256 | 212 | 24.1 | 15.3 | 8.86 (8.30-11.84) | 23.4 | 1.31 |
| lowcard | 4,096 | 201 | 11.4 | 5.0 | 17.06 (14.13-17.54) | 23.4 | 0.90 |
| lowcard | 16,384 | 523 | 12.5 | 4.5 | 47.61 (41.82-59.47) | 23.4 | 0.90 |
| jsondoc | 1 | 8,642 | 5,620 | 5,426 | 1.54 (1.33-1.78) | 173.0 | 133.00 |
| jsondoc | 32 | 3,953 | 478 | 399 | 7.29 (7.02-8.26) | 128.9 | 107.40 |
| jsondoc | 256 | 2,630 | 246 | 195 | 10.69 (10.38-11.37) | 127.8 | 105.90 |
| jsondoc | 4,096 | 2,462 | 211 | 162 | 11.78 (11.67-12.53) | 127.5 | 105.50 |
| jsondoc | 16,384 | 1,282 | 218 | 178 | 5.58 (5.33-6.39) | 127.8 | 105.50 |
| sparse12 | 1 | 8,752 | 4,975 | 4,519 | 1.59 (1.09-1.85) | 191.0 | 39.00 |
| sparse12 | 32 | 2,758 | 835 | 860 | 3.30 (3.02-3.39) | 61.1 | 11.31 |
| sparse12 | 256 | 2,793 | 918 | 826 | 3.10 (2.88-3.43) | 55.6 | 9.51 |
| sparse12 | 4,096 | 2,324 | 1,913 | 2,067 | 1.36 (1.21-1.58) | 53.6 | 9.04 |
| sparse12 | 16,384 | 4,064 | 1,614 | 2,087 | 2.33 (1.33-2.77) | 53.4 | 9.02 |

One-row reads are dominated by finding the leaf; the spread between passes is
as large as the difference on ints3.

## Tables built by inserts

The same reads over a table filled by batches of 64 inserted rows instead of a
bulk load. Reply sizes are identical.

| shape | rows | json | colwire | json / colwire |
|---|---|---|---|---|
| ints3 | 1 | 5,455 | 5,194 | 0.98 (0.85-1.05) |
| ints3 | 32 | 489 | 195 | 2.51 (2.41-2.52) |
| ints3 | 256 | 341 | 40.6 | 8.42 (8.08-8.83) |
| ints3 | 4,096 | 317 | 19.2 | 16.76 (15.34-17.35) |
| ints3 | 16,384 | 970 | 17.2 | 53.79 (52.39-56.32) |
| orders6 | 1 | 7,497 | 5,642 | 1.42 (1.10-2.38) |
| orders6 | 32 | 1,624 | 482 | 3.37 (3.22-3.45) |
| orders6 | 256 | 1,568 | 299 | 5.20 (4.64-5.38) |
| orders6 | 4,096 | 1,521 | 294 | 5.44 (5.09-5.54) |
| orders6 | 16,384 | 2,045 | 271 | 7.27 (5.97-7.60) |
| wide12 | 1 | 11,247 | 5,067 | 1.65 (1.06-2.46) |
| wide12 | 32 | 1,886 | 568 | 3.13 (3.02-3.64) |
| wide12 | 256 | 1,563 | 411 | 4.19 (3.60-4.45) |
| wide12 | 4,096 | 2,263 | 521 | 4.31 (3.55-4.39) |
| wide12 | 16,384 | 4,309 | 558 | 7.79 (7.59-8.10) |
| timestamps | 1 | 4,546 | 2,750 | 1.35 (1.03-2.01) |
| timestamps | 32 | 330 | 153 | 2.09 (1.92-2.17) |
| timestamps | 256 | 207 | 60.2 | 3.37 (3.23-3.58) |
| timestamps | 4,096 | 186 | 48.0 | 3.87 (3.30-3.95) |
| timestamps | 16,384 | 387 | 54.0 | 7.16 (6.66-8.07) |
| lowcard | 1 | 5,040 | 3,689 | 1.35 (1.08-1.56) |
| lowcard | 32 | 450 | 167 | 2.72 (2.68-2.73) |
| lowcard | 256 | 318 | 34.6 | 8.98 (8.66-9.56) |
| lowcard | 4,096 | 290 | 17.0 | 17.36 (15.01-18.81) |
| lowcard | 16,384 | 754 | 15.7 | 47.77 (40.56-52.12) |
| jsondoc | 1 | 8,546 | 5,195 | 1.64 (1.32-1.70) |
| jsondoc | 32 | 2,934 | 319 | 8.13 (7.31-9.23) |
| jsondoc | 256 | 2,100 | 200 | 10.80 (9.83-11.21) |
| jsondoc | 4,096 | 2,340 | 203 | 11.53 (10.69-12.54) |
| jsondoc | 16,384 | 1,289 | 241 | 5.34 (4.77-5.41) |
| sparse12 | 1 | 8,874 | 4,534 | 1.64 (1.46-2.34) |
| sparse12 | 32 | 2,552 | 761 | 2.98 (2.82-3.35) |
| sparse12 | 256 | 2,130 | 723 | 2.98 (2.63-3.37) |
| sparse12 | 4,096 | 2,767 | 1,932 | 1.38 (1.20-1.43) |
| sparse12 | 16,384 | 4,372 | 1,755 | 2.06 (2.01-3.11) |

## Plans that produce cells

Filters, expressions, joins, sorts and aggregates still produce query cells
and encode those, on the orders6 table. Times are per stored row.

| query | json | colwire | json / colwire | B/row json | B/row colwire |
|---|---|---|---|---|---|
| filter50 | 1,546 | 1,573 | 0.98 (0.94-1.00) | 94.2 | 23.10 |
| filter1 | 1,134 | 1,140 | 0.99 (0.97-1.02) | 93.1 | 22.26 |
| filter0.1 | 1,130 | 1,087 | 1.00 (0.98-1.04) | 98.0 | 31.29 |
| expression | 1,962 | 2,249 | 0.95 (0.86-1.01) | 48.2 | 10.97 |
| join | 1,058 | 1,046 | 0.97 (0.73-1.09) | 54.7 | 4.91 |
| sort | 3,714 | 4,384 | 1.01 (0.76-1.16) | 93.6 | 23.87 |
| topk | 1,336 | 1,325 | 0.99 (0.98-1.12) | 90.6 | 23.13 |
| group | 1,259 | 1,280 | 1.00 (0.89-1.01) | 26.6 | 4.57 |
| aggregate | 733 | 739 | 0.99 (0.98-1.03) | 88.0 | 25.00 |

Producing the cells is nearly all of the time here, and the difference between
the formats is within the spread of the passes: the medians are 0.95 to 1.01.

## Small replies

`BenchmarkReplyEncode` takes an already executed small result, in ns per row.
This is what the format costs a point read, whose rows arrive as cells.
"encode" is the shard's half; "round trip" is encode plus decode back to query
cells.

| shape | rows | encode json | encode colwire | json / colwire | round trip json | round trip colwire | json / colwire |
|---|---|---|---|---|---|---|---|
| ints3 | 1 | 80.2 | 77.9 | 1.02 (0.89-1.04) | 261 | 239 | 1.08 (0.85-1.09) |
| ints3 | 32 | 45.4 | 31.7 | 1.47 (1.28-1.49) | 149 | 52.6 | 2.85 (2.83-3.26) |
| orders6 | 1 | 137 | 148 | 0.91 (0.90-0.94) | 536 | 534 | 1.00 (0.92-1.00) |
| orders6 | 32 | 87.5 | 167 | 0.52 (0.47-0.53) | 386 | 278 | 1.43 (1.36-1.49) |
| wide12 | 1 | 238 | 224 | 1.06 (1.04-1.09) | 870 | 946 | 0.93 (0.92-1.04) |
| wide12 | 32 | 152 | 324 | 0.47 (0.42-0.47) | 673 | 511 | 1.29 (1.27-1.33) |
| timestamps | 1 | 41.3 | 48.2 | 0.82 (0.74-0.86) | 124 | 142 | 0.91 (0.87-0.93) |
| timestamps | 32 | 17.4 | 49.0 | 0.36 (0.33-0.39) | 55.3 | 79.6 | 0.69 (0.60-0.77) |
| lowcard | 1 | 56.2 | 63.2 | 0.87 (0.83-0.89) | 158 | 205 | 0.82 (0.77-0.83) |
| lowcard | 32 | 27.1 | 66.5 | 0.42 (0.39-0.43) | 78.1 | 84.5 | 0.96 (0.88-0.97) |
| jsondoc | 1 | 73.0 | 84.2 | 0.89 (0.87-0.92) | 352 | 301 | 1.17 (1.13-1.21) |
| jsondoc | 32 | 44.9 | 95.5 | 0.51 (0.47-0.53) | 277 | 146 | 1.92 (1.85-2.00) |

colwire is behind on the round trip of one-row wide12, timestamps and lowcard
replies, by 18 to 77 ns, and on 32-row timestamps and lowcard replies, by 24 and
6 ns a row. Encoding alone is slower at 32 rows for every shape but ints3;
the decoder makes that back on orders6, wide12 and jsondoc.

# String compression

A text column of a shard reply may code a section with a table of up to 255
symbols of one to eight bytes (internal/colwire/symbols.go). The table is
trained on a sample and serves the column's later batches of the same stream
while it fits. A column takes symbols when its section is at least 32 KiB and
every code saves a byte and a half; the work is per code, so other text would
cost the shard too much for what it saves. Only rows that a scan reads as
stored columns take symbols; see "Whole documents". Strings that are one number between
constant text, such as user17@example.com, are sent as the text once and the
numbers as integers (number.go).

## Times, trends and skew

Text that spells a date, with or without a clock and a fraction, is sent as
days or as units of its last digit since 1970 (calendar.go), so that
neighbouring times are neighbouring integers. An integer vector may be sent as
its distance from a straight line, for ids and clocks, or as a length and the
bits below the leading one, for skewed values (intvec.go).

The clocks of the timestamps and events7 shapes tick at an even rate with
bounded jitter, which suits a line better than real clocks do: timestamps takes
0.26 B/row. Timestamps with random gaps of one to five seconds take 0.39 B/row,
by deltas, and that is the figure to quote.

## Shard cost

**Column scan, not on a cluster path yet:** every column but JSON, here and in the first
table of "Whole documents".

Stored rows to reply bytes, 4,096 rows, CPU cycles per row: median and range of
five alternating passes, load average 10-70. JSON is commit c39dc149b, "typed
columns" is the reply format before text compression and these layouts.

| shape | JSON | typed columns | now | JSON / now | B/row JSON | typed columns | now |
|---|---|---|---|---|---|---|---|
| ints3 | 735 (559-840) | 35 (34-36) | 38 (35-42) | 19.3x | 29.8 | 3.4 | 3.4 |
| events7 | 2,086 (2,077-2,092) | 270 (259-272) | 284 (283-302) | 7.3x | 69.3 | 7.4 | 6.7 |
| jsondoc, as text | 4,893 (4,885-4,974) | 427 (426-441) | 815 (795-841) | 6.0x | 127.5 | 105.5 | 31.3 |
| jsondoc, shredded | 4,893 (4,885-4,974) | | 1,610 (1,596-1,626) | 3.0x | 127.5 | | 8.6 |
| logs, as text | 3,797 (3,718-5,137) | 585 (581-649) | 1,272 (1,243-1,689) | 3.0x | 212.2 | 198.8 | 62.6 |
| logs, shredded | 3,797 (3,718-5,137) | | 2,296 (2,272-2,926) | 1.7x | 212.2 | | 18.1 |
| orders6 | 2,497 (2,479-2,538) | 532 (523-552) | 667 (643-683) | 3.7x | 93.7 | 22.8 | 9.4 |
| wide12 | 4,044 (3,966-4,144) | 935 (894-940) | 1,153 (1,150-1,171) | 3.5x | 191.6 | 66.2 | 18.4 |
| timestamps | 495 (478-518) | 133 (130-135) | 147 (139-149) | 3.4x | 27.0 | 1.5 | 0.3 |
| text3 | 2,104 (2,096-2,133) | 708 (675-825) | 1,249 (1,238-1,587) | 1.7x | 197.5 | 181.1 | 144.2 |

logs is the log-line corpus of internal/colwire/colwiretest.

The target is 4x. Both forms of logs, shredded jsondoc, orders6, wide12, timestamps and text3 miss
it. wide12 (4.3x) and orders6 (4.7x) meet it without text compression;
timestamps (3.7x) missed it before these layouts too. text3 compresses its page
addresses only. Its comments and random digits save 0.8 to 1.1 bytes a code;
coding them too would send about 97 B/row for roughly what JSON costs.

events7 is a numeric shape with realistic values: a sequential id, a skewed
reference, a millisecond clock, small counts, a duration and an amount. Its
generator produces 48.8 random bits a row, so no format can go below 6.10
B/row, 11.4x smaller than JSON; colwire sends 6.67, 10.4x smaller.

### Whole documents

The same measurement on tables of an id and one document from the corpora of
internal/colwire/colwiretest, filled by ordinary writes: 4,096 rows, CPU cycles
per row, median and range of five alternating passes, load average 22-40.

| corpus | JSON | typed columns | text compressed | shredded | B/row JSON | typed | compressed | shredded |
|---|---|---|---|---|---|---|---|---|
| logs | 3,731 (3,711-6,022) | 571 (557-714) | 1,281 (1,223-1,409) | 2,454 (2,427-2,726) | 212.2 | 198.8 | 62.5 | 18.1 |
| numbers | 25,980 (23,216-32,744) | 3,913 (3,867-4,383) | 3,973 (3,913-4,091) | 11,067 (10,983-16,046) | 382.6 | 369.2 | 369.2 | 117.3 |
| api | 2,703 (2,576-4,292) | 2,587 (2,423-3,088) | **6,044** (4,789-6,393) | **7,529** (7,365-7,689) | 591.1 | 577.7 | 200.6 | 92.3 |
| wide | 4,944 (4,514-5,518) | 4,711 (4,424-6,008) | **7,014** (6,915-8,956) | **11,563** (11,281-16,713) | 875.2 | 862.1 | 254.6 | 51.0 |

In bold, the cases that cost the shard more than JSON: compressing api documents
costs 2.2 times JSON and wide ones 1.4 times. A row of more than 512 bytes is
stored whole, and the scan hands over all 4,096 api and wide rows that way. It
reads all logs and numbers rows as columns, where typed columns skip the text
JSON has to build, and that saving is what pays for symbols.

The stream writer goes by that. A batch takes symbols only when more than half
of its bytes came from the scan as stored columns, so api and wide are sent as
under "typed", and logs and numbers as under "compressed".
TestWholeDocumentReplyCost holds the four tables to 1.25 times the CPU of
building the result's cells, which JSON needs before it writes a byte. Shredding
is not on in shard replies.

Query cells are finished text too. The same four tables read as cells, the path
shard replies use today: median and range of three alternating passes, load
average 10-38.

| corpus | cells alone | JSON | typed columns | text compressed |
|---|---|---|---|---|
| logs | 3,668 (3,662-3,674) | 3,729 (3,708-3,960) | **4,014** (3,991-4,793) | **4,656** (4,504-5,580) |
| numbers | 20,961 (20,251-20,999) | 25,003 (20,348-26,367) | 20,585 (20,383-23,033) | 20,539 (20,523-21,940) |
| api | 2,549 (2,548-2,556) | 2,717 (2,602-2,801) | **3,382** (2,957-4,499) | **5,535** (4,987-8,767) |
| wide | 4,524 (4,373-4,595) | 4,623 (4,554-4,843) | **4,910** (4,909-5,570) | **7,752** (7,417-9,160) |

Compression costs more than JSON on all but numbers, whose text it declines, so
cells never take symbols. Without it, typed columns still execute 1 to 4% more
instructions than JSON on logs, api and wide.

## Sizes beside Arrow and ClickHouse

B/row over streams of 64 batches of 4,096 rows, by TestStreamSizes. Arrow uses
one IPC stream with delta dictionaries and zstd at the default level of
klauspost/compress, which corresponds to level 3. ClickHouse blocks of its
native protocol carry nothing from one to the next. "smaller" is colwire
against that format.

| shape | JSON | colwire | ClickHouse+LZ4 | smaller | Arrow+zstd | smaller |
|---|---|---|---|---|---|---|
| ints3 | 29.8 | 3.38 | 11.65 | 71% | 5.33 | 37% |
| events7 | 69.3 | 6.67 | 24.10 | 72% | 10.26 | 35% |
| orders6 | 93.7 | 9.16 | 24.15 | 62% | 12.85 | 29% |
| wide12 | 191.5 | 18.36 | 46.40 | 60% | 29.61 | 38% |
| timestamps, random gaps | 27.0 | 0.39 | 4.02 | 90% | 1.09 | 65% |
| timestamps, even ticks | 27.0 | 0.26 | 4.02 | 93% | 1.09 | 76% |
| lowcard | 23.3 | 0.90 | 1.99 | 55% | 1.20 | 25% |
| jsondoc, shredded | 129.1 | 8.59 | 37.81 | 77% | 25.11 | 66% |
| jsondoc, as text | 129.1 | 31.68 | 37.81 | 16% | 25.11 | -26% |
| text3 | 196.9 | 143.49 | 98.12 | -46% | 85.30 | -68% |

Streams of 256 batches differ from these by at most 0.4 B/row. No format gains
much from batch to batch on this data: the dictionaries are small and the rest
is random.

The target is 40% smaller than both. Against ClickHouse+LZ4 every shape but
text and documents sent as text meets it. Against Arrow+zstd shredded documents
and timestamps, on either clock, do. The generators are random, so the others
have a floor no format can pass:

| shape | colwire | 40% below Arrow+zstd | random bits in the data |
|---|---|---|---|
| ints3 | 3.38 | 3.20 | 3.32 |
| lowcard | 0.90 | 0.72 | 0.74 |
| events7 | 6.67 | 6.16 | 6.10 |
| wide12 | 18.36 | 17.77 | 12.1 |
| orders6 | 9.16 | 7.71 | 6.0 |

For ints3 and lowcard the floor is accepted in place of the target. events7
would have to come within one percent of its own. wide12 and orders6 lose the
rest in sentences drawn from fifteen words. Coding the symbols of orders6 by
frequency would take off about 0.7 B/row, still short of the target. Shard
replies do not shred documents yet.

## Whole documents or one field

Codec alone, 4,096 documents from cells in memory, CPU cycles per document:
medians of nine passes, load average 20-60. "render" rebuilds each document's
text at the receiver, "one field" reads one path of every document.

| corpus | B/doc JSON | text | shredded | encode text | shredded | render text | shredded | one field, shredded |
|---|---|---|---|---|---|---|---|---|
| logs | 203 | 62.3 | 18.2 | 893 | 2,462 | 184 | 598 | 192 |
| api | 582 | 201.0 | 91.3 | 3,453 | 5,127 | 628 | 1,362 | 378 |
| wide | 866 | 259.8 | 51.0 | 4,170 | 7,338 | 716 | 2,409 | 179 |
| numbers | 373 | 369.2 | 117.3 | 616 | 7,792 | 158 | 3,171 | 470 |

Rendering a shredded document takes 2 to 20 times the cycles of its text, so
documents that go to the client whole are sent as text. The JSON row encoder
itself only copies a document, 30 to 92 cycles; its cost on a shard, under
"Whole documents" above, is reading the stored one.

## One field of a compressed document

A leaf of a shredded column is expanded when it is first read. Reading one text
leaf of twenty takes 1,083 instructions a document, against 1,285 without
compression and 4,735 when every leaf is expanded, for 238 B a document on the
wire in place of 747.

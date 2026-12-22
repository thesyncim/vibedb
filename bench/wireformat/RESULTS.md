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

## Shard replies on the cluster path

Instructions per row to turn an executed result into a reply frame and the frame
back into the cells pgwire reads, in the shard's and the gateway's own code.
"JSON" is the commit before typed replies. "From cells" is a reply built from a
materialized result: point reads, filters, sorts, joins, groups and aggregates.
"From the scan" is a plain projection of a table or key range, which sends
stored columns; its figure is the ratio of the whole read, execution included,
to JSON's. Ratios below 1 are less than JSON. Bytes are the whole frame. Counts
are one pass of at least 5 x 4,096 rows on an Apple M4 Max; a repeat moved them
by up to 3%.

| reply | rows | JSON | columns, from cells | columns, from the scan | bytes JSON | bytes from cells | bytes from the scan |
|---|---|---|---|---|---|---|---|
| ints3 | 1 | 2,918 | 2,438 (0.84) | 0.73 | 76 | 40 | 44 |
| ints3 | 4 | 2,076 | 1,028 (0.50) | 0.65 | 165 | 67 | 58 |
| ints3 | 32 | 1,834 | 526 (0.29) | 0.31 | 997 | 153 | 153 |
| ints3 | 4,096 | 1,812 | 299 (0.17) | 0.08 | 122,152 | 13,870 | 13,870 |
| orders6 | 1 | 5,658 | 4,055 (0.72) | 0.73 | 187 | 126 | 139 |
| orders6 | 4 | 4,252 | 2,115 (0.50) | 0.54 | 456 | 316 | 278 |
| orders6 | 32 | 3,877 | 2,020 (0.52) | 0.30 | 3,034 | 1,651 | 835 |
| orders6 | 4,096 | 3,838 | 1,703 (0.44) | 0.20 | 383,943 | 93,254 | 93,254 |
| wide12 | 1 | 9,610 | 6,632 (0.69) | 0.66 | 323 | 198 | 226 |
| wide12 | 4 | 7,374 | 3,615 (0.49) | 0.58 | 900 | 613 | 560 |
| wide12 | 32 | 6,826 | 3,766 (0.55) | 0.38 | 6,325 | 3,713 | 2,366 |
| wide12 | 4,096 | 6,614 | 3,370 (0.51) | 0.26 | 784,651 | 271,180 | 271,180 |
| timestamps | 1 | 1,439 | 1,652 (1.15) | 0.76 | 53 | 46 | 50 |
| timestamps | 4 | 856 | 583 (0.68) | 0.66 | 134 | 115 | 113 |
| timestamps | 32 | 681 | 372 (0.55) | 0.43 | 890 | 701 | 82 |
| timestamps | 4,096 | 648 | 442 (0.68) | 0.33 | 110,618 | 6,202 | 6,202 |
| lowcard | 1 | 1,767 | 2,067 (1.17) | 0.83 | 60 | 43 | 51 |
| lowcard | 4 | 1,052 | 829 (0.79) | 0.76 | 132 | 91 | 84 |
| lowcard | 32 | 841 | 650 (0.77) | 0.38 | 790 | 421 | 156 |
| lowcard | 4,096 | 812 | 374 (0.46) | 0.09 | 95,773 | 3,713 | 3,713 |
| jsondoc | 1 | 3,643 | 2,656 (0.73) | 0.61 | 173 | 145 | 154 |
| jsondoc | 4 | 2,751 | 1,252 (0.46) | 0.31 | 554 | 487 | 478 |
| jsondoc | 32 | 2,483 | 1,042 (0.42) | 0.12 | 4,126 | 3,505 | 3,458 |
| jsondoc | 4,096 | 2,441 | 797 (0.33) | 0.08 | 522,168 | 432,093 | 432,093 |
| events7 | 1 | 6,332 | 4,402 (0.70) | 0.62 | 157 | 75 | 82 |
| events7 | 4 | 4,900 | 2,150 (0.44) | 0.48 | 361 | 149 | 108 |
| events7 | 32 | 4,544 | 1,655 (0.36) | 0.22 | 2,303 | 311 | 311 |
| events7 | 4,096 | 4,476 | 1,198 (0.27) | 0.14 | 283,986 | 30,291 | 30,291 |
| text3 | 1 | 3,972 | 2,666 (0.67) | 0.70 | 215 | 188 | 200 |
| text3 | 4 | 3,571 | 1,333 (0.37) | 0.62 | 887 | 826 | 824 |
| text3 | 32 | 3,274 | 1,238 (0.38) | 0.41 | 6,609 | 6,084 | 6,084 |
| text3 | 4,096 | 3,144 | 972 (0.31) | 0.27 | 808,798 | 741,730 | 741,730 |
| logs | 1 | 3,547 | 2,387 (0.67) | 0.70 | 248 | 231 | 235 |
| logs | 4 | 2,826 | 1,154 (0.41) | 0.40 | 897 | 856 | 845 |
| logs | 32 | 2,601 | 958 (0.37) | 0.19 | 6,827 | 6,402 | 6,402 |
| logs | 4,096 | 2,574 | 764 (0.30) | 0.15 | 869,200 | 814,420 | 814,420 |
| api | 1 | 6,485 | 2,776 (0.43) | 0.76 | 622 | 605 | 609 |
| api | 4 | 5,761 | 1,579 (0.27) | 0.73 | 2,385 | 2,344 | 2,332 |
| api | 32 | 5,517 | 1,483 (0.27) | 0.70 | 18,880 | 18,451 | 18,451 |
| api | 4,096 | 5,473 | 1,355 (0.25) | 0.69 | 2,421,191 | 2,366,411 | 2,366,411 |
| wide | 1 | 10,111 | 3,072 (0.30) | 0.76 | 901 | 884 | 888 |
| wide | 4 | 9,431 | 1,863 (0.20) | 0.73 | 3,521 | 3,480 | 3,470 |
| wide | 32 | 9,262 | 1,963 (0.21) | 0.70 | 28,140 | 27,719 | 27,719 |
| wide | 4,096 | 9,204 | 1,762 (0.19) | 0.70 | 3,584,989 | 3,531,233 | 3,531,233 |
| numbers | 1 | 6,899 | 2,557 (0.37) | 0.68 | 413 | 396 | 400 |
| numbers | 4 | 6,193 | 1,331 (0.21) | 0.33 | 1,559 | 1,518 | 1,507 |
| numbers | 32 | 6,032 | 1,198 (0.20) | 0.17 | 12,265 | 11,836 | 11,836 |
| numbers | 4,096 | 5,971 | 1,015 (0.17) | 0.17 | 1,566,997 | 1,512,217 | 1,512,217 |
| sparse12 | 1 | 5,670 | 5,669 (1.00) | 0.63 | 191 | 91 | 98 |
| sparse12 | 4 | 4,004 | 2,948 (0.74) | 0.47 | 379 | 167 | 154 |
| sparse12 | 32 | 3,311 | 2,770 (0.84) | 0.33 | 1,954 | 421 | 421 |
| sparse12 | 4,096 | 3,126 | 1,932 (0.62) | 0.55 | 219,375 | 37,105 | 37,105 |
| filter50 | 2,050 | 3,502 | 1,800 (0.51) | - | 192,647 | 47,028 | - |
| filter1 | 39 | 3,507 | 1,971 (0.56) | - | 3,671 | 1,999 | - |
| filter.1 | 3 | 3,873 | 2,333 (0.60) | - | 329 | 220 | - |
| none | 0 | 1,566 | 1,364 (0.87) | - | 76 | 37 | - |
| expr | 4,096 | 2,646 | 2,396 (0.91) | - | 197,758 | 45,000 | - |
| join | 4,096 | 2,868 | 1,229 (0.43) | - | 224,059 | 20,129 | - |
| sort | 4,096 | 3,526 | 1,780 (0.50) | - | 384,092 | 96,497 | - |
| topk | 100 | 3,487 | 2,492 (0.71) | - | 9,383 | 2,576 | - |
| top1 | 1 | 4,936 | 4,059 (0.82) | - | 164 | 103 | - |
| group | 3,686 | 2,143 | 873 (0.41) | - | 97,331 | 16,607 | - |
| groupfew | 6 | 2,616 | 1,197 (0.46) | - | 275 | 188 | - |
| aggregate | 1 | 3,378 | 2,662 (0.79) | - | 87 | 63 | - |
| count | 1 | 1,459 | 1,643 (1.13) | - | 41 | 32 | - |

One-row replies of a count, one timestamp or two short strings cost 184, 213
and 300 instructions more than JSON. That is the batch's length, checksum and
row count, which the JSON rows did not have; decoding the value is cheaper.
Executing those reads takes 15,615, 32,616 and 33,374 instructions.

Under 16 rows a reply is plain tagged cells: choosing encodings costs more than
it saves. From 16 to 63 rows strings built from cells are sent as they are.
Replies from the scan compress from the first row.

## Stored rows to shard reply

The shard's whole cost of a reply, from stored leaves to finished reply bytes
(`BenchmarkScanToWire`, `BenchmarkInsertedScanToWire` and `BenchmarkQueryToWire`
in shardservice, 16,384-row tables, warm page cache). "json" builds query cells
and appends the JSON row grammar. "colwire" is `Statement.StreamColumns` into a
`colwire.StreamWriter`. Times are process CPU ns per row, the median of five
passes with json and colwire next to each other in each pass; the ratio is the
median of the per-pass ratios, with their range. Load average was 88-126 on 16
cores at the end of the runs, so the ratios are more reliable than the times.

Nothing here caches encoded leaves, and every path runs without allocations
once warm.

### Unfiltered scans and primary ranges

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

### Tables built by inserts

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

### Plans that produce cells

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

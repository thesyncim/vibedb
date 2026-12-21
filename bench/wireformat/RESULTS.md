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

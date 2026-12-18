# Measure promotion downtime

[Documentation](../README.md) / [Design](README.md) / [Backups and promotion](local-promotion.md)

For [online promotion](online-promotion.md), measure the interval a client
experiences. A cluster can acquire ownership before it accepts a write.

## Measure client downtime

Install `psql` and point `VIBEDB_PHYSICAL_TEST_SHARD_BINARY` to the matching
shard binary. In `BenchmarkPromotionContinuous`, `active-us` ends at
ownership transfer. `first-write-us` includes a new connection and an
acknowledged insert.

The table reports median milliseconds from the last acknowledged source
write in three paired runs of `BenchmarkPromotionContinuous` against
`e70eb23e9` on an Apple M4 Max (macOS, three processes, `GOMAXPROCS=6`).
The order was reversed in the second pair. Each sample starts a new cluster.
These local measurements do not establish a latency bound.

| Workload | Ownership active before | Active after | First RF3 write before | First RF3 write after |
| --- | ---: | ---: | ---: | ---: |
| One table | 62.1 | 62.0 | 105.5 | 106.5 |
| Two tables, one receiving updates | 65.2 | 62.0 | 117.6 | 123.7 |
| Atomic updates to both tables | 64.1 | 70.0 | 115.3 | 108.7 |

All 18 runs acknowledged the first client attempt. The median time to the
first write fell for atomic updates and rose for the other two workloads.
Faster mirror sync alone did not consistently reduce client downtime.

Cold provisioning reuses verified catalog and directory data, writes
manifests with generated encoders and reads bounded metadata directly on
Linux and macOS. One 10,000-row `BenchmarkPromotionOnline` iteration per
build with `/usr/bin/time -l` measured the following costs.

| Metric | Before | After |
| --- | ---: | ---: |
| Total time | 5.52 s | 4.55 s |
| Cutover without serving | 27.96 ms | 30.01 ms |
| Go allocations | 19,306 | 17,173 |
| Cumulative allocated bytes | 19,555,472 | 17,377,312 |
| Maximum resident set size | 61.45 MiB | 62.47 MiB |
| macOS peak memory footprint | 34.41 MiB | 34.83 MiB |

Allocation counts cover the timed benchmark only. Memory peaks include
fixture setup and the test runner. These are process measurements, not
cluster totals. Peak RSS rose by 1.02 MiB. Remaining costs include
certificate creation, schema and manifest decoding, and page cache
metadata. The cold benchmark ends before the cluster serves traffic.
The continuous samples include local disk syncs and a new `psql` process.
Neither benchmark includes cross-host latency.

## Mirror catch-up

For eight pending commits, five iterations of `BenchmarkJournalCatchUp`
on an Apple M4 Max took 41.3 ms and 171 allocations per batch using
`Next`, versus 6.35 ms and 99 allocations using `CatchUp`. These numbers
cover downloading and syncing the mirror. They exclude Raft apply.

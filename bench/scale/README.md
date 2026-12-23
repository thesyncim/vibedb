# `bench/scale` — Out-of-RAM & Soak Harness

Reproducible benchmark and leak-soak harness for `store/durable` operating with a
working set larger than its configured `ResidentBytes` (`PageCache`) budget.

It reports:
- On-disk footprint (`disk_bytes`, `disk_b_per_row`, `disk_to_cache` ratio)
- Throughput and tail latency (`ops_per_sec`, `p50_us`, `p95_us`, `p99_us`)
- Page-cache efficiency (`cache_hits`, `cache_misses`, `cache_hit_pct`, `evictions`)
- Memory / GC / FD stability (`peak_rss_mb`, `heap_alloc_before_mb`, `heap_alloc_after_mb`, `heap_inuse_mb`, `gc_cycles`, `gc_pause_p99_us`, `fd_delta`)

## Local smoke test (macOS / Linux)

```bash
GOEXPERIMENT=simd go run ./bench/scale -rows=60000 -cache-mb=8 -payload-bytes=1024 -ops=20000
```

## Real Linux `amd64` AVX2 / AVX-512 + `io_uring` NVMe

Build with Go 1.27+ SIMD enabled and run against a dedicated NVMe mount (use a
real directory via `-dir` and clean it up afterward):

```bash
GOOS=linux GOARCH=amd64 GOEXPERIMENT=simd go build -o /tmp/vibedb-scale ./bench/scale

# 10M rows (~5 GiB raw payload) inside a 256 MiB cache (~20x out-of-RAM)
/tmp/vibedb-scale -dir=/mnt/nvme/vibedb-scale-10m \
  -rows=10000000 -cache-mb=256 -writers=16 -payload-bytes=512 -ops=5000000 -fsync=true

# 100M rows (~50 GiB raw payload) inside a 1 GiB cache (~50x out-of-RAM)
/tmp/vibedb-scale -dir=/mnt/nvme/vibedb-scale-100m \
  -rows=100000000 -cache-mb=1024 -writers=32 -payload-bytes=512 -ops=10000000 -fsync=true
```

## Multi-day leak soak

```bash
/tmp/vibedb-scale -dir=/mnt/nvme/vibedb-soak-72h \
  -rows=10000000 -cache-mb=256 -writers=8 -duration=72h -fsync=true
```

Pass criteria for soak runs:
- `evictions > 0` and `cache_misses > 0` (confirms real out-of-RAM churn)
- `heap_alloc_after_mb` stays flat relative to `heap_alloc_before_mb`
- `fd_delta <= 2`
- Zero errors or deadlocks

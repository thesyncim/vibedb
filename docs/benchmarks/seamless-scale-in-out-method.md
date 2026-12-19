# Online scale in and out qualification

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Qualification workflows](../qualification/README.md)

The Linux test `TestSeamlessScaleInOutProcessQualification` keeps SQL
and native clients active while a cluster grows from three nodes to four
and returns to three. It repeats that cycle three times, restarts the
controller and target during migration and reuses operation IDs on retry.

## Run on Linux

The test file builds only on Linux, and it starts the real `vibedb` and
`vibedb-shard` binaries. On other systems `go test` reports no tests to
run. Without `VIBEDB_SEAMLESS_SCALE_E2E=1` it skips.

Run it on an isolated host for the default `dedicated` profile.
The test records its measurements in the TSV file you select.

```sh
evidence=$(mktemp -d)
VIBEDB_SEAMLESS_SCALE_E2E=1 \
VIBEDB_SEAMLESS_SCALE_EVIDENCE="$evidence/qualification.tsv" \
go test -v -count=1 -timeout=35m -run '^TestSeamlessScaleInOutProcessQualification$' ./internal/gatewayruntime
```

## Workload and conservation

Each of 16 workers holds a SQL session and a native mTLS connection.
They schedule requests independently of completion time. Calibration
tries 1,200, 1,000, 800, 600 and 400 requests per second in order. The
first usable rate completes at least 97% of offered work, misses no
arrivals and keeps p99 queue lag within 500 ms. The shared runner uses
a fixed 400 requests per second.

Reject a run with any error, timeout or missed arrival. After shutdown,
verify the digest of acknowledged `(table, key, version, value, request)`
tuples. A connection on the retiring frontend must keep `safe_to_stop`
false until drained. Check that `throttled_calls` and `throttled_bytes`
both increased during migration.

## Evidence format (schema 2 TSV)

Count 10-second windows. Require at least five before migration, three
during it and three after it, with at least 10,000 samples in each phase.
Assign migration windows overlapping the first 10 seconds after an
injected restart to `during_recovery`. Both pause and p99 have a 10-second
ceiling there. Other migration windows belong to `during_steady`.

Every marker below must equal `1`.

| Evidence | Markers |
| --- | --- |
| Enrollment and recovery | `empty_target_at_enrollment`, `controller_restarted`, `target_restarted`, `duplicate_operation_stable`, `post_restart_operation_recovered` |
| Connection continuity | `survivor_session_stable`, `retiring_session_blocked`, `retiring_session_released` |
| Final state | `safe_to_stop`, `node_stopped`, `acknowledged_data_intact`, `no_skipped_success` |

## Bounds (`dedicated` defaults)

| Variable | Default |
| --- | ---: |
| `VIBEDB_SCALE_DURING_P50_PPM`, `...P95_PPM`, `...P99_PPM` | 1,050,000 / 1,100,000 / 1,150,000 |
| `VIBEDB_SCALE_AFTER_P50_PPM`, `...P95_PPM`, `...P99_PPM` | 1,050,000 / 1,100,000 / 1,150,000 |
| `VIBEDB_SCALE_LATENCY_FLOOR_NS` / `...MAX_PAUSE_NS` | 100,000 / 100,000,000 |
| `VIBEDB_SCALE_DURING_THROUGHPUT_PPM`, `...AFTER_THROUGHPUT_PPM` | 990,000 / 990,000 |

Setting any `VIBEDB_SCALE_*` override marks the run non-strict diagnostic-only.
See [seamless-scale profiles](../qualification/README.md#seamless-scale-profiles)
for `shared-runner` CI thresholds.

# Online scale in and out qualification

[Documentation](../README.md) / [Benchmark recipes](README.md) · [Qualification workflows](../qualification/README.md)

`TestSeamlessScaleInOutProcessQualification` is a Linux end-to-end test that
keeps SQL and native clients active while a cluster scales from three nodes to
four and back to three. It executes that cycle three times, restarting the
controller and target during migration and reusing operation IDs across retries.

## Run on Linux

The test file compiles only on Linux and launches the real `vibedb` and
`vibedb-shard` binaries; on other platforms `go test` reports no tests to run,
and without `VIBEDB_SEAMLESS_SCALE_E2E=1` the test skips. Execute it on an
isolated host for the default `dedicated` profile, writing measurements to a
chosen TSV path:

```sh
evidence=$(mktemp -d)
VIBEDB_SEAMLESS_SCALE_E2E=1 \
VIBEDB_SEAMLESS_SCALE_EVIDENCE="$evidence/qualification.tsv" \
go test -v -count=1 -timeout=35m -run '^TestSeamlessScaleInOutProcessQualification$' ./internal/gatewayruntime
```

## Workload and conservation

Sixteen workers each hold one SQL session and one native mTLS connection,
scheduling requests on an open-loop clock independent of completion latency.
Calibration probes 1,200, 1,000, 800, 600, and 400 requests per second in order
and selects the first rate that completes at least 97% of offered work with no
missed arrivals and p99 queue lag within 500 ms. The shared runner skips
calibration and uses a fixed rate of 400 requests per second.

Any request error, timeout, or missed arrival invalidates the run. After
shutdown, the test verifies the digest of all acknowledged `(table, key,
version, value, request)` tuples, confirms that an active connection on the
retiring frontend keeps `safe_to_stop` false until drained, and asserts that
both `throttled_calls` and `throttled_bytes` increased during migration.

## Evidence format (schema 2 TSV)

Measurements are grouped into 10-second windows, requiring at least five
windows before migration, three during migration, and three afterward, with at
least 10,000 samples in each phase. Migration windows that overlap the first
10 seconds following an injected restart are labeled `during_recovery` and
carry a 10-second ceiling for both pause and p99 latency; all other migration
windows are labeled `during_steady`.

Every marker listed below must equal `1`.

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

Setting any `VIBEDB_SCALE_*` override marks the run as non-strict and
diagnostic-only. See [seamless-scale profiles](../qualification/README.md#seamless-scale-profiles)
for the `shared-runner` CI thresholds.

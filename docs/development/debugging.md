# Debug distributed failures

[Documentation](../README.md) / [Developer guide](README.md)

Find the first process that failed. A shutdown can produce dozens of
connection errors after the original assertion. Before rerunning, save
the commit, seed, runner, command and artifacts. For a live incident,
use [cluster troubleshooting](../operations/troubleshooting.md).

## 1. Classify and download CI evidence

Read the failed step with GitHub CLI. Replace both sample values with
the actual run ID and artifact name. Download to a fresh directory to
avoid mixing runs.

```sh
run=12345
artifact='lane-commit'
evidence=$(mktemp -d)
gh run view "$run" --log-failed
gh run download "$run" -n "$artifact" -D "$evidence"
find "$evidence" -name go-test.jsonl
```

In the directory containing the relevant log, list failures and then
print the output for the first failing test. Use its full name, including
any subtest suffix.

```sh
jq -r 'select(.Action == "fail") | [.Package, (.Test // "(package)")] | @tsv' go-test.jsonl
jq -r --arg test 'TestName' 'select(.Test == $test and .Action == "output") | .Output' go-test.jsonl
```

| Symptom | Next check |
| --- | --- |
| Cancelled job | Compare step timestamps with the timeout and look for a superseding push. |
| Skip reported | Read the skip reason. Check Linux support for `fallocate` and `/proc`. |
| Count check failed | Inspect each repetition. One failure in three attempts is sufficient. |
| Summary or TSV rejected | Compare each required field and limit with the workflow. |
| Core shard failed after tests | Run `GOEXPERIMENT=simd go vet ./...`. |

Reproduce the command in `command.txt` on Linux. On macOS, use the
[Docker recipe](build-and-test.md#reproduce-linux-ci-from-macos).

## 2. Collect RF3 diagnostics and profiles

On a test node running `vibedb-shard serve-node`, send `SIGUSR1` to the
shard PID. Other subcommands do not install the handler, and Windows has
no such signal.

```sh
kill -USR1 "$shard_pid"
```

Look for a `VIBEDB_RF3_DIAGNOSTIC` JSON line on stderr and an updated
`<node-dir>/rf3-diagnostics.json`. See [diagnostic fields](../operations/observability.md#native-metrics-and-sigusr1).

Set these variables before starting the process you want to inspect.

| Goal | Setting |
| --- | --- |
| Find a blocked goroutine | `VIBEDB_RF3_DIAGNOSTIC_STACKS=1` includes up to 2 MiB of stacks. |
| Understand an aborted write | Set `VIBEDB_RF3_DIAGNOSTIC_ABORT_REASON=1` and `VIBEDB_RF3_DIAGNOSTIC_ABORT_TABLE=sub`. The gateway logs outcomes only for routes whose distribution name contains `sub`, so an empty value logs none of them. |
| Capture CPU and execution traces | Set `VIBEDB_PROFILE_DIRECTORY` to a writable directory. `VIBEDB_PROFILE_DURATION` defaults to `60s`. |
| Preserve a failed scaling run | Set `VIBEDB_SEAMLESS_SCALE_FAILURE` to an absolute path for the temporary root. |

Keep retained directories private. Before reopening a stopped store for
writes, [verify its files](../operations/verification.md).

## 3. Identify the bug class

Trace one request through its first send, any restart and its retry.
Compare the ID and canonical bytes across sends. If the reply was lost,
check that the caller preserved `ErrOutcomeUnknown`. Compare the term,
epoch, route and schema with the fence at admission.

For a stall, identify the durable event that should unblock the waiter.
Check whether the process lost transition state on restart or sized a
table for the startup topology. Capture that sequence in a regression
test. Use [virtual time](testing-strategy.md#core-testing-rules) for timers.

## Source map

- [Shard diagnostics](../../cmd/vibedb-shard/rf3_diagnostics.go)
- [Process profiles](../../internal/processprofile/profile.go)
- [Fault harness](../../bench/rf3chaos/)

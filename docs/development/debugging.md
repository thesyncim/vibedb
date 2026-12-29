# Debug distributed failures

[Documentation](../README.md) / [Developer guide](README.md)

When a distributed test or cluster run fails, isolate the first process that
broke before reading downstream logs—a cascading shutdown routinely emits
dozens of connection errors after the original assertion. Before rerunning
anything, preserve the commit SHA, random seed, runner environment, command
line, and downloaded artifacts. For active production incidents, follow
[cluster troubleshooting](../operations/troubleshooting.md).

## 1. Classify and download CI evidence

Use the GitHub CLI to inspect the failed step and download the lane's
artifact into a fresh directory so files from separate runs are not mixed.
Replace the placeholder `run` and `artifact` values with the actual run ID
and artifact name:

```sh
run=12345
artifact='lane-commit'
evidence=$(mktemp -d)
gh run view "$run" --log-failed
gh run download "$run" -n "$artifact" -D "$evidence"
find "$evidence" -name go-test.jsonl
```

From the directory containing the relevant `go-test.jsonl` file, list the
failing tests and then print the output for the first failure using its full
test name (including any subtest suffix):

```sh
jq -r 'select(.Action == "fail") | [.Package, (.Test // "(package)")] | @tsv' go-test.jsonl
jq -r --arg test 'TestName' 'select(.Test == $test and .Action == "output") | .Output' go-test.jsonl
```

| Symptom | Next check |
| --- | --- |
| Cancelled job | Compare step timestamps with the job timeout and check for a superseding push. |
| Skip reported | Inspect the skip message and verify Linux support for `fallocate` and `/proc`. |
| Count check failed | Examine each repetition; a single failure out of three attempts fails the gate. |
| Summary or TSV rejected | Compare each required field and threshold against the workflow definition. |
| Core shard failed after tests | Run `GOEXPERIMENT=simd go vet ./...`. |

Reproduce the command recorded in `command.txt` on Linux; from macOS, use the
[Docker recipe](build-and-test.md#reproduce-linux-ci-from-macos).

## 2. Collect RF3 diagnostics and profiles

For a test node running `vibedb-shard serve-node`, sending `SIGUSR1` dumps a
diagnostic snapshot. Other subcommands do not install this signal handler,
and Windows does not support `SIGUSR1`:

```sh
kill -USR1 "$shard_pid"
```

The signal emits a `VIBEDB_RF3_DIAGNOSTIC` JSON line on stderr and updates
`<node-dir>/rf3-diagnostics.json`; see
[diagnostic fields](../operations/observability.md#native-metrics-and-sigusr1)
for the schema.

The environment variables below must be set before launching the process:

| Goal | Setting |
| --- | --- |
| Inspect blocked goroutines | `VIBEDB_RF3_DIAGNOSTIC_STACKS=1` captures up to 2 MiB of goroutine stacks. |
| Investigate an aborted write | Set `VIBEDB_RF3_DIAGNOSTIC_ABORT_REASON=1` and `VIBEDB_RF3_DIAGNOSTIC_ABORT_TABLE=sub`. The gateway logs outcomes only for routes whose distribution name contains `sub`, so leaving it empty suppresses all output. |
| Capture CPU and execution traces | Set `VIBEDB_PROFILE_DIRECTORY` to a writable directory; `VIBEDB_PROFILE_DURATION` defaults to `60s`. |
| Preserve a failed scaling run | Set `VIBEDB_SEAMLESS_SCALE_FAILURE` to an absolute path where the temporary root should be kept. |

Treat retained diagnostic directories as private data. Before reopening a
stopped store for writes, [verify its files](../operations/verification.md).

## 3. Identify the bug class

Trace a single request from its initial send through any restart and retry,
verifying that both the request ID and canonical encoded bytes remained
unchanged across attempts. When a reply was lost, confirm that the caller
preserved `ErrOutcomeUnknown`, and compare the term, epoch, route, and schema
version against the admission fence.

For hangs or stalls, identify the durable event that is supposed to unblock
the waiter, then check whether transition state was dropped across a restart
or whether a table was sized only for the startup topology. Once reproduced,
capture that interleaving in a regression test using
[virtual time](testing-strategy.md#core-testing-rules) for timers.

## Source map

- [Shard diagnostics](https://github.com/thesyncim/vibedb-cluster/blob/main/cmd/vibedb-shard/rf3_diagnostics.go)
- [Process profiles](https://github.com/thesyncim/vibekit/blob/v0.3.1/processprofile/profile.go)
- Fault harness

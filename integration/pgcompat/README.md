# Compare VibeDB with PostgreSQL

[Documentation](../../docs/README.md) · [Client guide](../../docs/api/pgwire.md) · [Testing strategy](../../docs/development/testing-strategy.md)

| Question | Check |
| --- | --- |
| Does `psql` produce the same output as an upstream regression script? | [Replay the script](#run) and read the diff. |
| Did an update affect the right rows or a trigger roll back the right work? | [Run a live comparison](#compare-update-statements-and-routines-with-postgresql). |
| Can a sequence of statements put the two engines in different states? | [Generate and replay a session](#seeded). |

PostgreSQL 18.6 defines the expected behavior here. The separate
[SQLite tests](../../docs/development/testing-strategy.md#check-select-results-against-sqlite)
cover queries the engines share.

## Run

Start at the repository root with Bash, Git, Go 1.27 or later and one of
`timeout`, `gtimeout` or Perl. Use Docker for the pinned `psql` image
below. With a local `psql`, omit the image assignment.

```sh
source integration/pgcompat/postgres.env
VIBEDB_PSQL_IMAGE="$PSQL_IMAGE" \
  integration/pgcompat/run-postgres-regression.sh \
  --suite smoke --per-test-timeout 30 --output "$(pwd)/pgcompat-evidence"
```

The [runner](run-postgres-regression.sh) starts a disposable VibeDB
server with native typed results. That lets `psql` format declared
values as it would on PostgreSQL. The scripts and expected output
come from `REL_18_6` at commit `724edf9bde9d356724ad384a2e196edc3c9f80f7`.

Use `--suite full` for the upstream `parallel_schedule`. Pass
`--corpus DIR` to reuse a verified clone. A custom list such as
`--tests delete,update` is useful for debugging. Report it as a custom
run, since it covers only the named tests.

## Artifacts and approval ratchet

**A passing run can contain SQL differences.** Only scripts in
[approved-tests.txt](approved-tests.txt) must match byte for byte.
Timeouts and client failures also fail the run.

1. Open `pgcompat-evidence/report.md` and locate the script in `results.tsv`.
2. Compare `results/*.out` with `diffs/*.diff`. Use `error-signatures.txt`
   to find repeated failures and `server.log` to trace the first one.
3. Save `summary.env` and `psql-version.txt` with the report. Git ignores
   these artifacts. The nightly `postgresql-compatibility.yml` workflow
   retains them for 30 days.
4. Add a script to the approved list only after reviewing an exact match.
   For example, `delete` protects aliases, hidden target names, affected
   counts and large text values.

## Compare UPDATE statements and routines with PostgreSQL

Use a disposable PostgreSQL 18.6 database. Set `VIBEDB_PGDIFF_PG_DSN`
in your environment. A local socket example is
`host=/path/to/socket port=5432 dbname=postgres user=postgres`.
From the repository root, enter this module for the remaining commands.

```sh
cd integration/pgcompat
GOEXPERIMENT=simd go test -count=1 -v -run '^TestLivePostgres(Updates|Routines)$' ./pgdiff
```

Check that both tests ran. Each uses session-private PostgreSQL objects.

| Test | What to compare |
| --- | --- |
| [Updates](pgdiff/update_test.go) | Temporary and durable VibeDB tables, affected counts, SQLSTATE, transaction status, column names and values. Check persisted rows after updates, rollback and commit. Joined writes include duplicates without a primary key. Unordered `RETURNING` results preserve multiplicity. |
| [Procedures](pgdiff/routine_test.go) | SQL and PL/pgSQL rollback, loop writes, dynamic queries and writes with `INTO STRICT`, static assignment, protected blocks, rethrow and stacked diagnostics. Compare command tags, errors and rows. |
| [Triggers](pgdiff/routine_test.go) | Multi-row rejection, statement metadata, zero-row events, loop rewrites, cascade rollback, transition joins with duplicates and nulls, grouped outer joins and `HAVING`. |
| [Procedure results](pgdiff/routine_test.go) | Fetches into records, two exported cursors and their lifetime across transaction boundaries, `OUT` and `INOUT` values. |

<a id="seeded"></a>

## Live PostgreSQL 18.6 Differential Oracle (`vibedb-pgdiff`)

[The CLI](cmd/vibedb-pgdiff/main.go) runs the same generated statements over
the PostgreSQL v3 protocol on each engine. PostgreSQL uses a separate
`pg_temp` search path per connection so parallel runs can replay the
same seed. **Use a disposable VibeDB database. The tool drops generated
tables there.** Set `VIBEDB_PGDIFF_VIBEDB_DSN` to its PostgreSQL endpoint
and keep the PostgreSQL reference DSN set.

```sh
GOEXPERIMENT=simd go run ./cmd/vibedb-pgdiff \
  --seeds 10 --queries 50 --json-report pgdiff-report.json
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--seeds` | 5 | Number of generated sessions. |
| `--queries` | 40 | Statements per session. |
| `--base-seed` | `0x5649424544423031` | Seed that the per-session seeds derive from. |
| `--seed` | none | Replay one session with this seed, hex or decimal. |
| `--stop-on-mismatch` | true | Stop after the first mismatch. |
| `--timeout` | 10s | Limit for one statement. |
| `--json-report` | none | Path for a JSON summary. |
| `--postgres-dsn`, `--vibedb-dsn` | the two environment variables | The reference and the VibeDB endpoint. |

Sessions mix constraints, generated stored columns, serial and identity
columns, inserts, updates, deletes, conflict handling and `MERGE INTO`.
Queries include joins, grouping with `HAVING`, `DISTINCT`, `CASE`,
`COALESCE`, `NULLIF`, scalar functions, set operations and windows.

The runner checks command tags and counts on success, SQLSTATE on error
and transaction status after each statement. Read `mismatches` alongside
`both_err`. Two engines can agree by rejecting a statement.

A mismatch exits with status 1 and prints a reproducer. Replay the
reported seed with the same query count. Replace the sample seed below.

```sh
GOEXPERIMENT=simd go run ./cmd/vibedb-pgdiff --seed 0x1234 --queries 50
```

To test the harness itself, run the in-process suite without the reference
DSN. Run the live tests separately with the DSN restored.

```sh
env -u VIBEDB_PGDIFF_PG_DSN GOEXPERIMENT=simd go test -race -v -count=1 ./...
GOEXPERIMENT=simd go test -race -v -count=1 ./pgdiff -run '^TestLivePostgres'
```

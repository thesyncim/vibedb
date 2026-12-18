# Compare PostgreSQL regression output

[Client guide](../../docs/api/pgwire.md)

Run upstream PostgreSQL regression scripts against VibeDB and inspect
the differences. The disposable VibeDB server enables native typed results
so `psql` formats declared values using PostgreSQL types. The suite uses `REL_18_6` at commit
`724edf9bde9d356724ad384a2e196edc3c9f80f7`.

A successful exit can still include SQL mismatches. Only tests listed
in [approved-tests.txt](approved-tests.txt) require exact output. The
list currently includes `delete` which checks aliases, hidden target names,
affected rows and large text values. Timeouts and client failures also fail
the run.

## Run

Requires Bash, Git, Go 1.27+, `timeout`/`gtimeout`/Perl, and Docker (for the
digest-pinned `psql` 18.6 image in `postgres.env`) or a local `psql`:

```sh
source integration/pgcompat/postgres.env
VIBEDB_PSQL_IMAGE="$PSQL_IMAGE" \
  integration/pgcompat/run-postgres-regression.sh \
  --suite smoke --per-test-timeout 30 --output "$(pwd)/pgcompat-evidence"
```

Use `--suite full` for the complete `parallel_schedule`, `--corpus DIR` to
reuse a verified clone, or `--tests a,b` for local debugging only (never cite
custom `--tests` as smoke/full evidence).

## Artifacts and approval ratchet

Each run writes `report.md`, `results.tsv`, `results/*.out`, `diffs/*.diff`,
`error-signatures.txt`, `summary.env`, `server.log`, and `psql-version.txt`
(ignored by Git; uploaded for 30 days by nightly `postgresql-compatibility.yml`).

Add a script name to `approved-tests.txt` only after reviewing an exact match
to lock it in as a non-regression contract.

## Compare UPDATE statements and routines with PostgreSQL

Use PostgreSQL as the reference for SQL behavior. The SQLite comparison
covers the subset shared by both engines.

From `integration/pgcompat`, point `VIBEDB_PGDIFF_PG_DSN` at a disposable
PostgreSQL 18.6 database and run the live tests. The [routine test](pgdiff/routine_test.go) uses
PostgreSQL's session-private `pg_temp` schema. It checks SQL and PL/pgSQL procedure rollback, loop writes,
trigger rejection of multi-row inserts and updates, statement trigger metadata,
zero-row events, loop rewrites, foreign-key cascade rollback, protected blocks,
dynamic queries and writes with `INTO STRICT`, transition joins with duplicate and null keys,
grouped outer joins with `HAVING`, static result assignment, exception rethrow,
stacked diagnostics, cursor fetches into records, two exported cursors and their transaction lifetime, `OUT` and `INOUT` results, command tags, errors
and result rows. A local server can use a Unix socket with a libpq connection
string such as `host=/path/to/socket port=5432 dbname=postgres user=postgres`.

```sh
GOEXPERIMENT=simd go test -count=1 -v -run '^TestLivePostgres(Updates|Routines)$' ./pgdiff
```

The [update tests](pgdiff/update_test.go) use private temporary tables in
PostgreSQL. They run the same statements against VibeDB temporary and durable
tables over the wire. They compare command tags (including affected counts),
SQLSTATEs, transaction status, column names and returned values. They read
the stored rows after successful updates, rollback and commit. Joined writes
also cover duplicate rows in tables without a primary key. Unordered
`RETURNING` results are compared as multisets.

## Live PostgreSQL 18.6 Differential Oracle (`vibedb-pgdiff`)

`cmd/vibedb-pgdiff` (backed by package `pgdiff`) executes grammar-guided,
deterministic seeded SQL sessions (DDL constraints, `GENERATED ALWAYS AS ... STORED`,
`SERIAL`/`IDENTITY`, `INSERT`/`UPDATE`/`DELETE`, `ON CONFLICT`, `MERGE INTO`,
joins, aggregates, `GROUP BY`/`HAVING`, `DISTINCT`, `CASE`/`COALESCE`/`NULLIF`,
scalar functions, set operations, and window functions) identically against
both VibeDB and live PostgreSQL 18.6 over the PostgreSQL v3 wire protocol.

The runner sets `search_path` to `pg_temp` on every PostgreSQL reference
connection. Replaying a seed twice in parallel therefore creates independent
tables. Use a disposable VibeDB database because the runner drops generated
tables there. On success it checks command tags, including affected row
counts. On errors it compares SQLSTATE. It also checks the transaction
status after each statement.

```sh
cd integration/pgcompat
GOEXPERIMENT=simd go run ./cmd/vibedb-pgdiff \
  --postgres-dsn "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable" \
  --vibedb-dsn "postgres://regress@127.0.0.1:5433/regression?sslmode=disable" \
  --seeds 10 --queries 50 --json-report pgdiff-report.json
```

On any mismatch, `vibedb-pgdiff` exits `1` and prints a copy-pasteable minimal
reproducer with a 1-line replay command:

```sh
GOEXPERIMENT=simd go run ./cmd/vibedb-pgdiff \
  --postgres-dsn "$PG_DSN" --vibedb-dsn "$VIBEDB_DSN" \
  --seed 0x... --queries 50
```

Run the self-differential in-process test suite (no Docker required) or the
live PostgreSQL test:

```sh
cd integration/pgcompat
GOEXPERIMENT=simd go test -race -v -count=1 ./...
# Use a dedicated test database. The generator creates and drops its tables.
VIBEDB_PGDIFF_PG_DSN="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable" \
  GOEXPERIMENT=simd go test -race -v -count=1 ./pgdiff -run '^TestLivePostgres'
```

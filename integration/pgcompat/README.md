# Compare PostgreSQL regression output

[Client guide](../../docs/api/pgwire.md)

Run upstream PostgreSQL regression scripts against VibeDB and inspect
the differences. The suite uses `REL_18_6` at commit
`724edf9bde9d356724ad384a2e196edc3c9f80f7`.

A successful exit can still include SQL mismatches. Only tests listed
in [approved-tests.txt](approved-tests.txt) require exact output. The
list currently has no entries. Timeouts and client failures also fail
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

## Live PostgreSQL 18.6 Differential Oracle (`vibedb-pgdiff`)

`cmd/vibedb-pgdiff` (backed by package `pgdiff`) executes grammar-guided,
deterministic seeded SQL sessions (DDL constraints, `GENERATED ALWAYS AS ... STORED`,
`SERIAL`/`IDENTITY`, `INSERT`/`UPDATE`/`DELETE`, `ON CONFLICT`, `MERGE INTO`,
joins, aggregates, `GROUP BY`/`HAVING`, `DISTINCT`, `CASE`/`COALESCE`/`NULLIF`,
scalar functions, set operations, and window functions) identically against
both VibeDB and live PostgreSQL 18.6 over the PostgreSQL v3 wire protocol.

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
# With live PostgreSQL 18.6:
VIBEDB_PGDIFF_PG_DSN="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable" \
  GOEXPERIMENT=simd go test -race -v -count=1 ./pgdiff -run TestLivePostgresDifferential
```

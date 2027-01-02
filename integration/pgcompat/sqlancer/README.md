# Upstream SQLancer Compatibility Harness (Zero-Patch)

This directory packages an **unmodified** upstream
[`sqlancer/sqlancer`](https://github.com/sqlancer/sqlancer) runner targeting
VibeDB's `vibedb-pgtest-server` over the PostgreSQL v3 wire protocol / JDBC.

- **Zero-patch policy**: `Dockerfile` builds unmodified upstream SQLancer
  pinned to commit `a513c87781ed879e5aae6bc78f8b6c6056bd7a99` (v2.0.0).
- **No core edits**: Nothing in `query/`, `store/`, `sql/driver/`, or `pgwire/`
  is patched or stubbed for SQLancer.

## Files

- `Dockerfile`: Multi-stage Maven + OpenJDK 17 build of unmodified upstream SQLancer.
- `run-sqlancer.sh`: Builds and launches `vibedb-pgtest-server` against a disposable
  catalog, runs the SQLancer Docker image with `--oracle NoREC|PQS|TLP`, and tears down
  the server on exit.
- `catalog_probe_test.go`: Runs the exact `pg_catalog`, `information_schema`,
  session setup, and DDL discovery queries issued by upstream SQLancer's
  `PostgresGlobalState.java`, `PostgresProvider.java`, and `PostgresSchema.java`
  against an in-process VibeDB `pgwire.Server` (and optionally against a live
  PostgreSQL 18.6 control server via `VIBEDB_SQLANCER_PG_DSN`).

## Running the catalog probe (no Java / Docker required)

```sh
cd integration/pgcompat
go test -v -count=1 ./sqlancer

# Optional control check against PostgreSQL 18.6:
VIBEDB_SQLANCER_PG_DSN='postgres://postgres@127.0.0.1:55432/v2_sqlancer?sslmode=disable' \
  go test -v -count=1 ./sqlancer
```

## Running unmodified upstream SQLancer via Docker

```sh
./integration/pgcompat/sqlancer/run-sqlancer.sh --build --oracle NoREC --seconds 60 --queries 1000
```

> **Note on macOS Docker Desktop**: `vibedb-pgtest-server` intentionally enforces
> a loopback-only bind (`127.0.0.1`). On Linux `--network host` connects directly.
> On macOS, run inside a Linux VM/container alongside `vibedb-pgtest-server` (or
> forward loopback into the container network).

## Observed Catalog Probe Compatibility (v2.0.0 / `a513c87781ed879e5aae6bc78f8b6c6056bd7a99`)

Probed against an in-process VibeDB `pgwire.Server` with live PostgreSQL 18.6 control (`11/19 PASS, 8/19 FAIL` on VibeDB):

### Passing (11/19)
- `pg_am`: `SELECT amname FROM pg_am WHERE amtype = 't';` -> `SELECT 1` (`[heap]`)
- `SET SESSION statement_timeout = 5000;` -> `SET`
- `information_schema.tables JOIN pg_class JOIN pg_namespace` -> `SELECT 1` (`[t0, public, BASE TABLE, YES, r]`)
- `INFORMATION_SCHEMA.COLUMNS` -> `SELECT 2` (`[c0, bigint]`, `[c1, text]`)
- `pg_indexes` -> `SELECT 2` (`[i0]`, `[t0_pkey]`)
- `SELECT t0.c0 AS t0c0, t0.c1 AS t0c1 FROM t0 ORDER BY RANDOM() LIMIT 1` -> `SELECT 1`
- `SELECT version()`, `SELECT current_database()`, `SELECT current_schema()`
- `SET extra_float_digits = 3`, `SET application_name = 'PostgreSQL JDBC Driver'`

### Failing / Blocking Out-of-the-Box Unmodified SQLancer (8/19)
- `pg_collation` (`PostgresGlobalState.java:getCollnames`) -> `42P01: vibedb: SQL table does not exist: "pg_collation"`
- `pg_opclass` (`PostgresGlobalState.java:getOpclasses`) -> `42P01: vibedb: SQL table does not exist: "pg_opclass"`
- `pg_operator` (`PostgresGlobalState.java:getOperators`) -> `42P01: vibedb: SQL table does not exist: "pg_operator"`
- `pg_proc` (`PostgresProvider.java:readFunctions`) -> `42P01: vibedb: SQL table does not exist: "pg_proc"`
- `pg_statistic_ext` (`PostgresSchema.java:getStatistics`) -> `42P01: vibedb: SQL table does not exist: "pg_statistic_ext"`
- `DROP DATABASE FORCE IF EXISTS sqlancer_probe_db` (`PostgresProvider.java:createDatabase`) -> `42601: unexpected trailing input` (control PG 18.6 also rejects with `42601`; SQLancer falls back to `DROP DATABASE IF EXISTS`)
- `DROP DATABASE IF EXISTS sqlancer_probe_db` (`PostgresProvider.java:createDatabase`) -> `0A000: DROP DATABASE is not supported`
- `CREATE DATABASE sqlancer_probe_db` (`PostgresProvider.java:createDatabase`) -> `0A000: CREATE DATABASE is not supported`

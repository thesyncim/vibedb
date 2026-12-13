# SQL API

[Documentation](../README.md) / [API guides](README.md) · [Stability](../status.md)

VibeDB provides embedded SQL over JSON document tables through two Go surfaces:

- **`database/sql`** (driver `"vibedb"`): standard Go pooling and scanning.
- **`sql/driver` typed runtime**: explicit sessions, typed `Cell`s, and cursor reuse (warm reused-cursor and point-read shapes allocate nothing in `sql/driver` allocation tests).

See the [SQL reference](../reference/sql.md) for dialect syntax and
[pgwire](pgwire.md) for network access.

## `database/sql` quick start

The DSN is the catalog path. Opening `<path>` owns `<path>`, `<path>.lock`, and
`<path>.tables/` (one primary + `.rjournal` per table); back up all three
together while closed.

```go
connector, err := (vibedriver.Driver{}).OpenConnector(path)
db := sql.OpenDB(connector)
defer db.Close()

_, err = db.ExecContext(ctx, `CREATE TABLE counters (id STRING PRIMARY KEY, value INTEGER NOT NULL)`)
_, err = db.ExecContext(ctx, `INSERT INTO counters (id, value) VALUES (?, ?)`, "requests", 1)
_, err = db.ExecContext(ctx, `UPDATE counters SET value = value + 1 WHERE id = ?`, "requests")

var value int64
err = db.QueryRowContext(ctx, `SELECT value FROM counters WHERE id = ?`, "requests").Scan(&value)
// value == 2
```

`sql.Open("vibedb", path)` also works with `_ "github.com/thesyncim/vibedb/sql/driver"`.

- Placeholders are `?` (named args and `$1` are rejected; `pgwire` rewrites
  `$1`).
- One statement per call. Use `Query` for `SELECT`, `EXPLAIN`, and `RETURNING`;
  use `Exec` for DDL and non-`RETURNING` DML. `LastInsertId` is unsupported.

## Whole documents, upserts, and null vs missing

`"$doc"` addresses the entire JSON document:

```sql
CREATE TABLE users (id STRING PRIMARY KEY, name STRING, visits INTEGER);
INSERT INTO users VALUES ('{"id":"u1","name":"Ada","visits":1}');

INSERT INTO users (id, name, visits) VALUES ('u1', 'Ada Lovelace', 1)
ON CONFLICT DO UPDATE SET visits = users.visits + EXCLUDED.visits, name = EXCLUDED.name;

UPDATE users SET "$doc" = '{"id":"u1","name":"Augusta","visits":3}' WHERE id = 'u1';
```

`IS NULL` matches both JSON `null` and absent paths; `IS MISSING` matches
absence only; `IS NOT NULL` matches present non-null values. Bare `col = NULL`
is rejected.

## Transactions and savepoints

| Isolation | Read cut | Commit validation |
| --- | --- | --- |
| Read Committed (`database/sql` default) | Coherent cut per statement | Write conflicts |
| Repeatable Read / Snapshot | Cut at `BEGIN` | Write conflicts (write skew possible) |
| Serializable | Cut at `BEGIN` | Write conflicts + exact/coarse read dependencies |

- Multi-table commits are crash-atomic via the catalog decision log. Conflicts
  are first-committer-wins (SQLSTATE `40001` via `pgwire`). Transactional DDL
  (`CREATE`/`ALTER`/`DROP TABLE`/`INDEX`/`VIEW`/`SEQUENCE`, `TRUNCATE`) stages
  in transaction shadow state with read-your-own-DDL visibility, savepoint
  rollback, and atomic commit (`READ ONLY` transactions reject DDL with `25006`).
- Up to 64 savepoints per transaction (`SAVEPOINT`, `RELEASE`, `ROLLBACK TO`).
- Close or exhaust `Rows` before the next operation on the same `*sql.Tx`. On
  an unknown commit outcome, close, reopen, and reconcile before retrying.

## Typed runtime (`sql/driver`)

Do not open the same catalog concurrently with `database/sql` (single-process
writer lock):

```go
database, err := vibedriver.Open(path)
defer database.Close()
session, err := database.NewSession(ctx)
defer session.Close()
prep, err := session.Prepare(ctx, `SELECT id, value FROM counters WHERE id = ?`)
defer prep.Close()
cur, err := prep.Query(ctx, []any{"requests"})
defer cur.Close()
if cur.Next() {
	v, _ := cur.Cell(1).Int64()
	fmt.Println(v)
}
```

- `Session` is single-consumer (one live cursor, one active transaction).
  Cursor cells borrow runtime storage until `cur.Close()`.
- Configure `Session.SetResultLimits`, `SetIntermediateLimit`, and
  `SetMemoryLimit` (min 64 KiB) while idle.

## Values and limits

- **Inputs:** `database/sql` accepts `nil`, `bool`, integers, finite `float64`,
  UTF-8 `string`/`[]byte`, `query.Number`, numeric `vibejson.RawValue`. Typed
  runtime adds all int widths, `float32`, pointers, and document `RawValue`.
- **Outputs:** `nil`, `bool`, `int64` (exact integral fit), or `[]byte` (exact
  decimal numbers, strings, JSON).
- **Bounds:** SQL text ≤ 16 MiB; ≤ 65,536 params (≤ 4 MiB each, ≤ 16 MiB
  total); PK ≤ 256 B; doc ≤ 4 MiB; Tx ≤ 64 docs/~16 MiB per table and ≤ 16
  tables / 256 docs / ~64 MiB total; clause items ≤ 1,024; defaults 100,000
  rows / 64 MiB result / 64 MiB intermediates.

## Extensions, UDFs, SIMD search/vector engines, and `pg_dump` import

- **Extensions (`ext/`):** Compile-time zero-alloc registry supporting
  `CREATE EXTENSION [IF NOT EXISTS]` / `DROP EXTENSION`: `uuid-ossp`,
  `pgcrypto`, `citext`, `pg_trgm`, `pg_stat_statements`, `vector`, `unaccent`,
  `fuzzystrmatch`, `btree_gist`, and `plpgsql` (plus `daterange` and
  `pg_compat_format`).
- **Stored functions & TinyGo WASM UDFs:** `CREATE [OR REPLACE] FUNCTION`
  supports zero-alloc `LANGUAGE sql` and `LANGUAGE plpgsql` (`internal/sqlfunc`)
  as well as sandboxed, zero-alloc batched columnar WebAssembly 2.0 + SIMD JIT
  UDFs built with TinyGo (`internal/wasmext`, `sdk/wasmext`).
- **SIMD search, vector, trigram, and range indexes:** Embedded SQL wires live
  SIMD sidecar engines alongside `.tin`: HNSW vector search (`internal/hnsw`:
  `F32`/`SQ8`/`SQ4`, `.vhnsw`, distributed scatter-gather), BGE-M3 `SPARSEVEC`
  (`.vspv` WAND) + ColBERT `MaxSim` (`.vcolb`) + 4-signal `RRF`
  (`internal/hybrid`), PostgreSQL FTS (`to_tsvector`/`ts_rank_cd`/`@@` + `.vfts`
  Portuguese `TIN`, `internal/pgfts`), `pg_trgm` BP128 (`.vtrgm`
  `ILIKE`/`%`/`<->`, `internal/trgm`), and bi-temporal `DATERANGE`
  `EXCLUDE USING gist` (`.vrng`, SQLSTATE `23P01`, `internal/rangeidx`).
- **Query acceleration & `pg_dump` import:** Zero-alloc INLJ streaming joins,
  composite leftmost-prefix (up to 8 columns) and multi-probe `IN` index scans,
  SQL `TIN ==>` Top-K and JOIN pushdown, `information_schema` & `pg_catalog`,
  and PG16 `pg_dump` compatibility with the zero-alloc streaming `vibedb import`
  CLI (`internal/pgdump`).

## Distributed RF3 differences

RF3 SQL via the gateway runs a standalone write as one durable statement
(`INSERT VALUES`, branch-aware `ON CONFLICT DO NOTHING/UPDATE`,
`INSERT ... SELECT`, and exact-PK or non-PK `UPDATE`/`DELETE` without
`ORDER BY`/`LIMIT`, nested targets, or PK moves); `RETURNING` and
`BEGIN`…`COMMIT` blocks follow [PostgreSQL wire](pgwire.md). Computed top-level `UPDATE` assignments and non-PK
mutations evaluate against a committed preimage with old-length + SHA-256 CAS
fencing for idempotent replay. Interactive multi-shard transactions with HLC
global MVCC live in `internal/distributedtxn`. See
[SQL reference](../reference/sql.md#update-delete-and-merge).

## Limitations

- Single-process catalog lock; fixed synchronous durability (no buffered mode).
- Triggers and locale collations are unsupported (composite primary keys and
  exact indexes up to 8 columns, `DEFAULT`, `CHECK`, `FOREIGN KEY`,
  `EXCLUDE USING gist` on `DATERANGE`, sequences/`SERIAL`/identity,
  `GENERATED ... STORED`, views, materialized views, `ANALYZE`, `MERGE INTO`,
  transactional DDL, extensions, `LANGUAGE sql`/`plpgsql`/WASM functions,
  session temp tables, and SQL roles/RBAC are supported; see
  [SQL reference](../reference/sql.md)).

## Source map

- Adapter & runtime: [sql/driver/driver.go](../../sql/driver/driver.go), [sql/driver/runtime.go](../../sql/driver/runtime.go), [sql/driver/catalog.go](../../sql/driver/catalog.go)
- Transactions, transactional DDL & writes: [sql/driver/tx.go](../../sql/driver/tx.go), [sql/driver/tx_ddl.go](../../sql/driver/tx_ddl.go), [sql/driver/savepoint.go](../../sql/driver/savepoint.go), [sql/driver/write.go](../../sql/driver/write.go)
- Extensions, UDFs & import: [ext/registry.go](../../ext/registry.go), [internal/sqlfunc/builtins.go](../../internal/sqlfunc/builtins.go), [internal/wasmext/runtime.go](../../internal/wasmext/runtime.go), [internal/pgdump/importer.go](../../internal/pgdump/importer.go)
- RF3 SQL execution: [gateway/replicated_sql_transaction.go](../../gateway/replicated_sql_transaction.go), [gateway/durable_sql_request_executor.go](../../gateway/durable_sql_request_executor.go)

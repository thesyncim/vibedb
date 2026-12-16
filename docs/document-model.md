# Storage keys and JSON encoding

[Documentation](README.md) / [Design](design/README.md) · [Stability](status.md)

SQL applications write [typed rows](api/sql.md). At the storage layer,
the table key and canonical JSON bytes are separate. A SQL primary key
determines the storage key. JSON columns can contain nested values.

## Logical shape and bounds

```text
Database
└── Table (logical UTF-8 name, ≤ 120 B, no NUL)
    ├── key (nonempty bytes, ≤ 256 B) → canonical JSON value (≤ 4 MiB)
    ├── exact indexes (1–8 RFC 6901 JSON Pointer paths)
    └── tin full-text indexes (1 string path each)
```

- Keys are unique per table; `Put` replaces the whole value atomically;
  `Delete` on a missing key is a no-op. Tables materialize lazily on first
  valid write or index creation.
- Table names are hex-encoded into disk filenames (`c-<hex>.vjc`), so
  slashes, spaces, and Unicode normalization forms remain distinct.
- Disk key/document limits are configurable on creation (`MaxKeyBytes`,
  `MaxDocumentBytes`) and persisted per table.

## Canonical JSON

Every JSON root type (object, array, string, number, boolean, null) is valid
unless narrowed by a schema. Document writes canonicalize JSON deterministically
(not RFC 8785):

- Insignificant whitespace is stripped; string escapes are normalized.
- Object members are sorted recursively by UTF-8 key bytes; duplicate keys keep
  their relative order (path reads resolve to the **last** occurrence).
- Array order and **number spellings** are preserved (`1.0e0` stays `1.0e0`),
  while queries and indexes compare numbers by exact decimal value (`1 == 1.0 == 1e0`).

## Schemas and indexes

Compile an open schema with `store.CompileSchema` (`Root` type + RFC 6901
`Fields` with `Types` bitmask and `Required`); schemas freeze at table
creation (`store.ErrSchemaViolation` publishes nothing). SQL tables derive
their schema from declared columns.

- **Exact indexes (`CreateIndex`):** 1–8 ordered RFC 6901 pointers; indexes
  null, bool, exact numbers, and strings (omits missing, arrays, objects).
  Candidates are always rechecked. Unique exact indexes are available in SQL
  and `store/durable`.
- **Full-text (`tin`) indexes:** Single string path, Latin-1 accent folding,
  incremental cross-generation updates with a checksummed `.tin` sidecar
  ([full-text search](api/search.md)).

## Generations and reads

Snapshots pin a generation until released. Generation counters are local
to each table and can advance during structural changes. Use a transaction
for a consistent view across tables.

## Choosing a representation

Use `{"team":null}` when the field is present with an explicit null value.
Use `{}` when the field is absent. An exact index can contain the first
value and skips the second. In SQL, `IS MISSING` distinguishes the two.

For a partial update use [SQL](api/sql.md) or read and replace the document
inside a [transaction](transactions.md). For arbitrary non-JSON bytes see
[opaque storage](store.md).

## Source map

- [internal/tablename/tablename.go](../internal/tablename/tablename.go)
- [store/store_schema.go](../store/store_schema.go) · [store/store_index_exact.go](../store/store_index_exact.go) · [store/durable/store_file_options.go](../store/durable/store_file_options.go)

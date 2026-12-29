# Storage keys and JSON encoding

[Documentation](README.md) / [Design](design/README.md)

At the storage layer, a table using the JSON codec is a sorted map
from a byte key to a single JSON value. This page specifies the rules
for table names, keys, and values, shows the exact bytes a durable
table persists, and explains how that representation governs indexing
and hashing.

Most applications do not interact with this layer directly; use
[typed SQL tables](data-model.md) unless you are calling the
[storage packages](store.md). The storage guide also covers opaque
byte values, which bypass the JSON rules below.

## Logical shape and bounds

| Item | Rule |
| --- | --- |
| Table name | Nonempty UTF-8 string of at most 120 bytes, without NUL |
| Key | Nonempty byte sequence, unique in the table, up to 256 bytes by default |
| Value | One canonical JSON value, up to 4 MiB by default |
| Exact index | One to eight ordered JSON Pointer paths |
| Full-text index | One string path |

On disk, each table records the `MaxKeyBytes` and `MaxDocumentBytes`
configured at creation. The
[filename encoder](https://github.com/thesyncim/vibekit/blob/v0.5.0/tablename/tablename.go) turns each byte
of a logical table name into two lowercase hex digits (for example,
`a/b` maps to `c-612f62.vjc`), so slashes, spaces, and distinct
Unicode normalization forms all remain distinct. With a 120-byte name,
the prefix, hex digits, and `.vjc.rjournal` suffix exactly fill a
255-byte filename.

Writes outside these bounds fail without modifying the table:

| Attempt | Error |
| --- | --- |
| Empty key, or a 257-byte key with the default bound | `vibedb: table key exceeds configured bound` |
| Empty table name, or a 121-byte name | `vibedb: invalid durable table name` |
| Value larger than `MaxDocumentBytes` | `vibedb: table document exceeds configured bound` |
| Value that violates the table's schema | `vibedb: table schema violation` |

Match these errors with `errors.Is` against `durable.ErrKeyTooLarge`,
`durable.ErrTableName`, `durable.ErrDocumentTooLarge`, and
`store.ErrSchemaViolation`, because the returned text can carry added
context.

At the store layer, a valid first write or index creation can
materialize a table lazily. `Put` replaces an entire value atomically,
and deleting a missing key is a no-op; SQL enforces additional schema
and constraint checks above this layer.

## Canonical JSON

Durable JSON tables normalize each written value to canonical form,
returning those normalized bytes on read:

| Input | Stored bytes |
| --- | --- |
| `{ "z": [3, 1], "a": { "y": 1.0e0, "x": true } }` | `{"a":{"x":true,"y":1.0e0},"z":[3,1]}` |
| `{"b":1,"a":2,"a":3}` | `{"a":2,"a":3,"b":1}` |
| `"caf\u00e9"` | `"café"` |
| `[1, 2.50, 1e0]` | `[1,2.50,1e0]` |

The writer strips insignificant whitespace, normalizes string escapes,
and recursively sorts object members by the UTF-8 bytes of their keys,
while preserving array order and duplicate object member order (path
lookups return the last occurrence). By contrast, the in-memory
`store.Table` retains and returns the original bytes verbatim.

Numeric literals keep their spelling, although queries and indexes
compare numbers by exact decimal value (so a lookup for `1` still
matches `1.0e0`). Keep this in mind if you hash encoded bytes, as
VibeDB's canonical encoding differs from RFC 8785.

## Schemas and indexes

Without a schema, a JSON root may be an object, array, string, number,
boolean, or null. Use [`store.CompileSchema`](../store/store_schema.go)
to constrain the root and individual fields via RFC 6901 pointers, a
`Types` mask, and a `Required` flag; extra fields remain allowed, and
the schema is fixed when the table is created. A write returning
`store.ErrSchemaViolation` publishes nothing. SQL derives this schema
from the table's declared columns.

An [exact index](../store/store_index_exact.go) on `/a/y` indexes the
number in the example above. Scalar values (nulls, booleans, numbers,
and strings) are indexed, whereas missing fields, arrays, and objects
produce no entry; the executor still rechecks candidates against the
row. Both SQL and `store/durable` also support unique exact indexes.

A [`tin` index](api/search.md) tokenizes a string field, folds
Latin-1 accents, and updates incrementally across generations. On
durable tables, it is persisted in a checksummed `.tin` sidecar.

## Generations and reads

Each snapshot pins its table generation until released. Generation
numbers are scoped to a single table, and a page-layout change can
advance the number even when every logical value stays identical. Use
a [transaction](transactions.md) when a local read must observe a
consistent view across multiple tables.

## Choosing a representation

Use `{"team":null}` to store an explicit null and `{}` to omit the
field; an exact index on `/team` indexes only the former, and SQL
distinguishes the two with `IS MISSING`. For partial updates, use
[SQL UPDATE](api/sql.md) or perform a read-modify-write inside a
transaction, because an uncoordinated read followed by an
unconditional replacement can overwrite concurrent edits.

## Source map

See [table options](../store/durable/store_file_options.go) for
creation limits and the [disk format](format.md) for the pages and
recovery records that persist a table.

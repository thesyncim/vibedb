# Storage keys and JSON encoding

[Documentation](README.md) / [Design](design/README.md)

What exactly is stored after you write a row? At the storage layer, a
table that uses the JSON codec is a sorted map from a byte key to one
JSON value. This page gives the rules for names, keys and values, shows
the bytes a durable table stores and explains how that affects indexes
and hashing.

Most applications never see this layer. Use [typed SQL tables](data-model.md)
unless you work with the [storage packages](store.md) directly. That
guide also covers opaque byte values, which skip the JSON rules below.

## Logical shape and bounds

| Item | Rule |
| --- | --- |
| Table name | Nonempty UTF-8 string of at most 120 bytes, without NUL |
| Key | Nonempty byte sequence, unique in the table, up to 256 bytes by default |
| Value | One canonical JSON value, up to 4 MiB by default |
| Exact index | One to eight ordered JSON Pointer paths |
| Full-text index | One string path |

On disk, the table records the `MaxKeyBytes` and `MaxDocumentBytes` chosen
at creation. The [filename encoder](../internal/tablename/tablename.go)
turns each byte of a logical table name into two lowercase hex digits.
For example, `a/b` maps to `c-612f62.vjc`. The slash remains part of the
name. Spaces and different Unicode normalization forms also stay distinct.
With a 120-byte name, the prefix, hex digits and `.vjc.rjournal` suffix
fill a 255-byte filename.

A write outside these bounds fails and changes nothing.

| Attempt | Error |
| --- | --- |
| An empty key, or a 257-byte key with the default bound | `vibedb: table key exceeds configured bound` |
| An empty table name, or a 121-byte name | `vibedb: invalid durable table name` |

At the store layer, a valid first write or index creation can materialize
a table lazily. `Put` replaces a whole value atomically. Deleting a
missing key has no effect. SQL adds its own schema and constraint checks.

## Canonical JSON

A durable JSON table stores a canonical form of what you write. Reading
the key back returns these bytes.

| You write | The table stores |
| --- | --- |
| `{ "z": [3, 1], "a": { "y": 1.0e0, "x": true } }` | `{"a":{"x":true,"y":1.0e0},"z":[3,1]}` |
| `{"b":1,"a":2,"a":3}` | `{"a":2,"a":3,"b":1}` |
| `"caf\u00e9"` | `"café"` |
| `[1, 2.50, 1e0]` | `[1,2.50,1e0]` |

The writer strips insignificant whitespace, normalizes string escapes and
sorts object members recursively by the UTF-8 bytes of their keys. The
array stays in its original order. So do members with duplicate names.
A path lookup returns the last occurrence. The in-memory `store.Table`
keeps the bytes you wrote and returns them unchanged.

Numbers retain their spelling. A lookup for the number `1` still matches
`1.0e0` because queries and indexes compare exact decimal values. This
distinction matters if you hash the encoded bytes. VibeDB's encoding
differs from RFC 8785.

## Schemas and indexes

Without a schema, a JSON root can be an object, array, string, number,
boolean or null. Use [`store.CompileSchema`](../store/store_schema.go)
to constrain the root and individual fields. Each field uses an RFC 6901
pointer, a `Types` mask and a `Required` flag. The schema allows extra
fields. It becomes fixed when the store creates the table. A write that
returns `store.ErrSchemaViolation` publishes no new value. SQL derives
the schema from the declared columns.

An [exact index](../store/store_index_exact.go) on `/a/y` indexes the
number in the example. Scalars include nulls, booleans, numbers and
strings. Missing fields, arrays and objects contribute no entry.
The executor rechecks candidates against the row. SQL and
`store/durable` also support unique exact indexes.

A [`tin` index](api/search.md) tokenizes a string and folds Latin-1
accents. It updates incrementally across generations. Durable tables
keep a checksummed `.tin` sidecar.

## Generations and reads

A snapshot keeps its generation alive until release. A generation number
has meaning within one table. A page layout change can advance it even
when every value stays the same. Use a [transaction](transactions.md)
when a local read must cover several tables consistently.

## Choosing a representation

Use `{"team":null}` to record an explicit null and `{}` to leave the field
absent. An exact index on `/team` can include only the former of these
two rows. SQL distinguishes them with `IS MISSING`.

For partial changes, use [SQL UPDATE](api/sql.md) or read and replace
the whole value inside a transaction. A separate read and unconditional
replacement can overwrite a concurrent edit.

## Source map

See [table options](../store/durable/store_file_options.go) for creation
limits and the [disk format](format.md) for the pages and recovery records
that hold a table.

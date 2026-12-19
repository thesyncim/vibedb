# Test PostgreSQL JDBC and GoLand discovery

[Documentation](../../docs/README.md) · [Client guide](../../docs/api/pgwire.md) · [Local cluster](../../docs/operations/local-cluster.md)

Use these manual probes when a JDBC client connects but GoLand cannot see
a schema, a prepared write fails, or a filter returns the wrong columns.
They run outside Go tests and CI.

Start a disposable local cluster on port 7432 and leave it running in
its own terminal:

```sh
vibedb cluster dev --root "$(mktemp -d)" --pg-listen 127.0.0.1:7432
```

Use Java 17 or later and set `PGJDBC_JAR` to the path of the PostgreSQL
JDBC 42.7.3 jar. Run the commands from the repository root. The URLs
disable TLS for loopback only.

## Discovery and write-cycle probe

```sh
url='jdbc:postgresql://127.0.0.1:7432/vibedb?sslmode=disable&user=local&prepareThreshold=1&connectTimeout=5&socketTimeout=10'
java --class-path "$PGJDBC_JAR" integration/jdbc/Discovery.java "$url"
```

Look for `failed=0` on the final `SUMMARY` line. The [probe](Discovery.java)
checks connection metadata, the `public` schema, GoLand queries, `"$doc"`,
missing fields that yield SQL NULL and text extraction with `->>`.

On a disposable database, add prepared inserts, updates and deletes.
Choose between 1 and 128 cycles. A value outside that range stops the
probe with `write cycles must be 1..128`.

```sh
java --class-path "$PGJDBC_JAR" integration/jdbc/Discovery.java "$url" \
  --writes --write-cycles=48
```

## Employees 1,000-row fixture probe

[Employees.java](Employees.java) creates `public.employees` if needed.
Start with an empty table. The probe loads the [employee fixture](../../docs/examples/employees-1000.sql)
in sixteen batches of up to 64 rows. It skips loading if it counts 1,000 rows.

```sh
java --class-path "$PGJDBC_JAR" integration/jdbc/Employees.java \
  'jdbc:postgresql://127.0.0.1:7432/vibedb?sslmode=disable&user=local&socketTimeout=90' \
  docs/examples/employees-1000.sql
```

Expect `PASS employees rows=1000`. The prepared Lisbon filter should
return five matches with six populated columns each.

If loading stops, wait for the durable outbox to settle. Verify that
the committed rows match the beginning of the fixture. Only then append
`--resume-confirmed-prefix=128` to the command, replacing `128` with the
verified count. It must be a multiple of 64 and equal to the table's
current row count. Otherwise the probe stops with `refusing to seed
nonempty employees table: <count>`. The probe checks the sequence
of employee IDs before continuing. A count alone cannot verify row values.

## Related Go tests

```sh
GOEXPERIMENT=simd go test ./pgwire -run 'GoLand|Discovery|PublicNamespace|CatalogShim' -count=1
GOEXPERIMENT=simd go test -race ./pgwire -count=1
```

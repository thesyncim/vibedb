# Read multiple result sets in Go

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

Run [the report procedure](../reference/procedures.md#returning-multiple-result-sets)
inside an explicit transaction. Read the initial output row, then call
`NextResultSet` for each exported cursor. An empty set still returns
`true`. Advancing invalidates the previous set's borrowed rows and schema.
Read the column names again because each result can have a different shape.

```go
func readReport(ctx context.Context, db vibedb.DB, visit func(int, *vibedb.Cursor) error) error {
    if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
        return err
    }
    defer db.Rollback(context.WithoutCancel(ctx))
    rows, err := db.Query(ctx, "CALL invoice_report('invoice_ids','invoice_amounts')")
    if err != nil {
        return err
    }
    defer rows.Close()
    for set := 0; ; set++ {
        for rows.Next() {
            if err := visit(set, rows); err != nil {
                return err
            }
        }
        more, err := rows.NextResultSet()
        if err != nil {
            return err
        }
        if !more {
            break
        }
    }
    if err := rows.Close(); err != nil {
        return err
    }
    return db.Commit(ctx)
}
```

Call it with a `visit` that prints the set number and every cell as
JSON, against the two invoices from the procedure page.

```go
err := readReport(ctx, db, func(set int, rows *vibedb.Cursor) error {
    fmt.Printf("set %d:", set)
    for i := range rows.Columns() {
        fmt.Printf(" %s", rows.Cell(i).JSON())
    }
    fmt.Println()
    return nil
})
```

```text
set 0: "invoice_ids" "invoice_amounts"
set 1: 1
set 1: 2
set 2: 5
set 2: 8
```

Set 0 is the procedure's output row with the two cursor names. Sets 1
and 2 are the exported cursors in declaration order.

A procedure finishes building its cursor snapshot at `OPEN`. Eligible
[local cursor queries](../reference/procedures.md#cursors-records-and-output-parameters)
read their sources in pages. When both peers support it, the native TCP
server includes up to 8 KiB of complete, consecutive result sets in the
`CALL` reply. `NextResultSet` reads these locally. The next request tells
the server how many sets the client advanced through. Closing early leaves
the rest at their original positions. Starting with the first set that
doesn't fit, each subsequent set uses a separate `FETCH`. Spilled results
and explicit result quotas also use `FETCH`.

The Go SQL adapter provides `sql.Rows.NextResultSet()` and reports errors through
`rows.Err()`. Closing the result early leaves unfetched cursors available
until the transaction ends. For incremental reads within a single large
set, close the initial result and use `FETCH FORWARD 100 FROM invoice_ids`.

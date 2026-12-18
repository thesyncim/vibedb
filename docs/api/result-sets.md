# Read multiple result sets in Go

[API guides](README.md) / [Go sessions](sql.md)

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

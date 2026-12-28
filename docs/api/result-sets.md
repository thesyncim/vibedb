# Read multiple result sets in Go

[Documentation](../README.md) / [API guides](README.md) · [Go sessions](sql.md)

Stored procedures that export refcursors return multiple result sets from a single `CALL` statement inside an explicit transaction. After consuming the procedure's initial output row, call `NextResultSet` to advance to each exported cursor in declaration order. An empty exported cursor still produces a `true` return value from `NextResultSet`. Advancing invalidates the previous result set's borrowed rows and column metadata, so callers should copy any values they retain and re-read column names for each set.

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

The following call invokes `readReport` against the two-row fixture from [the report procedure reference](../reference/procedures.md#returning-multiple-result-sets), printing the set index followed by each cell formatted as JSON:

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

Set 0 contains the procedure's output row with the two exported cursor names, while sets 1 and 2 contain the rows of those cursors in declaration order.

A procedure fixes each cursor's snapshot at `OPEN`, and eligible [local cursor queries](../reference/procedures.md#cursors-records-and-output-parameters) read their underlying sources in pages. When both peers support inline batching, the native TCP server appends up to 8 KiB of complete, consecutive result sets directly to the `CALL` reply. `NextResultSet` consumes those buffered sets locally, and the client reports how many sets it advanced through on its next request; closing the cursor early leaves the remaining server-side cursors at their original positions. Starting with the first set that does not fit inline, each subsequent set is retrieved with a separate `FETCH`. Spilled results and queries configured with explicit result quotas also use `FETCH`.

Through `database/sql`, the adapter implements `sql.Rows.NextResultSet()` and surfaces advancement failures via `rows.Err()`. Closing the result early leaves unfetched cursors available until the enclosing transaction ends. To read a single large cursor incrementally, close the initial result and issue statements such as `FETCH FORWARD 100 FROM invoice_ids`.

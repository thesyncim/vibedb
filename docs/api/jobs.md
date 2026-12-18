# Track a job and cancel it safely

[API guides](README.md) · [Schema changes](../operations/schema-rollouts.md) · [PostgreSQL clients](pgwire.md#cluster-schema-changes)

An index build is taking longer than expected. Before starting another
build, find the first one. It might be waiting behind another change,
processing rows or already publishing the index.

VibeDB records work such as schema changes, materialized view refreshes,
PostgreSQL imports and gateway backups as jobs. The request that started
the work normally waits for it. You can inspect progress from another
session with the same identity.

## Find the job

This function accepts an embedded, gateway or native remote session.
Pass it an idle session. Use the job ID to track a specific attempt,
since two jobs can have the same operation and table.

```go
func showJobs(ctx context.Context, db vibedb.DB) error {
	jobs, err := db.Jobs(ctx)
	if err != nil {
		return err
	}
	for _, j := range jobs {
		fmt.Println(j.ID, j.Operation, j.Table, j.State, j.Progress)
	}
	return nil
}
```

To try it, add the function to the [reservation example](../getting-started.md)
and call it after the table is created. Expect a completed schema change.
Progress counts work completed. For example, an import counts rows and a
backup counts groups. A zero value alone cannot tell you whether work
has stalled.

| Deployment | Where to look |
| --- | --- |
| `OpenMemory()` | Inspect the same session between operations. Opening a second private database creates a separate history. Use the operation context to cancel work in flight. |
| Local file | For concurrent observation, use two sessions from one [driver.Database](../../sql/driver/runtime.go) via `NewSession`. The catalog's job history survives close and reopen. |
| Cluster | Use a gateway in the same cluster. Visibility follows the authenticated owner. Backup operations require backup privileges. |
| Native TCP | Use `Jobs` and `CancelJob` on a connection to the relevant database. A second connection needs its own server session. |

History is bounded. Record the ID and outcome externally if you need an
audit trail. The [PostgreSQL guide](pgwire.md#cluster-schema-changes)
shows the equivalent `vibedb_jobs` query.

## Ask to stop

With the ID from the listing, call the following function on the observing
session. The Boolean reports whether the request was accepted.

```go
func requestStop(ctx context.Context, db vibedb.DB, id uint64) error {
	accepted, err := db.CancelJob(ctx, id)
	if err != nil {
		return err
	}
	if !accepted {
		return fmt.Errorf("job %d did not accept cancellation", id)
	}
	return nil
}
```

Read the job again before deciding what to do next.

| State | What to do |
| --- | --- |
| `queued`, `running` | You can request cancellation. Publication may win the race. |
| `cancelling`, `recovering_cancel` | Wait for cleanup. |
| `committing` | Wait for the result. The change has crossed its cancellation boundary. |
| `resume_pending`, `recovering`, `cleaning` | Check [coordinator recovery](pgwire.md#coordinator-failure) before submitting more work. |
| `cancelled`, `failed` | Check the original error and any work already committed before retrying. |
| `succeeded` | Verify the result. If the operation belongs to an explicit transaction, that transaction still needs to commit. |
| `unknown` or no visible record | Inspect the target catalog, imported keys or backup status. Losing the response does not prove that the operation failed. |

**Cancellation cannot undo an earlier commit.** A cancelled private index
build can discard its unpublished data. A chunked import may have committed
earlier chunks. A backup can leave staged files. Check the
[operation-specific boundaries](pgwire.md#cluster-schema-changes) before
retrying or deleting anything.

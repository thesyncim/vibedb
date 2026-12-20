# Track a job and cancel it safely

[Documentation](../README.md) / [API guides](README.md) · [Schema changes](../operations/schema-rollouts.md) · [PostgreSQL clients](pgwire.md#cluster-schema-changes)

An index build is taking longer than expected. Before starting another
build, find the first one. It might be waiting behind another change,
processing rows or already publishing the index.

VibeDB records work such as schema changes, materialized view refreshes,
PostgreSQL imports and gateway backups as jobs. The request that started
the work normally waits for it. You can inspect progress from another
session with the same identity.

## During local promotion

Finish or cancel active jobs before taking the promotion image. If the
job directory changes while the final image is being persisted, the
publisher must retry with a current image. Once the source retires,
open a session on the destination to inspect or cancel jobs. Sessions
on the old source can no longer change its job directory.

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

Call it after creating a table and an index. Each line is the job ID,
the operation, the table, the state and the progress. The IDs differ
on every run.

```text
1407909606091049389 CREATE TABLE trains succeeded 0
3665599524270145583 CREATE INDEX trains succeeded 0
```

A memory session and a file session print the same two records. The
file session prints them again after the catalog is closed and reopened.

Progress counts work completed. For example, an import counts rows and a
backup counts groups. A zero value alone cannot tell you whether work
has stalled.

| Deployment | Where to look |
| --- | --- |
| `OpenMemory()` | Inspect the same session between operations. Opening a second private database creates a separate history. Use the operation context to cancel work in flight. |
| Local file | For concurrent observation, use two sessions from one [driver.Database](../../sql/driver/runtime.go) via `NewSession`. The catalog's job history survives close and reopen. |
| Cluster | Use a gateway in the same cluster. Visibility follows the authenticated owner. Backup operations require backup privileges. |
| Native TCP | Use `Jobs` and `CancelJob` on a connection to that database. A second connection needs its own server session. |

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

A finished job and an unknown ID both return `false` with no error, so
the function above reports `job 424242 did not accept cancellation`.
Read the job again before deciding what to do next.

| State | What to do |
| --- | --- |
| `queued`, `running` | You can request cancellation. Publication may win the race. |
| `cancelling`, `recovering_cancel` | Wait for cleanup. |
| `committing` | Wait for the result. The change has crossed its cancellation boundary. |
| `resume_pending`, `recovering`, `cleaning` | Check [coordinator recovery](pgwire.md#coordinator-failure) before submitting more work. |
| `cancelled`, `failed` | Check the original error and any work already committed before retrying. |
| `interrupted` | Recovery found the job abandoned before its commit step and closed it. Check the target, then submit the work again. |
| `succeeded` | Verify the result. If the operation belongs to an explicit transaction, that transaction still needs to commit. |
| `unknown` or no visible record | Inspect the target catalog, imported keys or backup status. Losing the response does not prove that the operation failed. |

Each recovery claim has its own attempt number, even if the same
coordinator retries cleanup. A stale worker cannot report progress or
consume a checkpoint after recovery takes ownership. A heartbeat may
renew a live claim without changing its attempt number.

**Cancellation cannot undo an earlier commit.** A cancelled private index
build can discard its unpublished data. A chunked import may have committed
earlier chunks. A backup can leave staged files. Check the
[operation-specific boundaries](pgwire.md#cluster-schema-changes) before
retrying or deleting anything.

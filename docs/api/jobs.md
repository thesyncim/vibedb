# Track a job and cancel it safely

[Documentation](../README.md) / [API guides](README.md) · [Schema changes](../operations/schema-rollouts.md) · [PostgreSQL clients](pgwire.md#cluster-schema-changes)

VibeDB records long-running and administrative operations—including schema changes, materialized view refreshes, PostgreSQL imports, and gateway backups—in a job directory. Although the initiating request normally waits synchronously for completion, another session operating under the same identity can list jobs to observe progress or request cancellation without starting a duplicate operation.

## During local promotion

Complete or cancel all active jobs before capturing a local promotion image. If the job directory changes while the final image is being persisted, the publisher must retry with an updated image. After the source retires, open a session on the destination to inspect or cancel jobs; sessions attached to the retired source can no longer modify its job directory.

## Find the job

The helper below accepts an idle embedded, gateway, or native remote session and lists its visible job records. Track specific attempts by job ID, because multiple jobs can share the same operation name and target table.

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

Invoking `showJobs` after creating a table and an index prints one line per record containing the job ID, operation, table name, state, and progress counter. Job IDs vary across runs.

```text
1407909606091049389 CREATE TABLE trains succeeded 0
3665599524270145583 CREATE INDEX trains succeeded 0
```

Memory and file sessions emit the same two records, and a file session retains them across close and reopen. The `Progress` field counts completed work units—for example, rows for an import or Raft groups for a backup—so a value of zero does not by itself indicate that a job has stalled.

| Deployment | Where to look |
| --- | --- |
| `OpenMemory()` | Inspect the same session between operations. Opening a second private database creates a separate history. Use the operation context to cancel work in flight. |
| Local file | For concurrent observation, use two sessions from one [driver.Database](../../sql/driver/runtime.go) via `NewSession`. The catalog's job history survives close and reopen. |
| Cluster | Use a gateway in the same cluster. Visibility follows the authenticated owner. Backup operations require backup privileges. |
| Native TCP | Use `Jobs` and `CancelJob` on a connection to that database. A second connection needs its own server session. |

Job history is bounded, so persist job IDs and outcomes externally when a durable audit trail is required. The [PostgreSQL guide](pgwire.md#cluster-schema-changes) shows the equivalent `vibedb_jobs` query.

## Ask to stop

Pass the target job ID to `CancelJob` from an observing session. The returned Boolean indicates whether the cancellation request was accepted.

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

Both already-finished jobs and unknown IDs return `false` with a `nil` error, causing the helper above to return `job 424242 did not accept cancellation`. Re-read the job record before deciding whether to wait or retry.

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

Each recovery claim increments a distinct attempt number even when the same coordinator retries cleanup, preventing a stale worker from reporting progress or consuming a checkpoint after recovery takes ownership. Heartbeats renew a live claim without changing its attempt number.

**Cancellation cannot undo an earlier commit.** A cancelled private index build can discard its unpublished data, whereas a chunked import may have committed earlier chunks and a backup may leave staged files behind. Review the [operation-specific boundaries](pgwire.md#cluster-schema-changes) before retrying or deleting artifacts.

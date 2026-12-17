package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// DirectCommitLookup is an optional trusted local applied-state lookup. The
// command is borrowed. Only an exact positive witness can settle a retry.
type DirectCommitLookup func(context.Context, replication.CommandView, [32]byte) (int64, bool)

func (e *DurableSQLRequestExecutor) localDirectCommit(ctx context.Context, request ReplicatedDirectMutation) (ReplicatedDirectMutationResult, bool) {
	if e.localCommit == nil || ctx.Err() != nil {
		return ReplicatedDirectMutationResult{}, false
	}
	ws := directMutationWorkspacePool.Get().(*directMutationPoolWorkspace)
	defer directMutationWorkspacePool.Put(ws)
	cmd, control, err := appendReplicatedDirectMutationCommandPrepared(ws.cmdBuf[:0], &ws.encode, request)
	if cap(cmd) <= directMutationMaxPoolCommandBytes {
		ws.cmdBuf = cmd[:0]
	}
	if err != nil {
		return ReplicatedDirectMutationResult{}, false
	}
	view, err := replication.OpenCommand(cmd)
	if err != nil {
		return ReplicatedDirectMutationResult{}, false
	}
	rows, ok := e.localCommit(ctx, view, request.Target.Route.Command.RelationManifestDigest)
	if !ok || rows < 0 {
		return ReplicatedDirectMutationResult{}, false
	}
	return ReplicatedDirectMutationResult{ID: control.ID, Committed: true, ResultCode: replicatedstate.ResultApplied, AffectedRows: rows, Duplicate: true}, true
}

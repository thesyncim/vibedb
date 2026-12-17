package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

// DirectCommitLookup is an optional trusted receipt lookup. A zero endpoint
// requests a local lookup. A nonzero endpoint selects a certified child. The
// command is borrowed. Only an exact positive witness can settle a retry.
type DirectCommitLookup func(context.Context, replication.CommandView, [32]byte, ReplicatedEndpoint) (int64, bool)

func (e *DurableSQLRequestExecutor) directCommitReceipt(ctx context.Context, request ReplicatedDirectMutation, split *Snapshot) (ReplicatedDirectMutationResult, bool) {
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
	manifest := request.Target.Route.Command.RelationManifestDigest
	rows, ok := e.localCommit(ctx, view, manifest, ReplicatedEndpoint{})
	if !ok && split != nil {
		// Consecutive splits may share voters. Keep a small fixed duplicate
		// filter, then rely on the request deadline for a large topology.
		var seen [12][16]byte
		n := 0
		split.visitDirectChildren(request.Target.Route, func(peer ReplicatedEndpoint) bool {
			if ctx.Err() != nil {
				return true
			}
			for _, id := range seen[:n] {
				if id == peer.Node {
					return false
				}
			}
			if n < len(seen) {
				seen[n] = peer.Node
				n++
			}
			rows, ok = e.localCommit(ctx, view, manifest, peer)
			return ok
		})
	}
	if !ok || rows < 0 {
		return ReplicatedDirectMutationResult{}, false
	}
	return ReplicatedDirectMutationResult{ID: control.ID, Committed: true, ResultCode: replicatedstate.ResultApplied, AffectedRows: rows, Duplicate: true}, true
}

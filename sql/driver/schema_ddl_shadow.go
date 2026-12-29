//go:build !norepl

package driver

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemaddl"
)

// ReplicatedSchemaDDLShadow is a mutable, non-serving build receipt, not a
// rollout certificate. Snapshot is the copied source cut; Cursor includes all
// durably replayed entries. Neither permits activation or bypasses a read/write
// fence. In particular a caught-up receipt can become stale immediately.
type ReplicatedSchemaDDLShadow = schemaddl.Shadow

type schemaDDLShadowRecord = schemaddl.ShadowRecord

const schemaDDLShadowName = schemaddl.ShadowFileName

var schemaDDLShadowDomain = schemaddl.ShadowDomain

// BuildReplicatedSchemaDDLShadow copies an immutable snapshot outside serving
// locks while capture retains intervening writes. It reserves private image
// identities durably before creating any files. An interrupted copy restarts
// at a fresh captured cut using only its own unprepared target names. A ready
// copy is reused across process replacement, not rescanned or recopied.
//
// CREATE/DROP INDEX copies all source relations. TRUNCATE builds empty images:
// source writes before its eventual cutover belong to the truncated generation
// and must not be resurrected by replay. The caller must still coordinate an
// exact, bounded cutover; this method never acquires a serving route gate.
func (a *ReplicatedApply) BuildReplicatedSchemaDDLShadow(ctx context.Context, operation [32]byte, text string, maxRecords, maxBytes uint64) (ReplicatedSchemaDDLShadow, error) {
	return schemaddl.BuildSchemaDDLShadow(a.schemaDDLHost(), ctx, operation, text, maxRecords, maxBytes)
}

func schemaDDLShadowPlan(text string, source [32]byte) [32]byte {
	return schemaddl.ShadowPlan(text, source)
}

func (a *ReplicatedApply) schemaDDLShadowSource() ([]byte, uint64, error) {
	return a.schemaDDLHost().ShadowSource()
}

func (a *ReplicatedApply) lockSchemaDDLShadow(ctx context.Context) (*os.Root, func(), error) {
	return schemaddl.LockShadow(a.schemaDDLHost(), ctx)
}

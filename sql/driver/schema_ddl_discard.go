//go:build !norepl

package driver

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver/schemacat"
)

const discardName = schemacat.DiscardName

type discardRecord = schemacat.DiscardRecord

func readDiscard(root *os.Root) (discardRecord, bool, error) {
	return schemacat.ReadDiscard(root, ErrReplicatedSchemaDDLConflict)
}

// DiscardReplicatedSchemaDDLShadow is valid only before finalization. A
// durable marker fences restart before any private storage is unlinked.
func (a *ReplicatedApply) DiscardReplicatedSchemaDDLShadow(ctx context.Context, op [32]byte) error {
	return schemacat.DiscardShadow(ctx, op, schemaCatDiscardHost{a: a})
}

func (a *ReplicatedApply) finishDiscardLocked(root *os.Root, d discardRecord) error {
	return schemacat.FinishDiscardLocked(root, d, schemaCatDiscardHost{a: a})
}

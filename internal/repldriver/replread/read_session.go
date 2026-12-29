package replread

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// AsOfUndoMutation captures one historical overlay mutation reconstructed from
// an AsOfReadCut undo window.
type AsOfUndoMutation struct {
	Key     []byte
	Before  []byte
	Remove  bool
	Existed bool
}

// OverlayAsOfUndo walks cut's undo entries above cut.Timestamp() for relation
// id and invokes apply for every row whose presence or image differs from the
// base snapshot.
func OverlayAsOfUndo(
	cut *replicatedstate.AsOfReadCut,
	id replication.RelationID,
	snapshot *durable.Snapshot,
	columnar bool,
	hasColumnarKey func(*durable.Snapshot, []byte) (bool, error),
	apply func(m AsOfUndoMutation) error,
) error {
	return cut.ForEachUndoAbove(id, func(key, before []byte, existedAtT bool) error {
		if !cut.OwnsKey(id, key) {
			return nil
		}
		var currentlyExists bool
		var checkErr error
		if columnar {
			currentlyExists, checkErr = hasColumnarKey(snapshot, key)
		} else {
			currentlyExists, checkErr = snapshot.ContainsKey(key)
		}
		if checkErr != nil {
			return checkErr
		}
		if !currentlyExists && !existedAtT {
			return nil
		}
		if !existedAtT {
			return apply(AsOfUndoMutation{Key: key, Remove: true, Existed: true})
		}
		return apply(AsOfUndoMutation{
			Key:     key,
			Before:  bytes.Clone(before),
			Remove:  false,
			Existed: currentlyExists,
		})
	})
}

// CheckReadSessionSelectOnly verifies that a prepared statement is a SELECT.
func CheckReadSessionSelectOnly(isSelect bool, closeFn func() error, readOnlyErr error) error {
	if isSelect {
		return nil
	}
	if err := closeFn(); err != nil {
		return err
	}
	return readOnlyErr
}

package durable

import (
	"context"
	"errors"
	"path/filepath"
)

// WithImageCut holds the transaction decision log, table writers and
// publication gates in commit order while stage copies a private image.
// The caller owns the catalog and supplies every materialized table once.
// stage must never call back into the tables.
func (l *TxnLog) WithImageCut(ctx context.Context, tables []*Table, stage func(marker string) error) error {
	if l == nil || stage == nil {
		return ErrTxnTable
	}
	l.commitMu.Lock()
	defer l.commitMu.Unlock()
	if l.poison != nil {
		return errors.Join(ErrTxnLogPoisoned, l.poison)
	}
	if l.root == nil || l.checkpointGroup != nil || l.checkpointGroupRetired {
		return ErrTxnTable
	}
	for _, t := range tables {
		if t == nil {
			return ErrTxnTable
		}
	}
	sortTableSnapshotOrder(tables)
	for i, t := range tables {
		if i > 0 && t == tables[i-1] {
			return ErrTxnTable
		}
	}
	hold, err := seizeSnapshotCutContext(ctx, tables)
	if err != nil {
		return err
	}
	defer hold.release()
	return stage(filepath.Join(l.dir, txnMarkerFilename))
}

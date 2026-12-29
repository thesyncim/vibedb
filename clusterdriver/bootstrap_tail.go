package clusterdriver

import (
	"errors"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/pkg/storeio"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// BootstrapTail owns a never-served member under the promotion supervisor's
// exclusive lock. Close every handle before changing the job to active.
type BootstrapTail struct {
	scratch replapply.BootstrapScratch
	db      *Database
	apply   *ReplicatedApply
}

func OpenBootstrapTail(root, member, table string) (*BootstrapTail, error) {
	var base ReplicatedShardStoreIdentity
	_, replID, snap, e := replapply.ReadBootstrapTailFiles(
		root, member, table, ErrReplicatedApplyMismatch,
		func(raw []byte) (string, uint16, error) {
			if err := base.UnmarshalJSON(raw); err != nil {
				return "", 0, err
			}
			return base.UserTable, base.RelationCount, nil
		},
		func(raw []byte) (replapply.ApplyIdentity, error) {
			var id ReplicatedApplyIdentity
			if err := id.UnmarshalJSON(raw); err != nil {
				return replapply.ApplyIdentity{}, err
			}
			return toReplApplyIdentity(id), nil
		},
	)
	if e != nil {
		return nil, e
	}
	id := fromReplApplyIdentity(replID)
	db, e := OpenReplicatedShardStoreWithApply(filepath.Join(member, "member.vdb"), base, id)
	if e != nil {
		return nil, e
	}
	apply, actual, e := db.OpenReplicatedApply(base, snap, ReplicatedApplyOptions{
		MaxSessions: id.MaxSessions, RetryWindow: id.RetryWindow, WALBacked: true, TxnLimits: id.TxnLimits, Placement: id.Placement,
		RequestLedgerCapacityBytes: id.RequestLedgerCapacityBytes, RequestLedgerCleanupReserveBytes: id.RequestLedgerCleanupReserveBytes,
		RequestLedgerRangeStart: id.RequestLedgerRangeStart, RequestLedgerRangeEnd: id.RequestLedgerRangeEnd, RequestLedgerRangeIdentity: id.RequestLedgerRangeIdentity,
	})
	if e != nil {
		return nil, errors.Join(e, db.Close())
	}
	t := &BootstrapTail{db: db, apply: apply}
	if !actual.Equal(id) || apply.Applied() != 1 {
		return nil, errors.Join(ErrReplicatedApplyMismatch, t.Close())
	}
	return t, nil
}

func (t *BootstrapTail) Apply(rows []storeio.RecoveryBatchEntry) (uint64, [32]byte, error) {
	if t.apply.closed {
		return 0, [32]byte{}, driver.ErrDatabaseClosed
	}
	return t.apply.machine.AdvanceBootstrap(rows, &t.scratch)
}

func (t *BootstrapTail) Close() error { return errors.Join(t.apply.Close(), t.db.Close()) }

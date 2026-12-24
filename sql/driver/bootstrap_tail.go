//go:build !norepl

package driver

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/storeio"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// BootstrapTail owns a never-served member under the promotion supervisor's
// exclusive lock. Close every handle before changing the job to active.
type BootstrapTail struct {
	scratch replicatedstate.BootstrapScratch
	db      *Database
	apply   *ReplicatedApply
}

func OpenBootstrapTail(root, member, table string) (*BootstrapTail, error) {
	j, e := dbimage.ReadJob(root)
	if e != nil || j.Phase != "prepared" || j.RaftTail || j.Online == "" || !strings.HasPrefix(filepath.Clean(member), root+string(filepath.Separator)) {
		return nil, errors.Join(e, ErrReplicatedApplyMismatch)
	}
	read := func(name string) ([]byte, error) { return dbimage.ReadFile(filepath.Join(member, name), 1<<20) }
	var base ReplicatedShardStoreIdentity
	var id ReplicatedApplyIdentity
	raw, e := read("sql-identity.vibejson")
	if e != nil {
		return nil, e
	}
	if e = base.UnmarshalJSON(raw); e != nil || base.UserTable != table || base.RelationCount != 1 {
		return nil, errors.Join(e, ErrReplicatedApplyMismatch)
	}
	raw, e = read("apply-identity.vibejson")
	if e != nil {
		return nil, e
	}
	if e = id.UnmarshalJSON(raw); e != nil {
		return nil, e
	}
	raw, e = read("node-bootstrap.pb")
	if e != nil || len(raw) > replicatedstate.MaxStaticBootstrapEnvelopeBytes {
		return nil, errors.Join(e, ErrReplicatedApplyMismatch)
	}
	var snap pb.Snapshot
	if e = proto.Unmarshal(raw, &snap); e != nil {
		return nil, e
	}
	db, e := OpenReplicatedShardStoreWithApply(filepath.Join(member, "member.vdb"), base, id)
	if e != nil {
		return nil, e
	}
	apply, actual, e := db.OpenReplicatedApply(base, &snap, ReplicatedApplyOptions{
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
		return 0, [32]byte{}, ErrDatabaseClosed
	}
	return t.apply.machine.AdvanceBootstrap(rows, &t.scratch)
}

func (t *BootstrapTail) Close() error { return errors.Join(t.apply.Close(), t.db.Close()) }

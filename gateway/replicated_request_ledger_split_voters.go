package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
)

// RequestLedgerSplitVoters provisions the six catalog-enrolled members under
// the workspace. Each member has its own persistent WAL key. Attach installs
// the started runtimes in their authenticated hosts in catalog voter order.
// On success the host owns their lifetime. On error it must attach none.
// Retain this value across retries while the attached runtimes are live.
type RequestLedgerSplitVoters struct {
	Keys                               [2][ServingReplicaCount]raftstore.Key
	WAL                                raftstore.Options
	CapacityBytes, CleanupReserveBytes uint64
	Attach                             func(context.Context, [2][ServingReplicaCount]RequestLedgerVoter) error
	attached                           bool
	roots                              RequestLedgerSplitRoots
}

// RequestLedgerVoter pairs an adopted runtime with its query source.
type RequestLedgerVoter struct {
	Runtime *raftmember.Runtime
	Reads   *clusterdriver.ReplicatedApply
}

type ledgerPrivateVoter struct {
	wal     *raftstore.Store
	db      *driver.Database
	apply   *clusterdriver.ReplicatedApply
	machine *replicatedstate.Machine
	runtime *raftmember.Runtime
}

func (v *ledgerPrivateVoter) close() error {
	if v.runtime != nil {
		return v.runtime.Close()
	}
	var err error
	if v.apply != nil {
		err = v.apply.Close()
	}
	if v.db != nil {
		err = errors.Join(err, v.db.Close())
	}
	if v.wal != nil {
		err = errors.Join(err, v.wal.Close())
	}
	return err
}

type ledgerVoterIdentity struct {
	SQL   clusterdriver.ReplicatedShardStoreIdentity
	Apply clusterdriver.ReplicatedApplyIdentity
}

// Bind both randomly allocated SQL storage identities to the exact authenticated
// workspace. Reopening must never silently bless a replacement SQL root.
func ledgerVoterMAC(raw []byte, key [32]byte) []byte {
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte("vibedb/ledger-split/member/v1\x00"))
	mac.Write(raw)
	return mac.Sum(nil)
}

func saveLedgerVoter(dir string, id ledgerVoterIdentity, key [32]byte) error {
	raw, err := vibejson.Marshal(&id)
	if err != nil {
		return err
	}
	raw = append(raw, ledgerVoterMAC(raw, key)...)
	f, err := os.OpenFile(filepath.Join(dir, "identity"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	return errors.Join(err, f.Sync(), f.Close())
}

func readLedgerVoter(dir string, key [32]byte) (ledgerVoterIdentity, error) {
	var id ledgerVoterIdentity
	path := filepath.Join(dir, "identity")
	st, err := os.Lstat(path)
	if err != nil {
		return id, err
	}
	if !st.Mode().IsRegular() || st.Size() > 1<<20 || st.Size() <= sha256.Size {
		return id, ErrReplicatedCatalog
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return id, err
	}
	n := len(raw) - sha256.Size
	if n <= 0 || !hmac.Equal(raw[n:], ledgerVoterMAC(raw[:n], key)) {
		return id, ErrReplicatedCatalog
	}
	err = vibejson.Unmarshal(raw[:n], &id)
	return id, err
}

func (v *RequestLedgerSplitVoters) openMember(ctx context.Context, dir string, route ReplicatedRoute, member int, b replicatedstate.Binding, child replicatedstate.RequestLedgerRange, key raftstore.Key, secret [32]byte, create bool, out *ledgerPrivateVoter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	endpoint := route.Replicas[member]
	id := raftstore.Identity{Distribution: b.Distribution, Shard: b.Shard, AllocationGeneration: b.AllocationGeneration, MemberID: endpoint.Member, ClusterID: b.ClusterID, ClusterIncarnation: b.ClusterIncarnation, ShardIncarnation: b.ShardIncarnation, GroupID: b.GroupID, StoreID: endpoint.StoreID}
	authority := clusterdriver.ReplicatedAuthorityProfile{ActivePolicyGeneration: b.ActivePolicyGeneration, ProtectionEpoch: b.ProtectionEpoch, OwnershipEpoch: b.OwnershipEpoch, SchemaGeneration: b.SchemaGeneration, RoutingVersion: b.RoutingVersion, RouteGeneration: b.RouteGeneration}
	walPath, dbPath := filepath.Join(dir, "member.wal"), filepath.Join(dir, "member.vdb")
	var stored ledgerVoterIdentity
	var err error
	if create {
		var roster [ServingReplicaCount]uint64
		for i, r := range route.Replicas {
			roster[i] = r.Member
		}
		index, term := uint64(1), uint64(1)
		snap := &pb.Snapshot{Data: []byte("vibedb-rf3-bootstrap"), Metadata: &pb.SnapshotMetadata{Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: roster[:]}}}
		out.wal, err = raftstore.Create(walPath, id, key, raftstore.Bootstrap{TopologyRecoveryEpoch: b.TopologyRecoveryEpoch, Snapshot: snap}, v.WAL)
		if err != nil {
			return err
		}
		out.db, err = clusterdriver.InitializeShardStore(dbPath, clusterdriver.ShardStoreBinding{Distribution: route.Distribution, Shard: route.Shard, AllocationGeneration: distribution.ShardAllocationGeneration(b.AllocationGeneration)})
		if err != nil {
			return err
		}
		sess, err := out.db.NewSession(ctx)
		if err != nil {
			return err
		}
		stmt, err := sess.Prepare(ctx, "CREATE TABLE request_ledger (PRIMARY KEY (id))")
		if err == nil {
			_, err = stmt.Exec(ctx, nil)
			err = errors.Join(err, stmt.Close())
		}
		if err = errors.Join(err, sess.Close()); err != nil {
			return err
		}
		stored.SQL, err = raftmember.BindPreparedSQL(out.wal, out.db, authority, "request_ledger")
		if err != nil {
			return err
		}
	} else {
		stored, err = readLedgerVoter(dir, secret)
		if err != nil {
			return err
		}
		out.wal, err = raftstore.Open(walPath, id, b.TopologyRecoveryEpoch, key, v.WAL)
		if err != nil {
			return err
		}
		binding, err := raftmember.BindingFromWAL(out.wal, authority)
		if err != nil || binding != stored.SQL.Binding {
			return errors.Join(err, ErrReplicatedCatalogConflict)
		}
		out.db, err = clusterdriver.OpenReplicatedShardStoreWithApply(dbPath, stored.SQL, stored.Apply)
		if err != nil {
			return err
		}
	}
	snap, err := out.wal.Snapshot()
	if err != nil {
		return err
	}
	snap, err = replicatedstate.StaticBootstrapForSnapshot(snap)
	if err != nil {
		return err
	}
	opts := clusterdriver.ReplicatedApplyOptions{
		MaxSessions: 128, RetryWindow: 8, WALBacked: true,
		TxnLimits:                  durable.TxnLimits{MaxTables: 16, MaxDocuments: 4096, MaxBytes: 384 << 20},
		Placement:                  clusterdriver.ReplicatedPlacementProfile{Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"}, TupleVersion: distribution.CurrentTupleVersion, MapperVersion: distribution.NativeMapperVersion, Range: b.OwnedRange},
		RequestLedgerCapacityBytes: v.CapacityBytes, RequestLedgerCleanupReserveBytes: v.CleanupReserveBytes,
		RequestLedgerRangeIdentity: child.Identity, RequestLedgerRangeStart: child.Start, RequestLedgerRangeEnd: child.End,
	}
	var actual clusterdriver.ReplicatedApplyIdentity
	out.apply, actual, out.machine, err = out.db.OpenPrivateLedgerSplitApply(stored.SQL, snap, opts, child)
	if err != nil {
		return err
	}
	if create {
		if _, err = out.apply.InstallSnapshot(snap); err != nil {
			return err
		}
		stored.Apply = actual
		return saveLedgerVoter(dir, stored, secret)
	}
	if !actual.Equal(stored.Apply) {
		return ErrReplicatedCatalogConflict
	}
	return nil
}

// Publish a newly initialized directory only after all of its durable names
// exist. Reopen through the exact restart path before staging any rows.
func (v *RequestLedgerSplitVoters) provision(ctx context.Context, c *RequestLedgerSplitController, side, i int, r DurableRequestLedgerRange, frozen bool, out *ledgerPrivateVoter) error {
	b := c.Journal.Left
	if side == 1 {
		b = c.Journal.Right
	}
	key := v.Keys[side][i]
	parent := c.Workspace.Directory
	dir := filepath.Join(parent, fmt.Sprintf("voter-%d-%d", side, i))
	st, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		// Once frozen, any missing member may already have voted. Never
		// recreate that identity with an empty vote and term.
		if frozen {
			return ErrReplicatedCatalogConflict
		}
		tmp, err := os.MkdirTemp(parent, ".voter-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		var fresh ledgerPrivateVoter
		err = v.openMember(ctx, tmp, r.Route, i, b, ledgerStateRange(r), key, c.Workspace.Key, true, &fresh)
		if err = errors.Join(err, fresh.close()); err != nil {
			return err
		}
		if err = fsyncDir(tmp); err != nil {
			return err
		}
		if err = os.Rename(tmp, dir); err != nil {
			return err
		}
		if err = fsyncDir(parent); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !st.IsDir() {
		return ErrReplicatedCatalog
	}
	if err = v.openMember(ctx, dir, r.Route, i, b, ledgerStateRange(r), key, c.Workspace.Key, false, out); err != nil {
		return err
	}
	digest, err := out.machine.RelationManifestDigest()
	if errors.Is(err, replicatedstate.ErrLedgerImportPending) {
		return nil
	}
	if err != nil || digest != r.Route.Command.RelationManifestDigest {
		return errors.Join(err, ErrReplicatedCatalogConflict)
	}
	return nil
}

func (v *RequestLedgerSplitVoters) run(ctx context.Context, c *RequestLedgerSplitController, t ledgerTransfer, obs ReplicatedRouteGateReadResult, frozen bool) (err error) {
	if err = c.guard.check(ctx); err != nil {
		return err
	}
	if v.attached {
		if !frozen {
			return ErrReplicatedCatalogConflict
		}
		if err = t.verifyRoots(c.Plan, &v.roots); err != nil {
			return err
		}
		return c.publishSplitRoots(ctx, &v.roots)
	}
	if v.Attach == nil || v.CapacityBytes == 0 || v.CleanupReserveBytes >= v.CapacityBytes {
		return ErrReplicatedCatalog
	}
	var members [2][ServingReplicaCount]ledgerPrivateVoter
	defer func() {
		if !v.attached {
			for i := range members {
				for n := range members[i] {
					err = errors.Join(err, members[i][n].close())
				}
			}
		}
	}()
	for side, r := range [...]*DurableRequestLedgerRange{&c.Plan.Left, &c.Plan.Right} {
		for i := range members[side] {
			if err = c.guard.check(ctx); err != nil {
				return err
			}
			slot := &members[side][i]
			if err = v.provision(ctx, c, side, i, *r, frozen, slot); err != nil {
				return fmt.Errorf("provision ledger side %d voter %d: %w", side, i, err)
			}
			// A pending import has already passed initial preflight. It
			// blocks ordinary reads until bootstrap verifies and releases it.
			// Adoption rechecks capacity after release.
			if err = raftmember.ValidateImmutableBaseApplyCapacity(slot.wal, slot.apply); err != nil && !errors.Is(err, replicatedstate.ErrLedgerImportPending) {
				return err
			}
			current, planned := slot.wal.CurrentIncarnation(), r.Route.Replicas[i].NodeIncarnation
			if current != planned && current+1 != planned {
				return ErrReplicatedCatalogConflict
			}
			c.Successors[side][i] = slot.machine
		}
	}
	c.StartSuccessors = func(ctx context.Context, proofs *RequestLedgerSplitRoots) error {
		var ready [2][ServingReplicaCount]RequestLedgerVoter
		for side, r := range [...]*DurableRequestLedgerRange{&c.Plan.Left, &c.Plan.Right} {
			for i := range members[side] {
				if err := c.guard.check(ctx); err != nil {
					return err
				}
				slot := &members[side][i]
				digest, err := slot.machine.RelationManifestDigest()
				if err != nil || digest != r.Route.Command.RelationManifestDigest {
					return errors.Join(err, ErrReplicatedCatalogConflict)
				}
				runtime, err := raftmember.AdoptPipelinedStagedRuntime(slot.wal, slot.db, slot.apply, r.Route.Replicas[i].NodeIncarnation)
				if err != nil {
					return err
				}
				slot.runtime = runtime
				ready[side][i] = RequestLedgerVoter{Runtime: runtime, Reads: slot.apply}
			}
		}
		if err := c.guard.check(ctx); err != nil {
			return err
		}
		if err := v.Attach(ctx, ready); err != nil {
			return err
		}
		v.attached = true
		v.roots = *proofs
		return nil
	}
	return c.transfer(ctx, t, obs, frozen)
}

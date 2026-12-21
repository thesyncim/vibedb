package gateway

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestLiveRF3CrashRestart2PCRecovery(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx := context.Background()
	authCtx, err := serviceauthz.WithAuthority(ctx, h.userAuth)
	if err != nil {
		t.Fatal(err)
	}

	// Seed baseline rows on shard "right" so we can verify both committed update
	// and aborted update preserve exact durable data on the RF3 shards.
	seedSess := openSQLDiagnosticWireSession(t, h.server)
	wireRequireOK(t, seedSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.rightKey)), 'I')
	wireRequireOK(t, seedSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.rightKey2)), 'I')

	journalPath := filepath.Join(t.TempDir(), "gateway.txn-decisions")
	salt := [16]byte{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 1, 2, 3, 4, 5, 6, 7, 8}

	// --- Gateway A: stage 2PC intents on both live RF3 shards and crash before resolving ---
	journalA, err := distributedtxn.OpenJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenJournal A: %v", err)
	}
	storeA, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           h.holder,
		Executor:          h.replicated,
		Authority:         h.userAuth,
		RecoveryAuthority: h.internalAuth,
		InstanceSalt:      salt,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore A: %v", err)
	}

	clkA := hlc.NewClock(nil, 50*time.Millisecond)
	participants := []uint64{h.leftGroup, h.rightGroup}
	slices.Sort(participants)

	// Txn 1 (Committed before crash): insert leftKey=777, update rightKey=150 across both RF3 shards.
	readTS1 := clkA.Now()
	commitTS1 := readTS1.Next()
	const txnCommittedID uint64 = 1
	if err := journalA.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID:        txnCommittedID,
		Status:       distributedtxn.TxnDecisionPending,
		CommitTS:     commitTS1,
		Participants: participants,
	}); err != nil {
		t.Fatalf("PutDecision(1, PENDING): %v", err)
	}
	if err := storeA.StageIntents(authCtx, h.leftGroup, txnCommittedID, readTS1, commitTS1, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.leftKey),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":777}`, h.leftKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(1, left): %v", err)
	}
	if err := storeA.StageIntents(authCtx, h.rightGroup, txnCommittedID, readTS1, commitTS1, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.rightKey),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":150}`, h.rightKey)),
	}}); err != nil {
		t.Fatalf("StageIntents(1, right): %v", err)
	}
	// Persist COMMITTED durably, then CRASH before ResolveIntent!
	if err := journalA.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID:        txnCommittedID,
		Status:       distributedtxn.TxnDecisionCommitted,
		CommitTS:     commitTS1,
		Participants: participants,
	}); err != nil {
		t.Fatalf("PutDecision(1, COMMITTED): %v", err)
	}

	// Txn 2 (Prepared / in-doubt before crash): insert leftKey2=999, update rightKey2=250.
	readTS2 := clkA.Now()
	commitTS2 := readTS2.Next()
	const txnInDoubtID uint64 = 2
	if err := journalA.PutDecision(ctx, distributedtxn.DecisionRecord{
		TxnID:        txnInDoubtID,
		Status:       distributedtxn.TxnDecisionPending,
		CommitTS:     commitTS2,
		Participants: participants,
	}); err != nil {
		t.Fatalf("PutDecision(2, PENDING): %v", err)
	}
	if err := storeA.StageIntents(authCtx, h.leftGroup, txnInDoubtID, readTS2, commitTS2, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.leftKey2),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":999}`, h.leftKey2)),
	}}); err != nil {
		t.Fatalf("StageIntents(2, left): %v", err)
	}
	if err := storeA.StageIntents(authCtx, h.rightGroup, txnInDoubtID, readTS2, commitTS2, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   EncodeDistributedKey("messages", h.rightKey2),
		Value: []byte(fmt.Sprintf(`{"id":%q,"n":250}`, h.rightKey2)),
	}}); err != nil {
		t.Fatalf("StageIntents(2, right): %v", err)
	}

	// Verify both shards currently hold staged intents on Gateway A before crash.
	if got := storeA.PendingIntentCount(h.leftGroup); got != 2 {
		t.Fatalf("Gateway A left PendingIntentCount = %d, want 2", got)
	}
	if got := storeA.PendingIntentCount(h.rightGroup); got != 2 {
		t.Fatalf("Gateway A right PendingIntentCount = %d, want 2", got)
	}

	// Simulate Gateway A crash: close durable journal without resolving any intents.
	if err := journalA.Close(); err != nil {
		t.Fatalf("Close journal A: %v", err)
	}

	// --- Gateway B: restart on same durable journal + InstanceSalt, run Recover(ctx) ---
	journalB, err := distributedtxn.OpenJournal(journalPath)
	if err != nil {
		t.Fatalf("OpenJournal B: %v", err)
	}
	t.Cleanup(func() { _ = journalB.Close() })

	storeB, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           h.holder,
		Executor:          h.replicated,
		Authority:         h.userAuth,
		RecoveryAuthority: h.internalAuth,
		InstanceSalt:      salt,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore B: %v", err)
	}
	coordB, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 50*time.Millisecond),
		Decisions:    journalB,
		Participants: storeB,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator B: %v", err)
	}

	if err := coordB.Recover(ctx); err != nil {
		t.Fatalf("Gateway B Recover(ctx): %v", err)
	}

	// Journal must have zero unresolved decisions; txn 2 must be durably ABORTED.
	unresolved, err := journalB.ListUnresolvedDecisions(ctx)
	if err != nil {
		t.Fatalf("ListUnresolvedDecisions: %v", err)
	}
	if len(unresolved) != 0 {
		t.Fatalf("unresolved decisions after Recover = %d, want 0", len(unresolved))
	}
	rec2, found, err := journalB.GetDecision(ctx, txnInDoubtID)
	if err != nil || !found || rec2.Status != distributedtxn.TxnDecisionAborted {
		t.Fatalf("GetDecision(2) = (%+v, %v, %v), want ABORTED", rec2, found, err)
	}
	if got := storeB.PendingIntentCount(h.leftGroup); got != 0 {
		t.Fatalf("Gateway B left PendingIntentCount = %d, want 0", got)
	}
	if got := storeB.PendingIntentCount(h.rightGroup); got != 0 {
		t.Fatalf("Gateway B right PendingIntentCount = %d, want 0", got)
	}

	// Verify exact durable state across both RF3 shards via a fresh PGWire server on Gateway B.
	srvB, err := pgwire.NewServerWithBackend(
		&PostgreSQLBackend{
			Executor: h.executor,
			Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
				return h.userAuth, nil
			},
			DistributedTxn: coordB,
		},
		pgwire.Options{Auth: pgwire.Trust(), Database: "app"},
	)
	if err != nil {
		t.Fatalf("NewServerWithBackend B: %v", err)
	}
	t.Cleanup(func() { _ = srvB.Close() })

	sessB := openSQLDiagnosticWireSession(t, srvB)
	rows := wireRows(t, sessB.query(t, `SELECT id, n FROM messages ORDER BY id`))
	gotMap := make(map[string]string, len(rows))
	for _, row := range rows {
		if len(row) == 2 {
			gotMap[strings.Trim(row[0], `"`)] = row[1]
		}
	}
	if gotMap[h.leftKey] != "777" || gotMap[h.rightKey] != "150" {
		t.Fatalf("committed txn 1 rows = %v, want %s=777, %s=150", gotMap, h.leftKey, h.rightKey)
	}
	if _, exists := gotMap[h.leftKey2]; exists {
		t.Fatalf("aborted in-doubt txn 2 leaked %s into %v", h.leftKey2, gotMap)
	}
	if gotMap[h.rightKey2] != "200" {
		t.Fatalf("aborted in-doubt txn 2 modified %s: got %q, want 200", h.rightKey2, gotMap[h.rightKey2])
	}

	// Verify zero leaked intents on the RF3 shards AND nextTxnID seeding by running
	// a fresh multi-shard 2PC transaction touching all 4 keys on Gateway B.
	wireRequireOK(t, sessB.query(t, `BEGIN`), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`UPDATE messages SET n = 778 WHERE id = '%s'`, h.leftKey)), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 998)`, h.leftKey2)), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`UPDATE messages SET n = 151 WHERE id = '%s'`, h.rightKey)), 'T')
	wireRequireOK(t, sessB.query(t, fmt.Sprintf(`UPDATE messages SET n = 201 WHERE id = '%s'`, h.rightKey2)), 'T')
	wireRequireOK(t, sessB.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, sessB.query(t, `SELECT id, n FROM messages ORDER BY id`))
	finalMap := make(map[string]string, len(finalRows))
	for _, row := range finalRows {
		if len(row) == 2 {
			finalMap[strings.Trim(row[0], `"`)] = row[1]
		}
	}
	if finalMap[h.leftKey] != "778" || finalMap[h.leftKey2] != "998" ||
		finalMap[h.rightKey] != "151" || finalMap[h.rightKey2] != "201" {
		t.Fatalf("post-recovery 2PC final rows = %v", finalMap)
	}
}

func TestLiveRF3CatalogGenerationBumpDuring2PC(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx := context.Background()

	// Build a stale catalog snapshot (Generation 4, RouteGeneration 18) while
	// the live RF3 shards enforce RouteGeneration 19, forcing ReplicatedRefusalStaleFence
	// on the first 2PC RPC so maybeRefresh must bump the catalog generation mid-2PC.
	freshSnap := h.holder.Current()
	staleLeftDesc := h.left.descriptor
	staleLeftDesc.Command.RouteGeneration = 18
	staleRightDesc := h.right.descriptor
	staleRightDesc.Command.RouteGeneration = 18

	boundary := distribution.KeyspacePoint{0x80}
	leftRange := distribution.KeyRange{End: distribution.KeyspaceEnd{Point: boundary}}
	rightRange := distribution.KeyRange{Start: boundary, End: distribution.KeyspaceEnd{Max: true}}
	manifest, err := distribution.NewManifest("data", 17, []distribution.Shard{
		{
			ID: "left", AllocationGeneration: 1, Epoch: 11,
			Leaders: []distribution.EndpointID{"left-a", "left-b", "left-c"},
			Range:   leftRange,
		},
		{
			ID: "right", AllocationGeneration: 2, Epoch: 11,
			Leaders: []distribution.EndpointID{"right-a", "right-b", "right-c"},
			Range:   rightRange,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: "data", Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: []distribution.TablePlacement{{
			Table: "messages", Distribution: "data", Columns: []string{"/id"},
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := map[distribution.EndpointID]string{
		"left-a":          "127.0.0.1:17001",
		"left-b":          "127.0.0.1:17002",
		"left-c":          "127.0.0.1:17003",
		"left-native-a":   h.left.rpcAddrs[0],
		"left-native-b":   h.left.rpcAddrs[1],
		"left-native-c":   h.left.rpcAddrs[2],
		"left-control-a":  "127.0.0.1:17201",
		"left-control-b":  "127.0.0.1:17202",
		"left-control-c":  "127.0.0.1:17203",
		"right-a":         "127.0.0.1:18001",
		"right-b":         "127.0.0.1:18002",
		"right-c":         "127.0.0.1:18003",
		"right-native-a":  h.right.rpcAddrs[0],
		"right-native-b":  h.right.rpcAddrs[1],
		"right-native-c":  h.right.rpcAddrs[2],
		"right-control-a": "127.0.0.1:18201",
		"right-control-b": "127.0.0.1:18202",
		"right-control-c": "127.0.0.1:18203",
	}
	staleSnap, err := NewSnapshotWithReplicatedTableMetadata(
		cfg, endpoints, 4, nil, nil,
		[]ReplicatedShardDescriptor{staleLeftDesc, staleRightDesc},
		[]ReplicatedTableProfile{h.left.profile},
	)
	if err != nil {
		t.Fatalf("NewSnapshotWithReplicatedTableMetadata stale: %v", err)
	}

	staleHolder := NewCatalogHolder(staleSnap)
	var refreshCalls atomic.Int64
	refreshFn := func(_ context.Context, staleGen uint64) (*Snapshot, error) {
		refreshCalls.Add(1)
		if staleGen < freshSnap.Generation() {
			staleHolder.Publish(freshSnap)
			return freshSnap, nil
		}
		return staleHolder.Current(), nil
	}

	journal, err := distributedtxn.OpenJournal(filepath.Join(t.TempDir(), "gen-bump.txn-decisions"))
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() { _ = journal.Close() })

	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           staleHolder,
		Executor:          h.replicated,
		Refresh:           refreshFn,
		Authority:         h.userAuth,
		RecoveryAuthority: h.internalAuth,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore: %v", err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    journal,
		Participants: store,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	valLeft := []byte(fmt.Sprintf(`{"id":%q,"n":501}`, h.leftKey))
	valRight := []byte(fmt.Sprintf(`{"id":%q,"n":502}`, h.rightKey))
	if err := tx.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", h.leftKey), valLeft); err != nil {
		t.Fatalf("Put left: %v", err)
	}
	if err := tx.Put(ctx, h.rightGroup, EncodeDistributedKey("messages", h.rightKey), valRight); err != nil {
		t.Fatalf("Put right: %v", err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("2PC Commit across stale catalog generation failed: %v", err)
	}

	if got := refreshCalls.Load(); got == 0 {
		t.Fatalf("expected maybeRefresh to be invoked on ReplicatedRefusalStaleFence, got 0 calls")
	}
	if got := staleHolder.Current().Generation(); got != freshSnap.Generation() {
		t.Fatalf("catalog generation after 2PC = %d, want %d", got, freshSnap.Generation())
	}

	// Confirm both shards durably committed the data.
	rtx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin verify: %v", err)
	}
	gotLeft, okL, err := rtx.Read(ctx, h.leftGroup, EncodeDistributedKey("messages", h.leftKey))
	if err != nil || !okL || !bytes.Equal(gotLeft, valLeft) {
		t.Fatalf("Read left = (%q, %v, %v), want %q", gotLeft, okL, err, valLeft)
	}
	gotRight, okR, err := rtx.Read(ctx, h.rightGroup, EncodeDistributedKey("messages", h.rightKey))
	if err != nil || !okR || !bytes.Equal(gotRight, valRight) {
		t.Fatalf("Read right = (%q, %v, %v), want %q", gotRight, okR, err, valRight)
	}
	if _, err := rtx.Commit(ctx); err != nil {
		t.Fatalf("Commit verify: %v", err)
	}
}

func TestLiveRF3MVCCGCWithActiveSnapshotReaders(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx := context.Background()

	var wall atomic.Int64
	wall.Store(int64(10 * time.Second))
	maxOffset := 50 * time.Millisecond
	clock := hlc.NewClock(func() int64 { return wall.Load() }, maxOffset)

	journal, err := distributedtxn.OpenJournal(filepath.Join(t.TempDir(), "gc.txn-decisions"))
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	t.Cleanup(func() { _ = journal.Close() })

	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:           h.holder,
		Executor:          h.replicated,
		Authority:         h.userAuth,
		RecoveryAuthority: h.internalAuth,
	})
	if err != nil {
		t.Fatalf("NewReplicatedShardParticipantStore: %v", err)
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        clock,
		Decisions:    journal,
		Participants: store,
		Isolation:    distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatalf("NewInteractiveCoordinator: %v", err)
	}

	keyLeft := EncodeDistributedKey("messages", h.leftKey)
	keyRight := EncodeDistributedKey("messages", h.rightKey)
	v1L := []byte(fmt.Sprintf(`{"id":%q,"n":1}`, h.leftKey))
	v1R := []byte(fmt.Sprintf(`{"id":%q,"n":10}`, h.rightKey))
	v2L := []byte(fmt.Sprintf(`{"id":%q,"n":2}`, h.leftKey))
	v2R := []byte(fmt.Sprintf(`{"id":%q,"n":20}`, h.rightKey))
	v3L := []byte(fmt.Sprintf(`{"id":%q,"n":3}`, h.leftKey))
	v3R := []byte(fmt.Sprintf(`{"id":%q,"n":30}`, h.rightKey))

	commitPair := func(vl, vr []byte) {
		t.Helper()
		tx, err := coord.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := tx.Put(ctx, h.leftGroup, keyLeft, vl); err != nil {
			t.Fatalf("Put left: %v", err)
		}
		if err := tx.Put(ctx, h.rightGroup, keyRight, vr); err != nil {
			t.Fatalf("Put right: %v", err)
		}
		ts, err := tx.Commit(ctx)
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		// RF3 votes can advance the coordinator beyond the synthetic
		// physical clock. Advance subsequent test intervals from the
		// observed commit so they actually clear the uncertainty window.
		wall.Store(max(wall.Load(), ts.WallTime))
	}

	// Commit v1 across both RF3 shards.
	commitPair(v1L, v1R)
	wall.Add(int64(200 * time.Millisecond))

	// Open an active snapshot reader pinned after v1.
	snapReader, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin snapReader: %v", err)
	}
	if coord.ActiveTxnCount() != 1 {
		t.Fatalf("ActiveTxnCount = %d, want 1", coord.ActiveTxnCount())
	}

	// Advance clock and commit v2 and v3 across both RF3 shards.
	wall.Add(int64(200 * time.Millisecond))
	commitPair(v2L, v2R)
	wall.Add(int64(200 * time.Millisecond))
	commitPair(v3L, v3R)
	wall.Add(int64(2 * time.Second))

	// Run GC while snapReader is still active: safeTS must stay bounded <= snapReader.ReadTS.
	safeWhileActive := coord.SafeGCTimestamp(context.Background(), 0)
	if snapReader.ReadCut().ReadTS.Less(safeWhileActive) {
		t.Fatalf("SafeGCTimestamp %v exceeded active reader ReadTS %v", safeWhileActive, snapReader.ReadCut().ReadTS)
	}
	_ = store.GC(safeWhileActive)

	// Active snapshot reader must STILL read exact v1 values from both shards!
	gotL, okL, err := snapReader.Read(ctx, h.leftGroup, keyLeft)
	if err != nil || !okL || !bytes.Equal(gotL, v1L) {
		t.Fatalf("active snapReader left after GC = (%q, %v, %v), want %q", gotL, okL, err, v1L)
	}
	gotR, okR, err := snapReader.Read(ctx, h.rightGroup, keyRight)
	if err != nil || !okR || !bytes.Equal(gotR, v1R) {
		t.Fatalf("active snapReader right after GC = (%q, %v, %v), want %q", gotR, okR, err, v1R)
	}
	if err := snapReader.Rollback(ctx); err != nil {
		t.Fatalf("Rollback snapReader: %v", err)
	}
	if coord.ActiveTxnCount() != 0 {
		t.Fatalf("ActiveTxnCount after Rollback = %d, want 0", coord.ActiveTxnCount())
	}

	// Now that no active reader holds the old snapshot, GC must prune superseded versions (v1 & v2).
	safeAfterClose := coord.SafeGCTimestamp(context.Background(), 0)
	pruned := store.GC(safeAfterClose)
	if pruned < 4 {
		t.Fatalf("GC pruned = %d versions, want >= 4 (v1+v2 across 2 shards)", pruned)
	}

	// Latest v3 values must still be readable cleanly.
	freshReader, err := coord.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin freshReader: %v", err)
	}
	gotL, okL, err = freshReader.Read(ctx, h.leftGroup, keyLeft)
	if err != nil || !okL || !bytes.Equal(gotL, v3L) {
		t.Fatalf("freshReader left after GC = (%q, %v, %v), want %q", gotL, okL, err, v3L)
	}
	gotR, okR, err = freshReader.Read(ctx, h.rightGroup, keyRight)
	if err != nil || !okR || !bytes.Equal(gotR, v3R) {
		t.Fatalf("freshReader right after GC = (%q, %v, %v), want %q", gotR, okR, err, v3R)
	}
	if _, err := freshReader.Commit(ctx); err != nil {
		t.Fatalf("Commit freshReader: %v", err)
	}
}

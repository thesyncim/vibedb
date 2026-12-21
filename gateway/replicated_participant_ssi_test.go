package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func discoverShardKeys(t testing.TB, h *liveRF3MultiShardHarness, targetShard distribution.ShardID, count int) []string {
	t.Helper()
	return discoverRoutedKeys(t, h, targetShard, fmt.Sprintf("ssi-%s", targetShard), count)
}

// discoverRoutedKeys returns count primary keys named name-NNNN that route
// to shard.
func discoverRoutedKeys(t testing.TB, h *liveRF3MultiShardHarness, shard distribution.ShardID, name string, count int) []string {
	t.Helper()
	snap := h.holder.Current()
	dtx, err := h.executor.BeginDistributedTxInto(context.Background(), h.coord, sqldriver.TxOptions{ReadOnly: true}, new(DistributedTxWorkspace))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dtx.Rollback(context.Background()) }()
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count && i < count*20; i++ {
		k := fmt.Sprintf("%s-%04d", name, i)
		_, got, err := dtx.routeTableScalar(snap, "messages", distribution.NewString(k))
		if err != nil {
			t.Fatal(err)
		}
		if got == shard {
			keys = append(keys, k)
		}
	}
	if len(keys) < count {
		t.Fatalf("discovered only %d/%d keys for shard %s", len(keys), count, shard)
	}
	return keys
}

func inspectCommandMutations(t *testing.T, raw []byte) []replication.Mutation {
	t.Helper()
	view, err := replication.OpenCommand(raw)
	if err != nil {
		t.Fatalf("OpenCommand: %v", err)
	}
	var out []replication.Mutation
	batches := view.RelationBatches()
	for batches.Next() {
		batch := batches.Batch()
		muts := batch.Mutations()
		for muts.Next() {
			m := muts.Mutation()
			rec := replication.Mutation{
				Kind:  m.Kind,
				Key:   bytes.Clone(m.Key),
				Value: bytes.Clone(m.Value),
			}
			if m.Kind.Check() && m.Kind == replication.MutationCheckDigestEqual ||
				m.Kind == replication.MutationPutDigestEqual ||
				m.Kind == replication.MutationDeleteDigestEqual {
				if len(m.Compare) == replication.MutationDigestCompareBytes {
					rec.ExpectedValueLength = uint64(m.Compare[0]) |
						uint64(m.Compare[1])<<8 |
						uint64(m.Compare[2])<<16 |
						uint64(m.Compare[3])<<24 |
						uint64(m.Compare[4])<<32 |
						uint64(m.Compare[5])<<40 |
						uint64(m.Compare[6])<<48 |
						uint64(m.Compare[7])<<56
					copy(rec.ExpectedValueDigest[:], m.Compare[8:])
				}
			}
			out = append(out, rec)
		}
	}
	return out
}

func assertNoDuplicateMutationKeys(t *testing.T, muts []replication.Mutation) {
	t.Helper()
	seen := make(map[string]replication.MutationKind, len(muts))
	for _, m := range muts {
		if prev, dup := seen[string(m.Key)]; dup {
			t.Fatalf("duplicate mutation key %x in single command: prev=%v cur=%v", m.Key, prev, m.Kind)
		}
		seen[string(m.Key)] = m.Kind
	}
}

func TestLiveRF3AtomicSSI1PCReadOnlyKeyTOCTOUWriteSkew(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	// Separate gateway session to issue standalone autocommit writes directly to the RF3 shard.
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.leftKey2)), 'I')

	readKey := EncodeDistributedKey("messages", h.leftKey)
	writeKey := EncodeDistributedKey("messages", h.leftKey2)

	t.Run("ConcurrentAutocommitUpdateAfterPreChecks", func(t *testing.T) {
		iso := distributedtxn.IsolationSerializable
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		val, found, err := tx.Read(ctx, h.leftGroup, readKey)
		if err != nil || !found || len(val) == 0 {
			t.Fatalf("Read(leftKey) = (%q, %v, %v), want found", val, found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, writeKey, []byte(fmt.Sprintf(`{"id":%q,"n":21}`, h.leftKey2))); err != nil {
			t.Fatalf("Put(leftKey2): %v", err)
		}

		var hookFired atomic.Bool
		var sawCheckDigest atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			hookFired.Store(true)
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			for _, m := range muts {
				if m.Kind == replication.MutationCheckDigestEqual && m.ExpectedValueLength > 0 && m.ExpectedValueDigest != (replication.Digest{}) {
					sawCheckDigest.Store(true)
				}
			}
			// Inject a same-length external autocommit UPDATE strictly AFTER all
			// client-side reads & command encoding, immediately before Raft Propose.
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 99 WHERE id = '%s'`, h.leftKey)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !hookFired.Load() || !sawCheckDigest.Load() {
			t.Fatalf("expected atomic MutationCheckDigestEqual in 1PC proposal (hook=%v check=%v)", hookFired.Load(), sawCheckDigest.Load())
		}
		if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("1PC Commit after TOCTOU update err = %v, want ErrSerializationFailure", commitErr)
		}

		// Verify shard state: leftKey=99 (autocommit), leftKey2=20 (T1 aborted atomically).
		rows := wireRows(t, autoSess.query(t, `SELECT id, n FROM messages ORDER BY id`))
		got := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
		if got[strconv.Quote(h.leftKey)] != "99" || got[strconv.Quote(h.leftKey2)] != "20" {
			t.Fatalf("post-abort rows = %v, want {%q:99, %q:20}", got, h.leftKey, h.leftKey2)
		}
		if h.participants.PendingIntentCount(h.leftGroup) != 0 {
			t.Fatalf("leaked local intents: %d", h.participants.PendingIntentCount(h.leftGroup))
		}
	})

	t.Run("ConcurrentAutocommitDeleteAfterPreChecksReturnsPGWire40001", func(t *testing.T) {
		pgSess := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, pgSess.query(t, `BEGIN ISOLATION LEVEL SERIALIZABLE`), 'T')
		rows := wireRows(t, pgSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		if len(rows) != 1 || rows[0][1] != "99" {
			t.Fatalf("SELECT leftKey = %v, want 99", rows)
		}
		wireRequireOK(t, pgSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 22 WHERE id = '%s'`, h.leftKey2)), 'T')

		var hookFired atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			hookFired.Store(true)
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, h.leftKey)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		commitMsgs := pgSess.query(t, `COMMIT`)
		if !hookFired.Load() {
			t.Fatal("expected 1PC beforePropose hook to fire")
		}
		if gotState := wireErrorSQLState(t, commitMsgs); gotState != "40001" {
			t.Fatalf("PGWire COMMIT SQLSTATE after TOCTOU delete = %q, want 40001", gotState)
		}

		// leftKey2 must remain 20, leftKey must remain deleted.
		rem := wireRows(t, autoSess.query(t, `SELECT id, n FROM messages ORDER BY id`))
		if len(rem) != 1 || rem[0][0] != strconv.Quote(h.leftKey2) || rem[0][1] != "20" {
			t.Fatalf("post-delete-conflict rows = %v, want [[%q 20]]", rem, h.leftKey2)
		}
	})
}

func TestLiveRF3AtomicSSI1PCAbsentReadMutationCheckAbsent(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	// Seed only leftKey2; leave leftKey absent.
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 100)`, h.leftKey2)), 'I')

	absentKey := EncodeDistributedKey("messages", h.leftKey)
	writeKey := EncodeDistributedKey("messages", h.leftKey2)

	// 1. When absentKey remains absent, MutationCheckAbsent succeeds atomically.
	iso := distributedtxn.IsolationSerializable
	txOK, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatalf("Begin txOK: %v", err)
	}
	if _, found, err := txOK.Read(ctx, h.leftGroup, absentKey); err != nil || found {
		t.Fatalf("Read(absent) = (found=%v, err=%v), want absent", found, err)
	}
	if err := txOK.Put(ctx, h.leftGroup, writeKey, []byte(fmt.Sprintf(`{"id":%q,"n":101}`, h.leftKey2))); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var sawAbsentCheck atomic.Bool
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
			return
		}
		muts := inspectCommandMutations(t, cmd)
		assertNoDuplicateMutationKeys(t, muts)
		for _, m := range muts {
			if m.Kind == replication.MutationCheckAbsent {
				sawAbsentCheck.Store(true)
			}
		}
	})
	if _, err := txOK.Commit(ctx); err != nil {
		t.Fatalf("txOK Commit = %v, want nil", err)
	}
	h.participants.setBeforeProposeHook(nil)
	if !sawAbsentCheck.Load() {
		t.Fatal("expected MutationCheckAbsent in 1PC proposal")
	}

	// 2. When a concurrent autocommit INSERT creates absentKey right before Raft Propose,
	// MutationCheckAbsent catches it atomically and returns ErrSerializationFailure.
	txConflict, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatalf("Begin txConflict: %v", err)
	}
	if _, found, err := txConflict.Read(ctx, h.leftGroup, absentKey); err != nil || found {
		t.Fatalf("Read(absent) = (found=%v, err=%v), want absent", found, err)
	}
	if err := txConflict.Put(ctx, h.leftGroup, writeKey, []byte(fmt.Sprintf(`{"id":%q,"n":102}`, h.leftKey2))); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var injected atomic.Bool
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
			return
		}
		muts := inspectCommandMutations(t, cmd)
		assertNoDuplicateMutationKeys(t, muts)
		hasAbsent := false
		for _, m := range muts {
			if m.Kind == replication.MutationCheckAbsent {
				hasAbsent = true
			}
		}
		if !hasAbsent {
			t.Errorf("missing MutationCheckAbsent in proposal: %+v", muts)
		}
		injected.Store(true)
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 777)`, h.leftKey)), 'I')
	})
	defer h.participants.setBeforeProposeHook(nil)

	_, commitErr := txConflict.Commit(ctx)
	if !injected.Load() {
		t.Fatal("expected absent-read TOCTOU injection to fire")
	}
	if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
		t.Fatalf("absent-read Commit err = %v, want ErrSerializationFailure", commitErr)
	}

	// Verify leftKey=777 and leftKey2 stayed at 101 (NOT 102).
	rows := wireRows(t, autoSess.query(t, `SELECT id, n FROM messages ORDER BY id`))
	got := map[string]string{rows[0][0]: rows[0][1], rows[1][0]: rows[1][1]}
	if got[strconv.Quote(h.leftKey)] != "777" || got[strconv.Quote(h.leftKey2)] != "101" {
		t.Fatalf("post-absent-conflict rows = %v, want {%q:777, %q:101}", got, h.leftKey, h.leftKey2)
	}
}

func TestLiveRF3AtomicSSI1PCNonConflictingConcurrentWriteCommitsCleanly(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	leftKeys := discoverShardKeys(t, h, "left", 5)
	kReadPresent, kReadAbsent, kWrite, kOtherUpdate, kOtherInsert := leftKeys[0], leftKeys[1], leftKeys[2], leftKeys[3], leftKeys[4]

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, kReadPresent)), 'I')
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, kWrite)), 'I')
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 30)`, kOtherUpdate)), 'I')

	iso := distributedtxn.IsolationSerializable
	tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, found, err := tx.Read(ctx, h.leftGroup, EncodeDistributedKey("messages", kReadPresent)); err != nil || !found {
		t.Fatalf("Read(present): found=%v err=%v", found, err)
	}
	if _, found, err := tx.Read(ctx, h.leftGroup, EncodeDistributedKey("messages", kReadAbsent)); err != nil || found {
		t.Fatalf("Read(absent): found=%v err=%v", found, err)
	}
	if err := tx.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", kWrite), []byte(fmt.Sprintf(`{"id":%q,"n":21}`, kWrite))); err != nil {
		t.Fatalf("Put(kWrite): %v", err)
	}

	// Inject concurrent autocommit writes to OTHER keys on the SAME shard right before Raft Propose.
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
			return
		}
		muts := inspectCommandMutations(t, cmd)
		assertNoDuplicateMutationKeys(t, muts)
		if len(muts) != 3 {
			t.Errorf("expected 3 mutations (check digest + check absent + put), got %d: %+v", len(muts), muts)
		}
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 333 WHERE id = '%s'`, kOtherUpdate)), 'I')
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 444)`, kOtherInsert)), 'I')
	})
	defer h.participants.setBeforeProposeHook(nil)

	if _, err := tx.Commit(ctx); err != nil {
		t.Fatalf("non-conflicting Commit failed: %v", err)
	}

	rows := wireRows(t, autoSess.query(t, `SELECT id, n FROM messages ORDER BY id`))
	got := make(map[string]string, len(rows))
	for _, r := range rows {
		got[r[0]] = r[1]
	}
	if got[strconv.Quote(kReadPresent)] != "10" ||
		got[strconv.Quote(kWrite)] != "21" ||
		got[strconv.Quote(kOtherUpdate)] != "333" ||
		got[strconv.Quote(kOtherInsert)] != "444" {
		t.Fatalf("unexpected final rows = %v", got)
	}
}

func TestLiveRF3AtomicSSIReadModifyWrite1PCAnd2PC(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	leftKey := EncodeDistributedKey("messages", h.leftKey)
	leftNewKey := EncodeDistributedKey("messages", h.leftKey2)
	rightKey := EncodeDistributedKey("messages", h.rightKey)
	iso := distributedtxn.IsolationSerializable

	t.Run("1PC_RMW_UnmodifiedCommitsCleanlyWithSingleCASMutation", func(t *testing.T) {
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, leftKey); err != nil || !found {
			t.Fatalf("Read: found=%v err=%v", found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, leftKey, []byte(fmt.Sprintf(`{"id":%q,"n":11}`, h.leftKey))); err != nil {
			t.Fatal(err)
		}
		var sawSinglePutDigestEqual atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			if len(muts) == 1 && muts[0].Kind == replication.MutationPutDigestEqual {
				sawSinglePutDigestEqual.Store(true)
			}
		})
		defer h.participants.setBeforeProposeHook(nil)

		if _, err := tx.Commit(ctx); err != nil {
			t.Fatalf("unmodified RMW Commit err = %v, want nil", err)
		}
		if !sawSinglePutDigestEqual.Load() {
			t.Fatal("expected single MutationPutDigestEqual without duplicate check")
		}
	})

	t.Run("1PC_RMW_ModifiedExternallyAbortsAtomically", func(t *testing.T) {
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, leftKey); err != nil || !found {
			t.Fatalf("Read: found=%v err=%v", found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, leftKey, []byte(fmt.Sprintf(`{"id":%q,"n":12}`, h.leftKey))); err != nil {
			t.Fatal(err)
		}
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 55 WHERE id = '%s'`, h.leftKey)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("RMW Commit after external update err = %v, want ErrSerializationFailure", commitErr)
		}
		rows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		if len(rows) != 1 || rows[0][1] != "55" {
			t.Fatalf("leftKey after aborted RMW = %v, want 55", rows)
		}
	})

	t.Run("1PC_RMW_ObservedAbsentInsertRaceAbortsAtomically", func(t *testing.T) {
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, leftNewKey); err != nil || found {
			t.Fatalf("Read(leftNewKey): found=%v err=%v", found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, leftNewKey, []byte(fmt.Sprintf(`{"id":%q,"n":100}`, h.leftKey2))); err != nil {
			t.Fatal(err)
		}
		var sawPutAbsent atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			if len(muts) == 1 && muts[0].Kind == replication.MutationPutAbsent {
				sawPutAbsent.Store(true)
			}
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 200)`, h.leftKey2)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !sawPutAbsent.Load() {
			t.Fatal("expected MutationPutAbsent for observed-absent write")
		}
		if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("observed-absent insert race err = %v, want ErrSerializationFailure", commitErr)
		}
		rows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey2)))
		if len(rows) != 1 || rows[0][1] != "200" {
			t.Fatalf("leftKey2 after aborted insert = %v, want 200", rows)
		}
	})

	t.Run("1PC_RMW_DeleteModifiedExternallyAbortsAtomically", func(t *testing.T) {
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, leftKey); err != nil || !found {
			t.Fatalf("Read: found=%v err=%v", found, err)
		}
		if err := tx.Delete(ctx, h.leftGroup, leftKey); err != nil {
			t.Fatal(err)
		}
		var sawDeleteDigestEqual atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			if len(muts) == 1 && muts[0].Kind == replication.MutationDeleteDigestEqual {
				sawDeleteDigestEqual.Store(true)
			}
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 66 WHERE id = '%s'`, h.leftKey)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !sawDeleteDigestEqual.Load() {
			t.Fatal("expected MutationDeleteDigestEqual for observed-present delete")
		}
		if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("RMW delete race err = %v, want ErrSerializationFailure", commitErr)
		}
		rows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		if len(rows) != 1 || rows[0][1] != "66" {
			t.Fatalf("leftKey after aborted delete = %v, want 66", rows)
		}
	})

	t.Run("2PC_RMW_StageIntentsAtomicCASCatchesTOCTOUUpdate", func(t *testing.T) {
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, leftKey); err != nil || !found {
			t.Fatalf("Read: found=%v err=%v", found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, leftKey, []byte(fmt.Sprintf(`{"id":%q,"n":77}`, h.leftKey))); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, h.rightGroup, rightKey, []byte(fmt.Sprintf(`{"id":%q,"n":88}`, h.rightKey))); err != nil {
			t.Fatal(err)
		}
		var sawStageCAS atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedStagePrepareTarget || groupID != h.leftGroup {
				return
			}
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			if len(muts) == 1 && muts[0].Kind == replication.MutationPutDigestEqual {
				sawStageCAS.Store(true)
			}
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 99 WHERE id = '%s'`, h.leftKey)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !sawStageCAS.Load() {
			t.Fatal("expected MutationPutDigestEqual inside 2PC StageIntents")
		}
		if !errors.Is(commitErr, distributedtxn.ErrWriteConflict) && !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("2PC RMW TOCTOU Commit err = %v, want conflict", commitErr)
		}
		if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
			t.Fatalf("leaked intents after 2PC abort: left=%d right=%d",
				h.participants.PendingIntentCount(h.leftGroup), h.participants.PendingIntentCount(h.rightGroup))
		}
		leftRows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
		rightRows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.rightKey)))
		if len(leftRows) != 1 || leftRows[0][1] != "99" || len(rightRows) != 0 {
			t.Fatalf("post-2PC-abort state: left=%v right=%v, want left=99 right=empty", leftRows, rightRows)
		}
	})
}

func TestLiveRF3AtomicSSI2PCWriteSkewAndAtomicValidateReads(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	storeB, coordB, srvB := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, srvB)

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.leftKey)), 'I')
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, h.rightKey)), 'I')

	leftKey := EncodeDistributedKey("messages", h.leftKey)
	rightKey := EncodeDistributedKey("messages", h.rightKey)
	iso := distributedtxn.IsolationSerializable

	t.Run("CrossGatewayConcurrentWriteSkewNeverCommitsBoth", func(t *testing.T) {
		var sawAtomicValidateA atomic.Bool
		var sawAtomicValidateB atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op == distributedtxn.ReplicatedApplySingleTarget && groupID == h.leftGroup {
				for _, m := range inspectCommandMutations(t, cmd) {
					if m.Kind == replication.MutationCheckDigestEqual {
						sawAtomicValidateA.Store(true)
					}
				}
			}
		})
		storeB.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op == distributedtxn.ReplicatedApplySingleTarget && groupID == h.rightGroup {
				for _, m := range inspectCommandMutations(t, cmd) {
					if m.Kind == replication.MutationCheckDigestEqual {
						sawAtomicValidateB.Store(true)
					}
				}
			}
		})
		defer h.participants.setBeforeProposeHook(nil)
		defer storeB.setBeforeProposeHook(nil)

		for round := 0; round < 5; round++ {
			tx1, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
			if err != nil {
				t.Fatal(err)
			}
			tx2, err := coordB.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
			if err != nil {
				t.Fatal(err)
			}

			// Classic cross-shard write skew across two independent gateways:
			// T1 reads leftKey, writes rightKey; T2 reads rightKey, writes leftKey.
			if _, found, err := tx1.Read(ctx, h.leftGroup, leftKey); err != nil || !found {
				t.Fatalf("round %d tx1 Read(left): found=%v err=%v", round, found, err)
			}
			if _, found, err := tx2.Read(ctx, h.rightGroup, rightKey); err != nil || !found {
				t.Fatalf("round %d tx2 Read(right): found=%v err=%v", round, found, err)
			}
			if err := tx1.Put(ctx, h.rightGroup, rightKey, []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, h.rightKey, 100+round))); err != nil {
				t.Fatal(err)
			}
			if err := tx2.Put(ctx, h.leftGroup, leftKey, []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, h.leftKey, 200+round))); err != nil {
				t.Fatal(err)
			}

			start := make(chan struct{})
			errs := make([]error, 2)
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				_, errs[0] = tx1.Commit(ctx)
			}()
			go func() {
				defer wg.Done()
				<-start
				_, errs[1] = tx2.Commit(ctx)
			}()
			close(start)
			wg.Wait()

			committed := 0
			for _, e := range errs {
				if e == nil {
					committed++
				} else if !errors.Is(e, distributedtxn.ErrSerializationFailure) && !errors.Is(e, distributedtxn.ErrWriteConflict) {
					t.Fatalf("round %d unexpected commit err: %v", round, e)
				}
			}
			if committed > 1 {
				t.Fatalf("round %d: BOTH write-skew transactions committed across gateways!", round)
			}
			if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 ||
				storeB.PendingIntentCount(h.leftGroup) != 0 || storeB.PendingIntentCount(h.rightGroup) != 0 {
				t.Fatalf("round %d: leaked intents after cross-gateway write skew", round)
			}
		}
		if !sawAtomicValidateA.Load() && !sawAtomicValidateB.Load() {
			t.Fatal("expected check-only ReplicatedApplySingleTarget in 2PC ValidateReads")
		}
	})

	t.Run("2PC_ReadOnlyKeyModifiedBeforeValidateReadsPropose", func(t *testing.T) {
		leftKeys := discoverShardKeys(t, h, "left", 3)
		kReadPresent, kReadAbsent, kWriteLeft := leftKeys[0], leftKeys[1], leftKeys[2]
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 40)`, kReadPresent)), 'I')
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 50)`, kWriteLeft)), 'I')

		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, EncodeDistributedKey("messages", kReadPresent)); err != nil || !found {
			t.Fatalf("Read(present): found=%v err=%v", found, err)
		}
		if _, found, err := tx.Read(ctx, h.leftGroup, EncodeDistributedKey("messages", kReadAbsent)); err != nil || found {
			t.Fatalf("Read(absent): found=%v err=%v", found, err)
		}
		if err := tx.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", kWriteLeft), []byte(fmt.Sprintf(`{"id":%q,"n":51}`, kWriteLeft))); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ctx, h.rightGroup, EncodeDistributedKey("messages", h.rightKey2), []byte(fmt.Sprintf(`{"id":%q,"n":61}`, h.rightKey2))); err != nil {
			t.Fatal(err)
		}

		var validateInjected atomic.Bool
		h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
			if op != distributedtxn.ReplicatedApplySingleTarget || groupID != h.leftGroup {
				return
			}
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			var hasDigest, hasAbsent bool
			for _, m := range muts {
				if m.Kind == replication.MutationCheckDigestEqual {
					hasDigest = true
				}
				if m.Kind == replication.MutationCheckAbsent {
					hasAbsent = true
				}
			}
			if !hasDigest || !hasAbsent || len(muts) != 2 {
				t.Errorf("ValidateReads mutations = %+v, want exactly 1 CheckDigestEqual + 1 CheckAbsent", muts)
			}
			validateInjected.Store(true)
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 49 WHERE id = '%s'`, kReadPresent)), 'I')
		})
		defer h.participants.setBeforeProposeHook(nil)

		_, commitErr := tx.Commit(ctx)
		if !validateInjected.Load() {
			t.Fatal("expected ValidateReads beforePropose hook to fire")
		}
		if !errors.Is(commitErr, distributedtxn.ErrSerializationFailure) {
			t.Fatalf("2PC Commit err = %v, want ErrSerializationFailure", commitErr)
		}
		if h.participants.PendingIntentCount(h.leftGroup) != 0 || h.participants.PendingIntentCount(h.rightGroup) != 0 {
			t.Fatalf("leaked intents after 2PC ValidateReads abort")
		}
		// kWriteLeft must still be 50 and rightKey2 must remain absent.
		leftRows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, kWriteLeft)))
		rightRows := wireRows(t, autoSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.rightKey2)))
		if len(leftRows) != 1 || leftRows[0][1] != "50" || len(rightRows) != 0 {
			t.Fatalf("post-abort state: left=%v right=%v, want left=50 right=empty", leftRows, rightRows)
		}
	})
}

func TestLiveRF3RepeatableReadDoesNotFalselyAbortOnReadOnlyModification(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)
	rrSess := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 10)`, h.leftKey)), 'I')
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 20)`, h.leftKey2)), 'I')

	// 1. 1PC REPEATABLE READ: reads leftKey (read-only), writes leftKey2.
	// External autocommit modifies leftKey before COMMIT -> MUST commit cleanly.
	wireRequireOK(t, rrSess.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')
	rows := wireRows(t, rrSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "10" {
		t.Fatalf("RR SELECT leftKey = %v, want 10", rows)
	}
	wireRequireOK(t, rrSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 21 WHERE id = '%s'`, h.leftKey2)), 'T')

	// Modify read-only leftKey externally BEFORE COMMIT.
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 999 WHERE id = '%s'`, h.leftKey)), 'I')

	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		for _, m := range inspectCommandMutations(t, cmd) {
			if m.Kind == replication.MutationCheckDigestEqual {
				t.Errorf("REPEATABLE READ emitted unexpected read-only check %+v", m)
			}
		}
	})
	wireRequireOK(t, rrSess.query(t, `COMMIT`), 'I')
	h.participants.setBeforeProposeHook(nil)

	// 2. 2PC REPEATABLE READ: reads leftKey (read-only), writes leftKey2 + rightKey.
	// External autocommit modifies leftKey before COMMIT -> MUST commit cleanly.
	wireRequireOK(t, rrSess.query(t, `BEGIN ISOLATION LEVEL REPEATABLE READ`), 'T')
	rows = wireRows(t, rrSess.query(t, fmt.Sprintf(`SELECT id, n FROM messages WHERE id = '%s'`, h.leftKey)))
	if len(rows) != 1 || rows[0][1] != "999" {
		t.Fatalf("RR2 SELECT leftKey = %v, want 999", rows)
	}
	wireRequireOK(t, rrSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 22 WHERE id = '%s'`, h.leftKey2)), 'T')
	wireRequireOK(t, rrSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 33)`, h.rightKey)), 'T')

	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 888 WHERE id = '%s'`, h.leftKey)), 'I')
	wireRequireOK(t, rrSess.query(t, `COMMIT`), 'I')

	finalRows := wireRows(t, autoSess.query(t, `SELECT id, n FROM messages ORDER BY id`))
	got := make(map[string]string, len(finalRows))
	for _, r := range finalRows {
		got[r[0]] = r[1]
	}
	if got[strconv.Quote(h.leftKey)] != "888" || got[strconv.Quote(h.leftKey2)] != "22" || got[strconv.Quote(h.rightKey)] != "33" {
		t.Fatalf("post-RR final rows = %v, want {%q:888, %q:22, %q:33}", got, h.leftKey, h.leftKey2, h.rightKey)
	}
}

func TestLiveRF3AtomicSSILargeReadSet(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, _, autocommitSrv := h.openGatewayStack(t)
	autoSess := openSQLDiagnosticWireSession(t, autocommitSrv)

	const totalReadKeys = replicatedstate.MaxDistinctMutations + 6 // more checks than one command page holds
	keys := discoverShardKeys(t, h, "left", totalReadKeys+1)
	writePK := keys[totalReadKeys]
	readPKs := keys[:totalReadKeys]

	// Seed the first 5 read keys plus the write key; leave the rest absent.
	for i := 0; i < 5; i++ {
		wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %d)`, readPKs[i], 10+i)), 'I')
	}
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 1)`, writePK)), 'I')

	encodedReads := make([][]byte, totalReadKeys)
	for i, pk := range readPKs {
		encodedReads[i] = EncodeDistributedKey("messages", pk)
	}
	encodedWrite := EncodeDistributedKey("messages", writePK)
	iso := distributedtxn.IsolationSerializable

	// 1. An unmodified read set larger than one command commits cleanly: the
	// single group leaves the one-round path and every check is replicated,
	// none falls back to a point read.
	tx1, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx1.ReadBatch(ctx, h.leftGroup, encodedReads); err != nil {
		t.Fatalf("tx1 ReadBatch: %v", err)
	}
	if err := tx1.Put(ctx, h.leftGroup, encodedWrite, []byte(fmt.Sprintf(`{"id":%q,"n":2}`, writePK))); err != nil {
		t.Fatal(err)
	}
	var observedMutCount atomic.Int32
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if groupID == h.leftGroup && op != distributedtxn.ReplicatedApplyReleaseTarget && op != distributedtxn.ReplicatedApplyReleaseTargetPage {
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			if len(muts) > replicatedstate.MaxDistinctMutations {
				t.Errorf("one command carries %d mutations", len(muts))
			}
			observedMutCount.Add(int32(len(muts)))
		}
	})
	if _, err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit (large read set) err = %v, want nil", err)
	}
	h.participants.setBeforeProposeHook(nil)
	if got := int(observedMutCount.Load()); got != totalReadKeys+1 {
		t.Fatalf("replicated mutation count = %d, want every check and the write (%d)", got, totalReadKeys+1)
	}

	// 2. Concurrent write to an overflow key (outside the first 63 atomic checks) is caught by fallback.
	tx2, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx2.ReadBatch(ctx, h.leftGroup, encodedReads); err != nil {
		t.Fatalf("tx2 ReadBatch: %v", err)
	}
	if err := tx2.Put(ctx, h.leftGroup, encodedWrite, []byte(fmt.Sprintf(`{"id":%q,"n":3}`, writePK))); err != nil {
		t.Fatal(err)
	}
	// Insert the very last absent read key, which lands in a later page.
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', 999)`, readPKs[totalReadKeys-1])), 'I')
	if _, err := tx2.Commit(ctx); !errors.Is(err, distributedtxn.ErrSerializationFailure) {
		t.Fatalf("tx2 Commit (overflow key modified) err = %v, want ErrSerializationFailure", err)
	}

	// 3. Concurrent write to one of the first keys injected right inside
	// beforePropose is caught atomically inside Raft Apply.
	tx3, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx3.ReadBatch(ctx, h.leftGroup, encodedReads); err != nil {
		t.Fatalf("tx3 ReadBatch: %v", err)
	}
	if err := tx3.Put(ctx, h.leftGroup, encodedWrite, []byte(fmt.Sprintf(`{"id":%q,"n":4}`, writePK))); err != nil {
		t.Fatal(err)
	}
	var injected atomic.Bool
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if (op == distributedtxn.ReplicatedApplySingleTarget || op == distributedtxn.ReplicatedStagePrepareTargetPage) && groupID == h.leftGroup && !injected.Swap(true) {
			wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 555 WHERE id = '%s'`, readPKs[0])), 'I')
		}
	})
	if _, err := tx3.Commit(ctx); !errors.Is(err, distributedtxn.ErrSerializationFailure) {
		t.Fatalf("tx3 Commit (atomic key modified at Propose) err = %v, want ErrSerializationFailure", err)
	}
	h.participants.setBeforeProposeHook(nil)

	// 4. 2PC ValidateReads with more read keys than one command holds, on a
	// read-only group: every check runs in a check-only command.
	rightWriteKey := EncodeDistributedKey("messages", h.rightKey)
	tx4, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx4.ReadBatch(ctx, h.leftGroup, encodedReads); err != nil {
		t.Fatalf("tx4 ReadBatch: %v", err)
	}
	if err := tx4.Put(ctx, h.rightGroup, rightWriteKey, []byte(fmt.Sprintf(`{"id":%q,"n":42}`, h.rightKey))); err != nil {
		t.Fatal(err)
	}
	var validateMutCount atomic.Int32
	h.participants.setBeforeProposeHook(func(op distributedtxn.ReplicatedOperation, groupID uint64, cmd []byte) {
		if op == distributedtxn.ReplicatedApplySingleTarget && groupID == h.leftGroup {
			muts := inspectCommandMutations(t, cmd)
			assertNoDuplicateMutationKeys(t, muts)
			validateMutCount.Add(int32(len(muts)))
		}
	})
	defer h.participants.setBeforeProposeHook(nil)
	if _, err := tx4.Commit(ctx); err != nil {
		t.Fatalf("tx4 2PC Commit (>MaxDistinctMutations ValidateReads) err = %v, want nil", err)
	}
	if got := int(validateMutCount.Load()); got != totalReadKeys {
		t.Fatalf("2PC ValidateReads wire mutation count = %d, want every read (%d)", got, totalReadKeys)
	}

	// 5. Savepoint rollback discards rolled-back reads so they are NOT falsely checked at commit.
	tx5, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx5.Savepoint(context.Background(), "sp1"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := tx5.Read(ctx, h.leftGroup, encodedReads[0]); err != nil || !found {
		t.Fatalf("tx5 Read(readPKs[0]): found=%v err=%v", found, err)
	}
	if err := tx5.RollbackTo(context.Background(), "sp1"); err != nil {
		t.Fatal(err)
	}
	if err := tx5.Put(ctx, h.leftGroup, encodedWrite, []byte(fmt.Sprintf(`{"id":%q,"n":5}`, writePK))); err != nil {
		t.Fatal(err)
	}
	wireRequireOK(t, autoSess.query(t, fmt.Sprintf(`UPDATE messages SET n = 777 WHERE id = '%s'`, readPKs[0])), 'I')
	if _, err := tx5.Commit(ctx); err != nil {
		t.Fatalf("tx5 Commit after savepoint rollback of read key err = %v, want nil", err)
	}
}

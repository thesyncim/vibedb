package replicatedstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestDataReadCutPinsPublicationAndReusesStorage(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	key := []byte("document")
	before := []byte(`{"n":1}`)
	after := []byte(`{"n":2}`)
	put := func(index, sequence uint64, value []byte) {
		t.Helper()
		command := fixture.command(t, sequence, replication.RelationMutationBatch{
			Relation: 1, Mutations: []replication.Mutation{{Kind: replication.MutationPut, Key: key, Value: value}},
		})
		if _, err := fixture.machine.ApplyNormal(normalMeta(index), command); err != nil {
			t.Fatal(err)
		}
		if code := bundleCompletionResult(t, fixture.machine, command); code != ResultApplied {
			t.Fatalf("put completion=%d", code)
		}
	}
	put(3, 1, before)
	var cut DataReadCut
	defer cut.Close()
	ids := []replication.RelationID{1, 2}
	if err := fixture.machine.DataReadCutInto(ids, 3, &cut); err != nil {
		t.Fatal(err)
	}
	if cut.Fence().Applied != 3 || cut.Fence().Binding != fixture.binding || !cut.FullOwnership() {
		t.Fatalf("cut fence=%+v", cut.Fence())
	}
	if err := fixture.machine.DataReadCutInto(ids, 3, &cut); !errors.Is(err, ErrDataReadOpen) {
		t.Fatalf("overwrite live cut=%v", err)
	}
	put(4, 2, after)
	snapshot, ok := cut.Relation(1)
	if !ok {
		t.Fatal("admitted relation missing")
	}
	got, found, err := snapshot.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, before) || cut.Fence().Applied != 3 {
		t.Fatalf("pinned row=%q found=%v err=%v", got, found, err)
	}
	for _, id := range []replication.RelationID{0, 3, 65535} {
		if _, ok := cut.Relation(id); ok || cut.OwnsKey(id, key) {
			t.Fatalf("unadmitted relation %d exposed", id)
		}
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cut.Close(); err != nil || cut.Fence() != (SnapshotFence{}) || cut.FullOwnership() {
		t.Fatalf("closed cut retained access: %v", err)
	}
	if _, ok := cut.Relation(1); ok || cut.OwnsKey(1, key) {
		t.Fatal("closed relation remains accessible")
	}
	if err := fixture.machine.DataReadCutInto(ids[:1], 4, &cut); err != nil {
		t.Fatal(err)
	}
	if _, ok := cut.Relation(2); ok {
		t.Fatal("reused cut exposed a previously admitted relation")
	}
	snapshot, _ = cut.Relation(1)
	got, found, err = snapshot.AppendRaw(nil, key)
	if err != nil || !found || !bytes.Equal(got, after) {
		t.Fatalf("new cut row=%q found=%v err=%v", got, found, err)
	}
}

func TestDataReadCutAdmission(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	for _, test := range []struct {
		ids   []replication.RelationID
		floor uint64
		want  error
	}{
		{[]replication.RelationID{}, 1, ErrInvalidTable},
		{[]replication.RelationID{0}, 1, ErrInvalidTable},
		{[]replication.RelationID{3}, 1, ErrInvalidTable},
		{[]replication.RelationID{1, 1}, 1, ErrInvalidTable},
		{[]replication.RelationID{1}, 0, ErrReadBehind},
		{[]replication.RelationID{1}, fixture.machine.Published().Applied + 1, ErrReadBehind},
	} {
		var cut DataReadCut
		err := fixture.machine.DataReadCutInto(test.ids, test.floor, &cut)
		if !errors.Is(err, test.want) || cut.Fence() != (SnapshotFence{}) || cut.open {
			t.Fatalf("ids=%v floor=%d err=%v want=%v", test.ids, test.floor, err, test.want)
		}
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDataReadCutRefusesActiveIntentsUntilRelease(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	id := transactionCodecID(231)
	stage := transactionTargetStagePrepareCommand(t, fixture, id, []replication.RelationMutationBatch{{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: []byte("pending"), Value: []byte(`{"n":1}`),
		}},
	}})
	applyTransactionCommand(t, fixture.machine, 3, stage)
	var cut DataReadCut
	defer cut.Close()
	for _, ids := range [][]replication.RelationID{{1}, {2, 1}, {2}} {
		if err := fixture.machine.DataReadCutInto(ids, 3, &cut); !errors.Is(err, ErrTransactionIntentActive) || cut.open {
			t.Fatalf("intersecting relations %v err=%v open=%v", ids, err, cut.open)
		}
	}
	released := TransactionIntentWait(fixture.machine.DataReadCutInto([]replication.RelationID{1}, 3, &cut)).Pending()
	select {
	case <-released:
		t.Fatal("the wait ended before the release")
	default:
	}
	release := transactionTargetTransitionCommand(
		t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2,
	)
	applyTransactionCommand(t, fixture.machine, 4, release)
	select {
	case <-released:
	default:
		t.Fatal("the release did not wake the refused read")
	}
	if err := fixture.machine.DataReadCutInto([]replication.RelationID{1, 2}, 4, &cut); err != nil {
		t.Fatalf("released intent=%v", err)
	}
}

// An online schema copy pairs its cut with a capture cursor at the same
// fence. The committed cut admits a group with unresolved intents and never
// shows a prepared row: the row appears only at the release publication,
// which capture delivers to the copy exactly once.
func TestCommittedDataReadCutAdmitsIntentsWithoutExposingThem(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	id := transactionCodecID(232)
	key := []byte("pending-committed")
	stage := transactionTargetStagePrepareCommand(t, fixture, id, []replication.RelationMutationBatch{{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key, Value: []byte(`{"n":1}`),
		}},
	}})
	applyTransactionCommand(t, fixture.machine, 3, stage)
	var cut DataReadCut
	defer cut.Close()
	if err := fixture.machine.DataReadCutInto(nil, 3, &cut); !errors.Is(err, ErrTransactionIntentActive) {
		t.Fatalf("client cut over an intent = %v, want ErrTransactionIntentActive", err)
	}
	if err := fixture.machine.CommittedDataReadCutInto(nil, 3, &cut); err != nil {
		t.Fatalf("committed cut over an intent: %v", err)
	}
	if cut.Fence().Applied != 3 {
		t.Fatalf("committed cut applied=%d, want 3", cut.Fence().Applied)
	}
	snapshot, ok := cut.Relation(1)
	if !ok {
		t.Fatal("committed cut lost relation 1")
	}
	if _, found, err := snapshot.AppendRaw(nil, key); err != nil || found {
		t.Fatalf("committed cut exposed the prepared row: found=%v err=%v", found, err)
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	release := transactionTargetTransitionCommand(
		t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2,
	)
	applyTransactionCommand(t, fixture.machine, 4, release)
	if err := fixture.machine.CommittedDataReadCutInto(nil, 4, &cut); err != nil {
		t.Fatalf("committed cut after release: %v", err)
	}
	snapshot, _ = cut.Relation(1)
	if _, found, err := snapshot.AppendRaw(nil, key); err != nil || !found {
		t.Fatalf("released row missing at its publication: found=%v err=%v", found, err)
	}
}

// A committed read names the other transaction whose intent it met on its
// relation, and is not refused by its own intents or another relation's.
func TestCommittedReadCutRefusesForeignIntentsOnItsRelation(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	id := transactionCodecID(233)
	stage := transactionTargetStagePrepareCommand(t, fixture, id, []replication.RelationMutationBatch{{
		Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: []byte("pending"), Value: []byte(`{"n":1}`),
		}},
	}})
	applyTransactionCommand(t, fixture.machine, 3, stage)
	var cut DataReadCut
	defer cut.Close()
	for _, read := range []CommittedRead{{}, {Transaction: id, Relation: 1}, {Transaction: transactionCodecID(234), Relation: 2}} {
		if err := fixture.machine.CommittedReadCutInto(read, 3, &cut); err != nil {
			t.Fatalf("%+v: %v", read, err)
		}
		snapshot, _ := cut.Relation(1)
		if _, found, err := snapshot.AppendRaw(nil, []byte("pending")); err != nil || found {
			t.Fatalf("%+v: prepared row found=%v err=%v", read, found, err)
		}
		if err := cut.Close(); err != nil {
			t.Fatal(err)
		}
	}
	err := fixture.machine.CommittedReadCutInto(CommittedRead{Transaction: transactionCodecID(234), Relation: 1}, 3, &cut)
	if owner, ok := TransactionIntentOwner(err); !ok || owner != id || cut.open {
		t.Fatalf("foreign intent = %v, open %v; want owner %x", err, cut.open, id)
	}
	if err := fixture.machine.CommittedReadCutInto(CommittedRead{Transaction: id, Relation: 9}, 3, &cut); !errors.Is(err, ErrInvalidTable) || cut.open {
		t.Fatalf("unknown relation = %v, open %v", err, cut.open)
	}
}

func TestDataReadCutPinsOwnershipAndFailsClosedWithoutValidator(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	m := fixture.machine
	// Use the same deterministic placement oracle as the point-read tests.
	m.relations[0].target.Validator = pointOwnershipValidator{m.relations[0].target.Validator}
	m.state.Binding.OwnedRange = distribution.KeyRange{
		End: distribution.KeyspaceEnd{Point: distribution.KeyspacePoint{0x80}},
	}
	var cut DataReadCut
	defer cut.Close()
	if err := m.DataReadCutInto([]replication.RelationID{1}, 1, &cut); err != nil {
		t.Fatal(err)
	}
	m.state.Binding.OwnedRange = distribution.KeyRange{
		Start: distribution.KeyspacePoint{0x80}, End: distribution.KeyspaceEnd{Max: true},
	}
	if cut.FullOwnership() || !cut.OwnsKey(1, []byte{0x01}) || cut.OwnsKey(1, []byte{0x80}) || cut.OwnsKey(1, nil) {
		t.Fatal("cut did not preserve original half-open ownership")
	}
	if err := cut.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.DataReadCutInto([]replication.RelationID{2}, 1, &cut); !errors.Is(err, ErrWrongBinding) {
		t.Fatalf("range-less validator accepted narrowed ownership: %v", err)
	}
}

func TestDataReadCutWarmedCaptureAllocatesNothing(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	var cut DataReadCut
	ids := []replication.RelationID{1, 2}
	run := func() {
		if err := fixture.machine.DataReadCutInto(ids, 1, &cut); err != nil {
			panic(err)
		}
		if err := cut.Close(); err != nil {
			panic(err)
		}
	}
	run()
	if allocations := testing.AllocsPerRun(1000, run); allocations != 0 {
		t.Fatalf("warmed capture allocations=%g, want zero", allocations)
	}
}

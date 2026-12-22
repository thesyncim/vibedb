package replicatedstate

import (
	"bytes"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A read that names its ranges is refused only for an intent inside one of
// them, also when keys differ only beyond the part an intent key orders by,
// and it waits for that intent and not for others.
func TestDataReadCutChecksIntentsInItsSpans(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	long := bytes.Repeat([]byte("k"), transactionIntentInlineKeyBytes+8)
	longer := append(bytes.Clone(long), 'x')
	first, second := transactionCodecID(233), transactionCodecID(234)
	for i, stage := range []struct {
		id  distributedtxn.ID
		key []byte
	}{{first, []byte("f")}, {second, longer}} {
		applyTransactionCommand(t, fixture.machine, uint64(3+i), transactionTargetStagePrepareCommand(
			t, fixture, stage.id, []replication.RelationMutationBatch{{
				Relation: 1, Mutations: []replication.Mutation{{
					Kind: replication.MutationPutAbsentOrEqual, Key: stage.key, Value: []byte(`{"n":1}`),
				}},
			}}))
	}
	var cut DataReadCut
	defer cut.Close()
	if err := fixture.machine.UncheckedDataReadCutInto(nil, 4, &cut); err != nil || !cut.HasIntents() {
		t.Fatalf("cut err=%v intents=%v", err, cut.HasIntents())
	}
	b := func(s string) []byte { return []byte(s) }
	for _, test := range []struct {
		name  string
		spans []IntentSpan
		want  distributedtxn.ID
	}{
		{"no keys", nil, distributedtxn.ID{}},
		{"other relation", []IntentSpan{{Relation: 2}}, distributedtxn.ID{}},
		{"whole relation", []IntentSpan{{Relation: 2}, {Relation: 1}}, first},
		{"below", []IntentSpan{{Relation: 1, Upper: b("f")}}, distributedtxn.ID{}},
		{"at the lower bound", []IntentSpan{{Relation: 1, Lower: b("f"), Upper: b("g")}}, first},
		{"after an exclusive lower bound", []IntentSpan{{Relation: 1, Lower: b("f"), Upper: b("g"), LowerExclusive: true}}, distributedtxn.ID{}},
		{"between", []IntentSpan{{Relation: 1, Lower: b("g"), Upper: b("k")}}, distributedtxn.ID{}},
		{"up to a long key", []IntentSpan{{Relation: 1, Lower: b("g"), Upper: longer}}, distributedtxn.ID{}},
		{"from a long key", []IntentSpan{{Relation: 1, Lower: longer}}, second},
		{"after a long key", []IntentSpan{{Relation: 1, Lower: longer, LowerExclusive: true}}, distributedtxn.ID{}},
		{"from a shared long prefix", []IntentSpan{{Relation: 1, Lower: long}}, second},
	} {
		err := cut.CheckIntents(test.spans)
		owner, _ := TransactionIntentOwner(err)
		if owner != test.want || (err != nil) != (test.want != distributedtxn.ID{}) || err != nil && !errors.Is(err, ErrTransactionIntentActive) {
			t.Fatalf("%s: err=%v, want owner %x", test.name, err, test.want)
		}
	}

	narrow := TransactionIntentWait(cut.CheckIntents([]IntentSpan{{Relation: 1, Upper: b("g")}}))
	whole := TransactionIntentWait(cut.CheckAllIntents())
	narrowRelease, wholeRelease := narrow.Pending(), whole.Pending()
	if narrowRelease == nil || wholeRelease == nil {
		t.Fatal("a wait ended before any release")
	}
	release := func(applied uint64, id distributedtxn.ID) {
		applyTransactionCommand(t, fixture.machine, applied, transactionTargetTransitionCommand(
			t, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2))
	}
	release(5, second)
	select {
	case <-narrowRelease:
	default:
		t.Fatal("the release did not wake the narrow read")
	}
	if narrowRelease = narrow.Pending(); narrowRelease == nil {
		t.Fatal("another transaction's release ended the narrow wait")
	}
	release(6, first)
	<-narrowRelease
	<-wholeRelease
	if narrow.Pending() != nil || whole.Pending() != nil {
		t.Fatal("a wait outlived the last release")
	}
	// The cut still shows the group as it was.
	if err := cut.CheckAllIntents(); !errors.Is(err, ErrTransactionIntentActive) {
		t.Fatalf("old cut: %v", err)
	}
}

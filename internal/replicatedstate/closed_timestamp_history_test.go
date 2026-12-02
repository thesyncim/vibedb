package replicatedstate

import (
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// closureHistory records a participant group's transactions and the reads a
// replica serves from its applied state, for the step-1 history checker.
type closureHistory struct {
	t       *testing.T
	fixture relationBundleFixture
	history histcheck.History
	instant int64
	keys    []string
}

func (h *closureHistory) now() int64 {
	h.instant++
	return h.instant
}

// read records the replica's whole applied state as one snapshot read at T.
func (h *closureHistory) read(T hlc.Timestamp) {
	h.t.Helper()
	op := histcheck.Op{ID: uint64(len(h.history.Ops)), Kind: histcheck.KindSnapshotRead,
		Invoke: h.now(), Outcome: histcheck.OK, TS: T, HasTS: true}
	for _, key := range h.keys {
		_, found, err := h.fixture.base.Collection.AppendRaw(nil, []byte(key))
		if err != nil {
			h.t.Fatal(err)
		}
		observation := histcheck.Observation{Key: key, Absent: !found}
		if found {
			observation.Value = "by-" + key
		}
		op.Reads = append(op.Reads, observation)
	}
	op.Complete = h.now()
	h.history.Ops = append(h.history.Ops, op)
}

func (h *closureHistory) check() histcheck.Result {
	h.t.Helper()
	result, err := histcheck.CheckHistory(&h.history, histcheck.Options{})
	if err != nil {
		h.t.Fatal(err)
	}
	return result
}

func (h *closureHistory) witness(result histcheck.Result) string {
	var lines strings.Builder
	for _, violation := range result.Violations {
		lines.WriteString(h.history.Witness(violation))
		lines.WriteByte('\n')
	}
	return lines.String()
}

// TestClosedTimestampReadsPassTheHistoryChecker records the reads a replica
// serves at its published closed timestamp while this group takes part in
// two transactions, one of which commits at another participant's later
// prepare timestamp, and has the step-1 history checker judge them:
//   - every read at the replicated closure is a consistent snapshot, while
//     a prepared transaction is undecided, after its decision, and after it
//     publishes;
//   - the same reads at the commit clock, which ignores the prepared hold,
//     miss a transaction committed below that clock: the checker names the
//     snapshot inconsistency.
func TestClosedTimestampReadsPassTheHistoryChecker(t *testing.T) {
	fixture := newRelationBundleFixture(t, true)
	const base = int64(1_900_000_000_000_000_000)
	first, second := "closure-history-x", "closure-history-y"
	recorder := &closureHistory{t: t, fixture: fixture, keys: []string{first, second}}
	atClosure := &closureHistory{t: t, fixture: fixture, keys: recorder.keys}
	atClock := &closureHistory{t: t, fixture: fixture, keys: recorder.keys}
	readBoth := func() {
		atClosure.instant, atClock.instant = recorder.instant, recorder.instant
		atClosure.read(fixture.machine.ClosedTimestamp())
		atClock.read(fixture.machine.CommitClock())
		recorder.instant = atClosure.instant
	}

	x, y := transactionCodecID(170), transactionCodecID(171)
	writes := map[distributedtxn.ID]*histcheck.Op{
		x: {Kind: histcheck.KindWrite, Writes: []histcheck.Mutation{{Key: first, Value: "by-" + first}}},
		y: {Kind: histcheck.KindWrite, Writes: []histcheck.Mutation{{Key: second, Value: "by-" + second}}},
	}
	readBoth()
	writes[x].Invoke = recorder.now()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(3, base), fusedBeginCommand(t, fixture, x, []byte(first)))
	readBoth()
	// An idle hour later a clock tick moves the commit clock past the
	// commit timestamp another participant's prepare will force on x.
	if _, err := fixture.machine.ApplyNormal(wallStampedMeta(4, base+commitTimestampHour), nil); err != nil {
		t.Fatal(err)
	}
	readBoth()
	writes[y].Invoke = recorder.now()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(5, base+commitTimestampHour+1),
		fusedBeginCommand(t, fixture, y, []byte(second)))
	commitX := hlc.Timestamp{WallTime: base + commitTimestampHour/2}
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(6, base+commitTimestampHour+2),
		commitDecisionCommand(t, fixture, x, commitX))
	readBoth()
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(7, base+commitTimestampHour+3),
		applyReleaseCommand(t, fixture, x, commitX))
	writes[x].Complete, writes[x].TS = recorder.now(), commitX
	readBoth()
	prepareY := readTransactionControl(t, fixture, distributedtxn.ReplicatedRoleTarget, y).PrepareTimestamp
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(8, base+commitTimestampHour+4),
		commitDecisionCommand(t, fixture, y, prepareY))
	applyStampedTransaction(t, fixture.machine, wallStampedMeta(9, base+commitTimestampHour+5),
		applyReleaseCommand(t, fixture, y, prepareY))
	writes[y].Complete, writes[y].TS = recorder.now(), prepareY
	readBoth()

	next := uint64(len(atClosure.history.Ops))
	for _, id := range []distributedtxn.ID{x, y} {
		op := *writes[id]
		op.ID, op.Outcome, op.HasTS, op.Groups = next, histcheck.OK, true, []string{"participant"}
		next++
		atClosure.history.Ops = append(atClosure.history.Ops, op)
		atClock.history.Ops = append(atClock.history.Ops, op)
	}

	if result := atClosure.check(); len(result.Violations) != 0 || len(result.Inconclusive) != 0 {
		t.Fatalf("reads at the replicated closure:\n%s%v", atClosure.witness(result), result.Inconclusive)
	}
	result := atClock.check()
	if !result.Has(histcheck.SnapshotInconsistent) {
		t.Fatalf("reads at the commit clock passed the checker: %v", result.Violations)
	}
	t.Logf("a closure without the prepared hold is caught:\n%s", atClock.witness(result))
}

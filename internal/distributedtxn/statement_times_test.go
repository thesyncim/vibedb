package distributedtxn

import (
	"bytes"
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// A row's times must follow it through overwrite, rollback, spill records and
// commit collection, and never show in the row itself.
func TestStagedStatementTimesFollowTheRow(t *testing.T) {
	ws := &txnWorkspace{}
	times := hlc.NewStatementTimes(1, 2, 3)
	row := []byte(`{"a":1}`)
	span, err := ws.appendBytes(append(append([]byte(nil), row...), times[:]...))
	if err != nil {
		t.Fatal(err)
	}
	span.length -= hlc.StatementTimesBytes
	w := stagedWrite{op: WriteOpPut, active: true, timed: true, value: span, seq: 7}
	if _, err := ws.appendBytes([]byte("the next row")); err != nil {
		t.Fatal(err)
	}
	record := make([]byte, w.recordWidth())
	w.encodeRecord(record)
	if got := w.decodeRecord(record); got != w {
		t.Fatalf("spilled write = %+v, want %+v", got, w)
	}
	if got := ws.slice(w.value); !bytes.Equal(got, row) {
		t.Fatalf("row reads as %q", got)
	}
	if got := ws.statementTimes(w); got == nil || *got != times {
		t.Fatalf("times = %v", got)
	}
	w.timed = false
	if ws.statementTimes(w) != nil {
		t.Fatal("an untimed row reports times")
	}
}

type recordingParticipants struct {
	*MemoryParticipantStore
	times map[string]*hlc.StatementTimes
}

func (r *recordingParticipants) record(intents []WriteIntent) {
	for _, w := range intents {
		r.times[string(w.Key)] = nil
		if w.Times != nil {
			at := *w.Times
			r.times[string(w.Key)] = &at
		}
	}
}

func (r *recordingParticipants) StageIntents(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, intents []WriteIntent) error {
	r.record(intents)
	return r.MemoryParticipantStore.StageIntents(ctx, groupID, txnID, readTS, commitTS, intents)
}

func (r *recordingParticipants) CommitSingleGroup(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, intents []WriteIntent) error {
	r.record(intents)
	return r.MemoryParticipantStore.CommitSingleGroup(ctx, groupID, txnID, readTS, commitTS, readKeys, intents)
}

func (r *recordingParticipants) CommitSingleGroupSpans(ctx context.Context, groupID, txnID uint64, readTS, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error {
	r.record(intents)
	return r.MemoryParticipantStore.CommitSingleGroupSpans(ctx, groupID, txnID, readTS, commitTS, readKeys, spans, intents)
}

func TestTransactionCommitsEachRowsOwnTimes(t *testing.T) {
	ctx := t.Context()
	store := &recordingParticipants{NewMemoryParticipantStore(), map[string]*hlc.StatementTimes{}}
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: hlc.NewClock(nil, hlc.DefaultMaxOffset), Decisions: NewMemoryDecisionStore(),
		Participants: store, Isolation: IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	at := func(n int64) hlc.StatementTimes { return hlc.NewStatementTimes(1, n, n) }
	row := []byte(`{"n":1}`)
	do := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	do(tx.PutTimed(ctx, 1, []byte("kept"), row, at(10)))
	do(tx.PutTimed(ctx, 1, []byte("overwritten"), row, at(10)))
	do(tx.PutTimed(ctx, 1, []byte("overwritten"), row, at(20)))
	do(tx.PutTimed(ctx, 1, []byte("now plain"), row, at(10)))
	do(tx.Put(ctx, 1, []byte("now plain"), row))
	do(tx.PutTimed(ctx, 1, []byte("rolled back"), row, at(10)))
	do(tx.Savepoint(ctx, "s"))
	do(tx.PutTimed(ctx, 1, []byte("rolled back"), row, at(30)))
	do(tx.RollbackTo(ctx, "s"))
	if got, found, err := tx.Read(ctx, 1, []byte("kept")); err != nil || !found || !bytes.Equal(got, row) {
		t.Fatalf("read own write = %q %v %v", got, found, err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]int64{"kept": 10, "overwritten": 20, "now plain": 0, "rolled back": 10} {
		got, ok := store.times[key]
		if !ok || (got == nil) != (want == 0) || got != nil && got.Statement() != want {
			t.Errorf("%s committed with %v, want %d", key, got, want)
		}
	}
}

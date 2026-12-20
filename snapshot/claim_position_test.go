package snapshot

import (
	"errors"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestClaimedPositionRequiresWinner(t *testing.T) {
	ctx := t.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	h := Handoff{Name: "move", Ledger: db}
	pos := Position{Base: strings.Repeat("a", 64), End: 123, Digest: [32]byte{1}}
	owner, loser := strings.Repeat("b", 64), strings.Repeat("c", 64)
	poll := ClaimPoll{RecordPosition: true}
	if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
		t.Fatal(e)
	}
	if _, e := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); e != nil {
		t.Fatal(e)
	}
	if e := h.recordPosition(ctx, loser, pos); e != nil {
		t.Fatal(e)
	}
	if _, e := h.ClaimedPosition(ctx, loser); !errors.Is(e, ErrNotReady) {
		t.Fatal(e)
	}
	if e := poll.TryClaim(ctx, h, pos, owner); e != nil {
		t.Fatal(e)
	}
	if got, e := h.ClaimedPosition(ctx, owner); e != nil || got != pos {
		t.Fatal(got, e)
	}
	if _, e := h.ClaimedPosition(ctx, loser); !errors.Is(e, ErrSuperseded) {
		t.Fatal(e)
	}
	if e := h.recordPosition(ctx, owner, pos); e != nil {
		t.Fatal(e)
	}
	pos.End++
	if e := h.recordPosition(ctx, owner, pos); e == nil {
		t.Fatal("overwrote position")
	}
	h.Name = "other"
	if _, e := h.ClaimedPosition(ctx, owner); !errors.Is(e, ErrNotReady) {
		t.Fatal(e)
	}
}

func BenchmarkClaimedPosition(b *testing.B) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		b.Fatal(err)
	}
	h := Handoff{Name: "move", Ledger: db}
	pos := Position{Base: strings.Repeat("a", 64), End: 123, Digest: [32]byte{1}}
	owner := strings.Repeat("b", 64)
	poll := ClaimPoll{RecordPosition: true}
	if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
		b.Fatal(e)
	}
	if _, e := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); e != nil {
		b.Fatal(e)
	}
	if e := poll.TryClaim(ctx, h, pos, owner); e != nil {
		b.Fatal(e)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got, e := h.ClaimedPosition(ctx, owner); e != nil || got != pos {
			b.Fatal(got, e)
		}
	}
}

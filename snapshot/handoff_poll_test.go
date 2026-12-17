package snapshot

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

type lostHandoffReply struct {
	vibedb.DB
	lost int
}

func (l *lostHandoffReply) Exec(ctx context.Context, q string, args ...any) (vibedb.Result, error) {
	result, err := l.DB.Exec(ctx, q, args...)
	if err == nil && result.RowsAffected == 1 {
		l.lost++
		return vibedb.Result{}, errors.New("connection closed after commit")
	}
	return result, err
}

func TestHandoffLostReplies(t *testing.T) {
	ctx := t.Context()
	ledger := &lostHandoffReply{DB: vibedb.OpenMemory()}
	defer ledger.Close()
	if err := InitLedger(ctx, ledger.DB); err != nil {
		t.Fatal(err)
	}
	h := Handoff{"orders", ledger}
	p := Position{Base: strings.Repeat("a", 64), End: 125, Digest: sha256.Sum256([]byte("row"))}
	ticket, err := h.ticket(p)
	want := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("orders\x00%s.%x.%x", p.Base, p.End, p.Digest))))
	if err != nil || ticket != want {
		t.Fatal(ticket, want, err)
	}
	owner := strings.Repeat("b", 64)
	if err := h.TryClaim(ctx, p, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	if err := h.release(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	if err := h.TryClaim(ctx, p, owner); err != nil {
		t.Fatal(err)
	}
	if err := h.TryClaim(ctx, p, strings.Repeat("c", 64)); err != ErrSuperseded {
		t.Fatal(err)
	}
	if ledger.lost != 3 {
		t.Fatalf("lost %d replies", ledger.lost)
	}
	p.End = 0
	if _, err := h.ticket(p); err != errWAL {
		t.Fatal("mismatched base accepted", err)
	}
}

func BenchmarkHandoffReadyRead(b *testing.B) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		b.Fatal(err)
	}
	ticket := strings.Repeat("e", 64)
	if _, err := db.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?, 'ready')", ticket); err != nil {
		b.Fatal(err)
	}
	r := handoffRead{args: [1]any{ticket}}
	b.ReportAllocs()
	for b.Loop() {
		if state, err := r.read(ctx, db); err != nil || state != "ready" {
			b.Fatal(state, err)
		}
	}
}

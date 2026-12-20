package snapshot

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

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

// Simulate a source crash after the final ticket becomes claimable but
// before the candidate verifies its final frame. Resume must keep serving.
type interruptFence struct {
	vibedb.DB
	cancel context.CancelFunc
}

func (l *interruptFence) Exec(ctx context.Context, q string, args ...any) (vibedb.Result, error) {
	result, err := l.DB.Exec(ctx, q, args...)
	if err == nil && result.RowsAffected == 1 {
		l.cancel()
		return vibedb.Result{}, errors.New("lost fence reply")
	}
	return result, err
}

func TestHandoffSuffixSurvivesInterruptedRelease(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	if err := InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	p := Position{Base: strings.Repeat("a", 64), End: 3, Digest: sha256.Sum256([]byte("final"))}
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	h := Handoff{"live", &interruptFence{db, cancel}}
	ticket, err := h.ticket(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.releaseSuffix(cut, ticket, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	h.Ledger = db
	if err := h.release(ctx, ticket); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unacknowledged fence: %v", err)
	}
	owner := strings.Repeat("b", 64)
	stale := p
	stale.End--
	if err := h.TryClaim(ctx, stale, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	h.Ledger = &lostHandoffReply{DB: db}
	if err := h.TryClaim(ctx, p, owner); err != nil {
		t.Fatal(err)
	}
	if err := h.TryClaim(ctx, p, strings.Repeat("c", 64)); err != ErrSuperseded {
		t.Fatal(err)
	}
	if err := h.release(ctx, ticket); err != nil {
		t.Fatal(err)
	}
}

func TestHandoffSuffixCandidateRegisteredFirst(t *testing.T) {
	db := vibedb.OpenMemory()
	defer db.Close()
	ctx := t.Context()
	if err := InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	p := Position{Base: strings.Repeat("d", 64), End: 10, Digest: sha256.Sum256([]byte("x"))}
	h := Handoff{"fast", db}
	ticket, err := h.ticket(p)
	if err != nil {
		t.Fatal(err)
	}
	owner := strings.Repeat("e", 64)
	if err := h.TryClaim(ctx, p, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	if err := h.releaseSuffix(ctx, ticket, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := h.TryClaim(ctx, p, owner); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkPromotionClaimPoll(b *testing.B) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		b.Fatal(err)
	}
	h := Handoff{"orders", db}
	pos := Position{Base: strings.Repeat("b", 64), End: 10, Digest: [32]byte{9}}
	owner := strings.Repeat("e", 64)
	if err := h.TryClaim(ctx, pos, owner); err != ErrNotReady {
		b.Fatal(err)
	}
	b.Run("fresh", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := h.TryClaim(ctx, pos, owner); err != ErrNotReady {
				b.Fatal(err)
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		var poll ClaimPoll
		if err := poll.TryClaim(ctx, h, pos, owner); err != ErrNotReady {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if err := poll.TryClaim(ctx, h, pos, owner); err != ErrNotReady {
				b.Fatal(err)
			}
		}
	})
}

//go:build !norepl

package main

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

// Simulate an independent control service retaining a committed mutation
// after its client connection disappears. Connections are strictly serial.
type dropClaimReply struct {
	vibedb.DB
	conn net.Conn
}

func (d dropClaimReply) Close() error { return nil }
func (d dropClaimReply) Exec(ctx context.Context, q string, args ...any) (vibedb.Result, error) {
	result, err := d.DB.Exec(ctx, q, args...)
	if err == nil && result.RowsAffected == 1 {
		d.conn.Close()
	}
	return result, err
}

func TestPromotionReconnectLedger(t *testing.T) {
	ctx := t.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := snapshot.InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	var stopped chan struct{}
	calls := 0
	h := snapshot.Handoff{Name: "move"}
	l := promotionLedger{dial: func(ctx context.Context) (net.Conn, error) {
		if stopped != nil {
			<-stopped
		}
		calls++
		if calls == 2 {
			// A temporary partition persists through the first redial.
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: net.ErrClosed}
		}
		client, server := net.Pipe()
		done := make(chan struct{})
		stopped = done
		go func() {
			defer close(done)
			_ = vibedb.ServeRemote(ctx, server, dropClaimReply{db, server})
		}()
		return client, nil
	}}
	// A standby starts with no connection and may find an unavailable ledger.
	defer func() {
		if h.Ledger != nil {
			h.Ledger.Close()
			<-stopped
		}
	}()
	pos := snapshot.Position{Base: strings.Repeat("a", 64), End: 125, Digest: [32]byte{1}}
	owner := strings.Repeat("b", 64)
	var poll snapshot.ClaimPoll
	if err := l.claim(ctx, &poll, &h, pos, owner); err != snapshot.ErrNotReady || calls != 3 {
		t.Fatalf("registration: %v calls=%d", err, calls)
	}
	if _, err := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); err != nil {
		t.Fatal(err)
	}
	if err := l.claim(ctx, &poll, &h, pos, owner); err != nil || calls != 4 {
		t.Fatalf("claim: %v calls=%d", err, calls)
	}
	if err := l.claim(ctx, &poll, &h, pos, strings.Repeat("c", 64)); !errors.Is(err, snapshot.ErrSuperseded) || calls != 4 {
		t.Fatalf("loser: %v calls=%d", err, calls)
	}
	pos.End++
	if err := l.claim(ctx, &poll, &h, pos, owner); err != snapshot.ErrNotReady || calls != 5 {
		t.Fatalf("different cut: %v calls=%d", err, calls)
	}
	// A new RF3 job has a verified ready ticket but no surviving session.
	// Drop the reply after the old ticket is removed, then again after
	// the position CAS. The replacement session must reconcile both.
	candidate := strings.Repeat("d", 64)
	if _, err := db.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?,?)", "rf3/"+candidate, pos.String()); err != nil {
		t.Fatal(err)
	}
	poll = snapshot.ClaimPoll{RecordPosition: true, RetireReady: true}
	defer poll.Close()
	pos.End++
	if err := l.claim(ctx, &poll, &h, pos, candidate); err != snapshot.ErrNotReady || calls != 7 {
		t.Fatalf("retire and advance: %v calls=%d", err, calls)
	}
	rows, err := db.Query(ctx, "SELECT ticket FROM vibedb_handoffs WHERE holder = 'ready'")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Close(); err != nil || n != 1 {
		t.Fatalf("ready tickets=%d err=%v", n, err)
	}
	if err := l.claim(ctx, &poll, &h, pos, candidate); err != snapshot.ErrNotReady || calls != 7 {
		t.Fatalf("retry: %v calls=%d", err, calls)
	}

}

func TestVoterActivationPosition(t *testing.T) {
	seed := snapshot.Position{Base: strings.Repeat("a", 64), End: 4, Digest: [32]byte{1}}
	job := dbimage.Job{ID: strings.Repeat("b", 64), Online: seed.String(), Phase: "prepared", RaftTail: true, Completed: 3, Schemas: []string{"items"}}
	final := seed
	final.End = 15
	final.Digest[0] = 2
	active, err := voterActivationAt(job, final)
	if err != nil || !active.Active() || active.CaughtUp != final.String() {
		t.Fatal(active, err)
	}
	for _, bad := range []snapshot.Position{
		{Base: strings.Repeat("c", 64), End: 15},
		{Base: seed.Base, End: 3},
		{Base: seed.Base, End: 4, Digest: [32]byte{2}},
	} {
		if _, err := voterActivationAt(job, bad); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	job.CaughtUp = final.String()
	if _, err := voterActivationAt(job, seed); err == nil {
		t.Fatal("regressed prior cut")
	}
}

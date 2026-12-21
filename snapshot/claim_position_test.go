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
	defer poll.Close()
	if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
		t.Fatal(e)
	}
	if _, e := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE holder = 'ready'"); e != nil {
		t.Fatal(e)
	}
	if e := h.recordPosition(ctx, loser, pos, false); e != nil {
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
	if e := h.recordPosition(ctx, owner, pos, false); e != nil {
		t.Fatal(e)
	}
	pos.End++
	if e := h.recordPosition(ctx, owner, pos, false); e == nil {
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
	defer poll.Close()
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

func TestResumeClaimBoundToVerifiedCut(t *testing.T) {
	for _, release := range []string{"released", "fenced"} {
		t.Run(release, func(t *testing.T) {
			ctx := t.Context()
			db := vibedb.OpenMemory()
			defer db.Close()
			if e := InitLedger(ctx, db); e != nil {
				t.Fatal(e)
			}
			h := Handoff{Name: "move", Ledger: db}
			start := Position{Base: strings.Repeat("a", 64), End: 12, Digest: [32]byte{1}}
			end := start
			end.End = 48
			end.Digest[0] = 2
			owner, loser := strings.Repeat("b", 64), strings.Repeat("c", 64)
			poll := ClaimPoll{RecordPosition: true}
			defer poll.Close()
			for _, cut := range []Position{start, end} {
				if err := poll.TryClaim(ctx, h, cut, owner); err != ErrNotReady {
					t.Fatal(err)
				}
				if _, err := h.ResumeClaim(ctx, owner, start); err != ErrNotReady {
					t.Fatal("claimed without fence", err)
				}
			}
			if err := h.recordPosition(ctx, owner, start, false); err == nil {
				t.Fatal("regressed checkpoint")
			}
			if err := h.recordPosition(ctx, loser, end, false); err != nil {
				t.Fatal(err)
			}
			ticket, _ := h.ticket(end)
			if _, err := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ?", release, ticket); err != nil {
				t.Fatal(err)
			}
			for _, invalid := range []Position{{Base: strings.Repeat("d", 64), End: 1}, {Base: end.Base, End: 49}, {Base: end.Base, End: 48, Digest: [32]byte{3}}} {
				if _, err := h.ResumeClaim(ctx, owner, invalid); err == nil {
					t.Fatal("accepted wrong checkpoint")
				}
			}
			if state, e := h.state(ctx, ticket); e != nil || state != release {
				t.Fatal(state, e)
			}
			for range 2 {
				if got, e := h.ResumeClaim(ctx, owner, start); e != nil || got != end {
					t.Fatal(got, e)
				}
			}
			if _, e := h.ResumeClaim(ctx, loser, start); !errors.Is(e, ErrSuperseded) {
				t.Fatal(e)
			}
			if e := poll.TryClaim(ctx, h, end, owner); e != nil {
				t.Fatal("supervisor failed to reconcile", e)
			}
		})
	}
}

func BenchmarkVerifiedClaimPoll(b *testing.B) { benchmarkClaimPoll(b, false) }
func BenchmarkRetireClaimPoll(b *testing.B)   { benchmarkClaimPoll(b, true) }
func benchmarkClaimPoll(b *testing.B, retire bool) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		b.Fatal(err)
	}
	h := Handoff{Name: "move", Ledger: db}
	pos := Position{Base: strings.Repeat("a", 64), End: 1, Digest: [32]byte{1}}
	owner := strings.Repeat("b", 64)
	poll := ClaimPoll{RecordPosition: true, RetireReady: retire}
	defer poll.Close()
	for _, mode := range []string{"unchanged", "advance"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if mode == "advance" {
					pos.End++
				}
				if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
					b.Fatal(e)
				}
			}
		})
	}
}

func TestClaimRegistrationReconnect(t *testing.T) {
	ctx := t.Context()
	owner := strings.Repeat("b", 64)
	poll := ClaimPoll{RecordPosition: true}
	defer poll.Close()
	pos := Position{Base: strings.Repeat("a", 64), Digest: [32]byte{1}}
	// Use independent sessions to ensure no prepared handle can write to
	// the old connection, even with an identical name, owner and position.
	for range 2 {
		db := vibedb.OpenMemory()
		defer db.Close()
		if e := InitLedger(ctx, db); e != nil {
			t.Fatal(e)
		}
		h := Handoff{Name: "move", Ledger: db}
		start := pos.End
		for i := range 32 {
			pos.End = start + int64(i) + 1
			if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
				t.Fatal(e)
			}
		}
		last := pos
		for i := range 32 {
			pos.End = start + int64(i) + 1
			ticket, e := h.ticket(pos)
			if e != nil {
				t.Fatal(e)
			}
			if state, e := h.state(ctx, ticket); e != nil || state != "ready" {
				t.Fatalf("ticket %d: %s %v", pos.End, state, e)
			}
		}
		if row, e := h.state(ctx, "rf3/"+owner); e != nil || row != last.String() {
			t.Fatal(row, e)
		}
		pos.End--
	}
}

func TestClaimRegistrationRejectsInterveningWrite(t *testing.T) {
	ctx := t.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if e := InitLedger(ctx, db); e != nil {
		t.Fatal(e)
	}
	h := Handoff{Name: "move", Ledger: db}
	p := Position{Base: strings.Repeat("a", 64), End: 1, Digest: [32]byte{1}}
	owner := strings.Repeat("b", 64)
	poll := ClaimPoll{RecordPosition: true}
	defer poll.Close()
	if e := poll.TryClaim(ctx, h, p, owner); e != ErrNotReady {
		t.Fatal(e)
	}
	other := p
	other.End = 10
	if e := h.recordPosition(ctx, owner, other, false); e != nil {
		t.Fatal(e)
	}
	p.End++
	if e := poll.TryClaim(ctx, h, p, owner); e == nil || e == ErrNotReady {
		t.Fatal("stale registration succeeded", e)
	}
	if got, e := h.state(ctx, "rf3/"+owner); e != nil || got != other.String() {
		t.Fatal(got, e)
	}
}

func BenchmarkRestartClaimPoll(b *testing.B) {
	ctx := b.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if e := InitLedger(ctx, db); e != nil {
		b.Fatal(e)
	}
	h := Handoff{Name: "move", Ledger: db}
	pos := Position{Base: strings.Repeat("a", 64), Digest: [32]byte{1}}
	owner := strings.Repeat("b", 64)
	poll := ClaimPoll{RecordPosition: true, RetireReady: true}
	b.ReportAllocs()
	for b.Loop() {
		pos.End++
		if e := poll.TryClaim(ctx, h, pos, owner); e != ErrNotReady {
			b.Fatal(e)
		}
		if e := poll.Close(); e != nil {
			b.Fatal(e)
		}
	}
}

func TestRetireReadyOnly(t *testing.T) {
	t.Run("live", func(t *testing.T) { testRetireReadyOnly(t, false) })
	t.Run("restart", func(t *testing.T) { testRetireReadyOnly(t, true) })
}
func testRetireReadyOnly(t *testing.T, restart bool) {
	for _, state := range []string{"released", "fenced", strings.Repeat("c", 64)} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			db := vibedb.OpenMemory()
			defer db.Close()
			if err := InitLedger(ctx, db); err != nil {
				t.Fatal(err)
			}
			h := Handoff{Name: "move", Ledger: db}
			p := Position{Base: strings.Repeat("a", 64), Digest: [32]byte{1}}
			owner := strings.Repeat("b", 64)
			poll := ClaimPoll{RecordPosition: true, RetireReady: true}
			defer poll.Close()
			var ticket string
			for i := range 128 {
				if restart && i%7 == 0 {
					if err := poll.Close(); err != nil {
						t.Fatal(err)
					}
				}
				p.End++
				if e := poll.TryClaim(ctx, h, p, owner); e != ErrNotReady {
					t.Fatal(e)
				}
				if ticket != "" {
					if got, e := h.state(ctx, ticket); e != nil || got != "" {
						t.Fatal(got, e)
					}
				}
				ticket, _ = h.ticket(p)
			}
			if _, e := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ?", state, ticket); e != nil {
				t.Fatal(e)
			}
			if restart {
				if err := poll.Close(); err != nil {
					t.Fatal(err)
				}
			}
			next := p
			next.End++
			if e := poll.TryClaim(ctx, h, next, owner); e == nil || e == ErrNotReady {
				t.Fatal("advanced past fence", e)
			}
			if got, e := h.state(ctx, ticket); e != nil || got != state {
				t.Fatal(got, e)
			}
			if got, e := h.state(ctx, "rf3/"+owner); e != nil || got != p.String() {
				t.Fatal(got, e)
			}
		})
	}
}

func TestResumeClaimAfterReplicationBeforeRegistration(t *testing.T) {
	for _, state := range []string{"ready", "released", "fenced", strings.Repeat("c", 64)} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			db := vibedb.OpenMemory()
			defer db.Close()
			if e := InitLedger(ctx, db); e != nil {
				t.Fatal(e)
			}
			h := Handoff{Name: "handoff", Ledger: db}
			owner := strings.Repeat("b", 64)
			old := Position{Base: strings.Repeat("a", 64), End: 1, Digest: [32]byte{1}}
			next := old
			next.End++
			next.Digest[0]++
			poll := ClaimPoll{RecordPosition: true, RetireReady: true}
			defer poll.Close()
			if e := poll.TryClaim(ctx, h, old, owner); e != ErrNotReady {
				t.Fatal(e)
			}
			ticket, _ := h.ticket(next)
			if _, e := db.Exec(ctx, "INSERT INTO vibedb_handoffs (ticket,holder) VALUES (?,?)", ticket, state); e != nil {
				t.Fatal(e)
			}
			wrong := next
			wrong.Digest[1]++
			if _, e := h.ResumeClaim(ctx, owner, wrong); e != ErrNotReady {
				t.Fatal(e)
			}
			got, e := h.ResumeClaim(ctx, owner, next)
			if state == "ready" || validSnapshotID(state) {
				if e == nil {
					t.Fatal("claimed without authority")
				}
				if raw, err := h.state(ctx, "rf3/"+owner); err != nil || raw != old.String() {
					t.Fatal(raw, err)
				}
				return
			}
			if e != nil || got != next {
				t.Fatal(got, e)
			}
			if got, e = h.ClaimedPosition(ctx, owner); e != nil || got != next {
				t.Fatal(got, e)
			}
		})
	}
}

func TestResumePollRereadsPositionAndHolder(t *testing.T) {
	ctx := t.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	h := Handoff{Name: "move", Ledger: db}
	owner := strings.Repeat("b", 64)
	pos := Position{Base: strings.Repeat("a", 64), End: 4, Digest: [32]byte{1}}
	writer := ClaimPoll{RecordPosition: true}
	defer writer.Close()
	var reader ClaimPoll
	defer reader.Close()
	if err := writer.TryClaim(ctx, h, pos, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	check := func() {
		if _, err := reader.ResumeClaim(ctx, h, owner, pos); err != ErrNotReady {
			t.Fatal(err)
		}
	}
	check()
	if n := testing.AllocsPerRun(100, check); n != 0 {
		t.Fatalf("pending claim: %v allocations", n)
	}
	newer := pos
	newer.End++
	newer.Digest[0]++
	if err := writer.TryClaim(ctx, h, newer, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	check()
	ticket, err := h.ticket(newer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = 'released' WHERE ticket = ?", ticket); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.ResumeClaim(ctx, h, owner, pos); err != nil || got != newer {
		t.Fatal(got, err)
	}
	if _, err := reader.ResumeClaim(ctx, Handoff{Name: "another", Ledger: db}, owner, newer); err != ErrNotReady {
		t.Fatal(err)
	}
	if _, err := reader.ResumeClaim(ctx, h, strings.Repeat("d", 64), newer); err != ErrNotReady {
		t.Fatal(err)
	}
	if got, err := reader.ResumeClaim(ctx, h, owner, newer); err != nil || got != newer {
		t.Fatal(got, err)
	}
}

func TestResumePollBeforeRegistration(t *testing.T) {
	ctx := t.Context()
	db := vibedb.OpenMemory()
	defer db.Close()
	if err := InitLedger(ctx, db); err != nil {
		t.Fatal(err)
	}
	h := Handoff{Name: "move", Ledger: db}
	owner := strings.Repeat("b", 64)
	old := Position{Base: strings.Repeat("a", 64), End: 4, Digest: [32]byte{1}}
	next := old
	next.End++
	next.Digest[0]++
	writer := ClaimPoll{RecordPosition: true}
	defer writer.Close()
	if err := writer.TryClaim(ctx, h, old, owner); err != ErrNotReady {
		t.Fatal(err)
	}
	var reader ClaimPoll
	defer reader.Close()
	check := func() {
		if _, err := reader.ResumeClaim(ctx, h, owner, next); err != ErrNotReady || !reader.AwaitingRelease() {
			t.Fatal("not waiting", err)
		}
	}
	if _, err := reader.ResumeClaim(ctx, h, owner, next); err != ErrNotReady || reader.AwaitingRelease() {
		t.Fatal("missing ticket", err)
	}
	if err := h.TryClaim(ctx, next, strings.Repeat("c", 64)); err != ErrNotReady {
		t.Fatal(err)
	}
	check()
	if n := testing.AllocsPerRun(100, check); n != 0 {
		t.Fatal("pending repair allocations", n)
	}
	key := "rf3/" + owner
	if got, err := h.state(ctx, key); err != nil || got != old.String() {
		t.Fatal("premature registration", got, err)
	}
	wrong := next
	wrong.Digest[1]++
	set := func(key, value string) {
		if _, err := db.Exec(ctx, "UPDATE vibedb_handoffs SET holder = ? WHERE ticket = ?", value, key); err != nil {
			t.Fatal(err)
		}
	}
	set(key, wrong.String())
	if _, err := reader.ResumeClaim(ctx, h, owner, next); err != errWAL || reader.AwaitingRelease() {
		t.Fatal("conflict", err)
	}
	set(key, old.String())
	check()
	ticket, _ := h.ticket(next)
	set(ticket, "released")
	if got, err := reader.ResumeClaim(ctx, h, owner, next); err != nil || got != next || reader.AwaitingRelease() {
		t.Fatal(got, err)
	}
	if got, err := h.ClaimedPosition(ctx, owner); err != nil || got != next {
		t.Fatal(got, err)
	}
}

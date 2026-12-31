package driver

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// Reuse caller storage but begin each iteration as a new connection would.
func BenchmarkFirstWriteTurn(b *testing.B) {
	d := new(database)
	c := &conn{db: d}
	ctx := &cooperativeContext{backgroundContext, new(query.CancelFlag)}
	for _, name := range []string{"Leader", "Handoff"} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			t := &c.turn
			var next writeTurn
			for b.Loop() {
				*t = writeTurn{}
				t.set(c, ctx, nil, nil, nil)
				lead := d.turns.join(t)
				if name == "Handoff" {
					if !lead {
						b.Fatal("missing leader")
					}
					next = writeTurn{}
					next.set(c, ctx, nil, nil, nil)
					if d.turns.join(&next) {
						b.Fatal("two leaders")
					}
					d.turns.pass()
					if sig, err := d.awaitTurn(&next); err != nil || sig != turnLead {
						b.Fatal(sig, err)
					}
				}
				d.turns.pass()
			}
		})
	}
}

func TestWriteTurnWaiterReuse(t *testing.T) {
	d := new(database)
	c := &conn{db: d}
	var follower writeTurn
	ctx := &cooperativeContext{backgroundContext, new(query.CancelFlag)}
	assertZeroAllocs(t, "first leader", 100, func() {
		c.turn = writeTurn{}
		c.turn.set(c, ctx, nil, nil, nil)
		if !d.turns.join(&c.turn) || c.turn.waiter != nil {
			t.Fatal("leader borrowed waiter")
		}
		d.turns.pass()
	})
	// Each new follower must be able to use the previous one's waiter,
	// including the timer used for cooperative cancellation.
	assertZeroAllocs(t, "first queued write with idle waiter", 100, func() {
		follower = writeTurn{}
		follower.set(c, ctx, nil, nil, nil)
		if !d.turns.join(&c.turn) || d.turns.join(&follower) {
			t.Fatal("invalid queue")
		}
		d.turns.pass()
		signal, err := d.awaitTurn(&follower)
		if err != nil || signal != turnLead || follower.waiter != nil {
			t.Fatalf("promotion: %d %v", signal, err)
		}
		d.turns.pass()
	})
}

func TestWriteTurnWaiterCancellation(t *testing.T) {
	d := new(database)
	c := &conn{db: d}
	var follower writeTurn
	if !d.turns.join(&c.turn) {
		t.Fatal("missing leader")
	}
	for _, mode := range []string{"done", "flag", "claimed"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(backgroundContext)
			defer cancel()
			var flag query.CancelFlag
			if mode == "flag" {
				ctx = withCooperativeCancellation(ctx, &flag)
				flag.Cancel()
			} else {
				cancel()
			}
			follower.set(c, ctx, nil, nil, nil)
			if d.turns.join(&follower) {
				t.Fatal("missing leader")
			}
			if mode == "claimed" {
				d.turns.mu.Lock()
				taken := d.turns.pop()
				d.turns.mu.Unlock()
				go func() { taken.notify(turnRan) }()
			}
			sig, err := d.awaitTurn(&follower)
			switch mode {
			case "done":
				if err != context.Canceled {
					t.Fatalf("cancel: %v", err)
				}
			case "flag":
				if err != query.ErrCanceled {
					t.Fatalf("cancel flag: %v", err)
				}
			case "claimed":
				if err != nil || sig != turnRan {
					t.Fatalf("claimed: %v %v", sig, err)
				}
			}
			if d.turns.head != nil || d.turns.tail != nil || follower.waiter != nil {
				t.Fatal("queued waiter retained")
			}
			w := d.mu.idle.Get()
			if w == nil || w.prev != nil || w.next != nil || len(w.wake) != 0 {
				t.Fatal("dirty idle waiter")
			}
			if mode == "done" && w.timer != nil {
				t.Fatal("ordinary context armed a timer")
			}
			d.mu.idle.Put(w)
		})
	}
	d.turns.pass()
}

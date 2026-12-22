package distributedtxn

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestWroteSince(t *testing.T) {
	ctx := t.Context()
	coord, err := NewInteractiveCoordinator(InteractiveConfig{
		Clock: hlc.NewClock(nil, hlc.DefaultMaxOffset), Decisions: NewMemoryDecisionStore(),
		Participants: NewMemoryParticipantStore(), Isolation: IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	do := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	expect := func(mark, key string, want bool) {
		t.Helper()
		if got, err := tx.WroteSince(ctx, mark, 1, []byte(key)); err != nil || got != want {
			t.Fatalf("WroteSince(%s, %s) = %v, %v, want %v", mark, key, got, err, want)
		}
	}
	row := []byte(`{"n":1}`)
	do(tx.Put(ctx, 1, []byte("before"), row))
	do(tx.Put(ctx, 1, []byte("again"), row))
	do(tx.Savepoint(ctx, "a"))
	do(tx.Put(ctx, 1, []byte("again"), row))
	do(tx.Put(ctx, 1, []byte("between"), row))
	do(tx.Savepoint(ctx, "b"))
	do(tx.Put(ctx, 1, []byte("after"), row))
	do(tx.Delete(ctx, 1, []byte("gone")))

	expect("a", "before", false)
	expect("a", "again", true)
	expect("a", "between", true)
	expect("a", "after", true)
	expect("a", "gone", true)
	expect("a", "never", false)
	expect("b", "between", false)
	expect("b", "after", true)
	if got, err := tx.WroteSince(ctx, "a", 2, []byte("after")); err != nil || got {
		t.Fatalf("a shard without writes: %v, %v", got, err)
	}
	if _, err := tx.WroteSince(ctx, "c", 1, []byte("after")); !errors.Is(err, ErrSavepointNotFound) {
		t.Fatalf("unknown savepoint: %v", err)
	}
	do(tx.RollbackTo(ctx, "a"))
	expect("a", "again", false)
	expect("a", "after", false)

	key := []byte("before")
	if n := testing.AllocsPerRun(100, func() {
		if _, err := tx.WroteSince(ctx, "a", 1, key); err != nil {
			t.Error(err)
		}
	}); n != 0 {
		t.Fatalf("WroteSince allocates %v times", n)
	}
}

package distributedtxn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/spill"
)

func TestWideInteractiveCommit(t *testing.T) {
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ctx := t.Context()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	const groups = 513
	for i := 1; i <= groups; i++ {
		if err := tx.Put(ctx, uint64(i), []byte("k"), binary.LittleEndian.AppendUint32(nil, uint32(i))); err != nil {
			t.Fatalf("group %d: %v", i, err)
		}
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	read, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback(ctx)
	for i := groups; i >= 1; i-- {
		got, ok, err := read.Read(ctx, uint64(i), []byte("k"))
		if err != nil || !ok || len(got) != 4 || binary.LittleEndian.Uint32(got) != uint32(i) {
			t.Fatalf("group %d: %x %v", i, got, err)
		}
	}
	if err := read.Put(ctx, 1, []byte("other"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := read.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkWideWorkspace(b *testing.B) {
	for _, n := range []int{8, 256, 1024} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Decisions: NewMemoryDecisionStore(), Participants: NewMemoryParticipantStore(), Isolation: IsolationSerializable})
			if err != nil {
				b.Fatal(err)
			}
			var dst InteractiveTxn
			k, v := []byte("k"), []byte("v")
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := c.BeginInto(ctx, BeginOptions{}, &dst); err != nil {
					b.Fatal(err)
				}
				for i := 1; i <= n; i++ {
					if err := dst.Put(ctx, uint64(i), k, v); err != nil {
						b.Fatal(err)
					}
				}
				if err := dst.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkInteractiveKeyTracking(b *testing.B) {
	for _, n := range []int{64, 256, 4096, 65537} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Decisions: NewMemoryDecisionStore(), Participants: NewMemoryParticipantStore(), Isolation: IsolationSerializable})
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			var tx InteractiveTxn
			var k [8]byte
			b.ReportAllocs()
			for b.Loop() {
				if err := c.BeginInto(ctx, BeginOptions{}, &tx); err != nil {
					b.Fatal(err)
				}
				for i := range n {
					binary.LittleEndian.PutUint64(k[:], uint64(i))
					if err := tx.Put(ctx, 1, k[:], k[:]); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// A key beyond both the in-memory prefix and the participant cache size
// must still be checked when another transaction inserts it before commit.
func TestSerializableSpilledReadConflict(t *testing.T) {
	if !spill.Supported {
		t.Skip("requires spill support")
	}
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	c.cfg.ScratchDir = t.TempDir()
	ctx := t.Context()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var key [8]byte
	for i := range 65537 {
		binary.LittleEndian.PutUint64(key[:], uint64(i))
		if _, ok, err := tx.Read(ctx, 1, key[:]); err != nil || ok {
			t.Fatalf("read %d: %v, found %t", i, err, ok)
		}
	}
	if tx.ws.sp == nil || tx.readKeys != 65537 {
		t.Fatalf("tracked %d reads", tx.readKeys)
	}
	if err := tx.Put(ctx, 1, []byte("other"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	other, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback(ctx)
	if err := other.Put(ctx, 1, key[:], []byte("insert")); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("commit after conflicting insert: %v", err)
	}
}

func TestKeyIndexCollisionRollback(t *testing.T) {
	var x keyIndex
	x.slots = make([]keySlot, 32)
	key := []byte("target")
	h := wsKeyHash(key)
	for i := range 22 {
		x.place(keySlot{h, i})
		x.used++
	}
	get := func(i int) []byte {
		if i == 21 {
			return key
		}
		return nil
	}
	for i := range 21 {
		if err := x.remove(key, i); err != nil {
			t.Fatal(err)
		}
		if n, ok := x.find(key, get); !ok || n != 21 {
			t.Fatalf("lost target after deletion %d", i)
		}
	}
}

func TestKeyIndexRollbackAcrossSpill(t *testing.T) {
	if !spill.Supported {
		t.Skip("requires spill support")
	}
	ws := txnWorkspace{scratchDir: t.TempDir()}
	defer ws.reset()
	var idx keyIndex
	key := func(n int) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(n)) }
	for i := range wsSpillEntries + 2 {
		if err := idx.insert(&ws, key(i), i); err != nil {
			t.Fatal(err)
		}
	}
	if idx.used != wsSpillEntries || idx.idx.Len() != 2 {
		t.Fatal("spill rewrote the heap prefix")
	}
	for i := wsSpillEntries + 1; i >= wsSpillEntries-2; i-- {
		if err := idx.remove(key(i), i); err != nil {
			t.Fatal(err)
		}
		if _, ok := idx.find(key(i), key); ok {
			t.Fatalf("removed key %d is visible", i)
		}
	}
	for i := wsSpillEntries - 2; i < wsSpillEntries+2; i++ {
		if err := idx.insert(&ws, key(i), i); err != nil {
			t.Fatal(err)
		}
	}
	for i := wsSpillEntries - 3; i < wsSpillEntries+2; i++ {
		if got, ok := idx.find(key(i), key); !ok || got != i {
			t.Fatalf("key %d resolved to %d (%v)", i, got, ok)
		}
	}
}

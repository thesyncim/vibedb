package distributedtxn

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/spill"
)

func BenchmarkInteractiveKeyTrackingWarm(b *testing.B) {
	for _, n := range []int{4096, 65537} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, err := NewInteractiveCoordinator(InteractiveConfig{Clock: hlc.NewClock(nil, 0), Decisions: NewMemoryDecisionStore(), Participants: NewMemoryParticipantStore(), Isolation: IsolationSerializable})
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			var tx InteractiveTxn
			var k [8]byte
			b.ReportAllocs()
			run := func() {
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
			for range 3 {
				run()
			}
			for b.Loop() {
				run()
			}
		})
	}
}

func TestWritePrefixIsolation(t *testing.T) {
	idleWritePrefix.Store(nil)
	defer idleWritePrefix.Store(nil)
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for epoch := range 3 {
		var tx InteractiveTxn
		check(c.BeginInto(ctx, BeginOptions{}, &tx))
		var k [8]byte
		for i := range 4096 {
			if i == 200 {
				if tx.ws.writeLog.Len() != 0 {
					t.Fatal("unneeded undo")
				}
				check(tx.Savepoint(context.Background(), "before"))
			}
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			check(tx.Put(ctx, 1, k[:], []byte{byte(epoch)}))
		}
		other, err := c.Begin(ctx)
		check(err)
		for i := range 400 {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			check(other.Put(ctx, 1, k[:], []byte{42}))
		}
		check(tx.RollbackTo(context.Background(), "before"))
		check(tx.ReleaseSavepoint(context.Background(), "before"))
		for _, i := range []int{0, 199, 200, 399, 4095} {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			v, ok, err := tx.Read(ctx, 1, k[:])
			check(err)
			if ok != (i < 200) || ok && (len(v) != 1 || v[0] != byte(epoch)) {
				t.Fatalf("epoch %d key %d got %v found %t", epoch, i, v, ok)
			}
		}
		if tx.ws.readLog.Len() != 0 || tx.ws.writeLog.Len() != 0 {
			t.Fatal("unexpected undo after release")
		}
		check(tx.Rollback(ctx))
		binary.LittleEndian.PutUint64(k[:], 399)
		v, ok, err := other.Read(ctx, 1, k[:])
		check(err)
		if !ok || len(v) != 1 || v[0] != 42 {
			t.Fatalf("other writer lost value %v", v)
		}
		check(other.Rollback(ctx))
	}
}
func TestWritePrefixBound(t *testing.T) {
	if !spill.Supported {
		t.Skip("requires spill support")
	}
	idleWritePrefix.Store(nil)
	defer idleWritePrefix.Store(nil)
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ctx := t.Context()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var k [8]byte
	for i := range 65537 {
		binary.LittleEndian.PutUint64(k[:], uint64(i))
		if err := tx.Put(ctx, 1, k[:], k[:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	p := idleWritePrefix.Swap(nil)
	if p == nil {
		t.Fatal("no prefix")
	}
	bytes := cap(p.arena) + cap(p.writes)*int(unsafe.Sizeof(stagedWrite{})) + cap(p.slots)*int(unsafe.Sizeof(keySlot{}))
	t.Logf("idle backing arrays %d bytes", bytes)
	if bytes > 5<<20 || cap(p.arena) > maxIdleArena || cap(p.writes) > wsSpillEntries {
		t.Fatalf("unbounded reuse %d", bytes)
	}
}

func TestActiveShardOverflowReuse(t *testing.T) {
	c, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	var tx [3]InteractiveTxn
	for i := range tx {
		c.registerActive(uint64(1+i*activeTxnShards), &tx[i], hlc.Timestamp{})
	}
	c.unregisterActive(1)
	c.registerActive(1+3*activeTxnShards, &tx[0], hlc.Timestamp{})
	if got := c.ActiveTxnCount(); got != 3 {
		t.Fatal(got)
	}
	for i := 1; i <= 3; i++ {
		c.unregisterActive(uint64(1 + i*activeTxnShards))
	}
	if got := c.ActiveTxnCount(); got != 0 {
		t.Fatal(got)
	}
}

func TestWideDirectoryReuse(t *testing.T) {
	idleDirectory.Store(nil)
	defer idleDirectory.Store(nil)
	var a, b txnWorkspace
	for epoch, n := range []int{1024, 257, 1024, 2700, 512} {
		for i := range n {
			id := uint64(1 + epoch*3000 + i)
			if got := a.getOrCreateGroup(id); got != i {
				t.Fatalf("group %d: index %d", id, got)
			}
		}
		for i := range n {
			if got := a.findGroup(uint64(1 + epoch*3000 + i)); got != i {
				t.Fatal(i, got)
			}
		}
		if a.findGroup(0) != -1 || epoch > 0 && a.findGroup(1) != -1 {
			t.Fatal("stale directory")
		}
		a.reset()
		if cap(a.groups) > 384 || a.groupIndex.len() != 0 {
			t.Fatal("retained wide directory")
		}
		a, b = b, a
	}
}

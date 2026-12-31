package driver

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibekit/bytemap"
)

func makeBenchKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = fmt.Appendf(nil, "pk:%012d", i)
	}
	return keys
}

func makeBenchDBAndTable() (*database, *table) {
	d := &database{}
	tbl := &table{}
	tbl.conflicts.begin()
	return d, tbl
}

func resetPendingConflictsForTest() {
	pendingConflictsMu.Lock()
	clear(pendingConflictsBuf)
	pendingConflictsBuf = pendingConflictsBuf[:0]
	pendingConflictsArena = pendingConflictsArena[:0]
	pendingConflictsNonEmpty.Store(false)
	pendingConflictsMu.Unlock()
}

func TestPendingConflictZeroAlloc(t *testing.T) {
	d, tbl := makeBenchDBAndTable()
	keys := makeBenchKeys(64)
	resetPendingConflictsForTest()
	defer resetPendingConflictsForTest()

	// Warm up backing buffers so steady-state enqueue + drain does zero allocations.
	for _, k := range keys {
		d.enqueuePendingConflict(tbl, k, nil, 0)
	}
	d.drainPendingConflictsLocked()

	single := testing.AllocsPerRun(200, func() {
		d.enqueuePendingConflict(tbl, keys[0], nil, 0)
		d.drainPendingConflictsLocked()
	})
	if single != 0 {
		t.Fatalf("single enqueue+drain allocs = %.2f, want 0.00", single)
	}

	batch := testing.AllocsPerRun(100, func() {
		for _, k := range keys {
			d.enqueuePendingConflict(tbl, k, nil, 0)
		}
		d.drainPendingConflictsLocked()
	})
	if batch != 0 {
		t.Fatalf("batch-64 enqueue+drain allocs = %.2f, want 0.00", batch)
	}
}

func TestPendingConflictArenaCompactionAndMultiDB(t *testing.T) {
	d1, t1 := makeBenchDBAndTable()
	d2, t2 := makeBenchDBAndTable()
	resetPendingConflictsForTest()
	defer resetPendingConflictsForTest()

	// Enqueue interleaved keys across two databases.
	kA := []byte("alpha-key-0001")
	kB := []byte("beta-key-0002-longer")
	kC := []byte("gamma-key-0003")
	kD := []byte("delta-key-0004-extra-bytes")
	d1.enqueuePendingConflict(t1, kA, nil, 0)
	d2.enqueuePendingConflict(t2, kB, nil, 0)
	d1.enqueuePendingConflict(t1, kC, nil, 0)
	d2.enqueuePendingConflict(t2, kD, nil, 0)

	// Mutating caller slice must not affect queued arena bytes.
	kCopy := append([]byte(nil), kB...)
	kB[0] = 'X'
	if !d2.hasPendingConflictKey(t2, string(kCopy)) {
		t.Fatal("queued key aliased caller buffer")
	}

	// Draining d1 must compact d2's keys cleanly in-place.
	d1.drainPendingConflictsLocked()
	if d1.hasPendingConflictKey(t1, string(kA)) || d1.hasPendingConflictKey(t1, string(kC)) {
		t.Fatal("d1 keys remained after drain")
	}
	if !d2.hasPendingConflictKey(t2, string(kCopy)) || !d2.hasPendingConflictKey(t2, string(kD)) {
		t.Fatal("d2 keys corrupted after d1 drain compaction")
	}
	pendingConflictsMu.Lock()
	gotLen := len(pendingConflictsArena)
	wantLen := len(kCopy) + len(kD)
	pendingConflictsMu.Unlock()
	if gotLen != wantLen {
		t.Fatalf("pendingConflictsArena len = %d after compaction, want %d", gotLen, wantLen)
	}

	d2.drainPendingConflictsLocked()
	pendingConflictsMu.Lock()
	finalBuf, finalArena := len(pendingConflictsBuf), len(pendingConflictsArena)
	pendingConflictsMu.Unlock()
	if finalBuf != 0 || finalArena != 0 {
		t.Fatalf("after full drain buf=%d arena=%d, want 0/0", finalBuf, finalArena)
	}
}

func TestPendingConflictDrainOverflowsLocalChunks(t *testing.T) {
	d, tbl := makeBenchDBAndTable()
	rev := tbl.conflicts.begin()
	resetPendingConflictsForTest()
	defer resetPendingConflictsForTest()

	const n = 200
	keys := makeBenchKeys(n)
	for _, k := range keys {
		d.enqueuePendingConflict(tbl, k, nil, 0)
	}
	d.drainPendingConflictsLocked()

	for _, k := range keys {
		if _, _, conflict := tbl.conflicts.conflict(rev, []string{string(k)}); !conflict {
			t.Fatalf("missing conflict record for key %q after multi-chunk drain", k)
		}
	}
	// Also test single key larger than stack localArena (4096 bytes).
	big := bytes.Repeat([]byte("z"), 5000)
	d.enqueuePendingConflict(tbl, big, nil, 0)
	d.enqueuePendingConflict(tbl, keys[0], nil, 0)
	d.drainPendingConflictsLocked()
	if _, _, conflict := tbl.conflicts.conflict(rev, []string{string(big)}); !conflict {
		t.Fatal("missing conflict record for oversized key")
	}
}

func TestCopyBulkPendingConflictArena(t *testing.T) {
	_, tbl := makeBenchDBAndTable()
	rev := tbl.conflicts.begin()
	var pb widePartitionBuf
	keys := makeBenchKeys(128)
	for _, k := range keys {
		start := uint32(len(pb.keyArena))
		pb.keyArena = append(pb.keyArena, k...)
		pb.keySpans = append(pb.keySpans, wideKeySpan{start: start, end: uint32(len(pb.keyArena))})
	}
	pb.appendPendingConflictSpans()
	extra := []byte("extra-key-after-spans")
	pb.keyArena = append(pb.keyArena[:0], extra...)
	pb.keySpans = append(pb.keySpans[:0], wideKeySpan{end: uint32(len(extra))})
	pb.appendPendingConflictSpans()

	if pb.Len() != len(keys)+1 {
		t.Fatalf("pb.Len() = %d, want %d", pb.Len(), len(keys)+1)
	}
	for i, k := range keys {
		if !bytes.Equal(pb.Key(i), k) {
			t.Fatalf("pb.Key(%d) = %q, want %q", i, pb.Key(i), k)
		}
	}
	if !bytes.Equal(pb.Key(len(keys)), extra) {
		t.Fatalf("pb.Key(last) = %q, want %q", pb.Key(len(keys)), extra)
	}
	tbl.conflicts.recordBinary(&pb)
	pb.resetPendingConflictKeys()
	if pb.Len() != 0 || len(pb.pendingConflictArena) != 0 {
		t.Fatalf("reset left len=%d arena=%d", pb.Len(), len(pb.pendingConflictArena))
	}
	if _, _, conflict := tbl.conflicts.conflict(rev, []string{string(extra)}); !conflict {
		t.Fatal("expected recorded conflict for extra key")
	}
}

func TestMemoryAccessTouchedReuse(t *testing.T) {
	var a memoryAccess
	k1, k2 := []byte("k1"), []byte("k2")
	a.undo = append(a.undo, memoryUndo{key: "k1"})
	touched := make([]bool, 2)
	if err := a.Touched(context.Background(), tableaccess.Mark{}, [][]byte{k1, k2}, touched); err != nil {
		t.Fatal(err)
	}
	if !touched[0] || touched[1] {
		t.Fatalf("round1 touched = %v, want [true false]", touched)
	}
	a.forget()
	a.undo = append(a.undo, memoryUndo{key: "k2"})
	if err := a.Touched(context.Background(), tableaccess.Mark{}, [][]byte{k1, k2}, touched); err != nil {
		t.Fatal(err)
	}
	if touched[0] || !touched[1] {
		t.Fatalf("round2 touched = %v, want [false true]", touched)
	}
}

func BenchmarkPendingConflictEnqueueDrain1(b *testing.B) {
	d, tbl := makeBenchDBAndTable()
	key := []byte("pk:000000000042")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		d.enqueuePendingConflict(tbl, key, nil, 0)
		d.drainPendingConflictsLocked()
	}
}

func BenchmarkPendingConflictEnqueueDrain64(b *testing.B) {
	d, tbl := makeBenchDBAndTable()
	keys := makeBenchKeys(64)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for _, k := range keys {
			d.enqueuePendingConflict(tbl, k, nil, 0)
		}
		d.drainPendingConflictsLocked()
	}
}

func BenchmarkPendingConflictHasKey(b *testing.B) {
	d, tbl := makeBenchDBAndTable()
	keys := makeBenchKeys(32)
	for _, k := range keys {
		d.enqueuePendingConflict(tbl, k, nil, 0)
	}
	defer d.drainPendingConflictsLocked()
	target := string(keys[len(keys)-1])
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if !d.hasPendingConflictKey(tbl, target) {
			b.Fatal("expected hit")
		}
	}
}

func BenchmarkCopyBulkPendingConflictKeys(b *testing.B) {
	_, tbl := makeBenchDBAndTable()
	keys := makeBenchKeys(1024)
	var pb widePartitionBuf
	for _, k := range keys {
		start := uint32(len(pb.keyArena))
		pb.keyArena = append(pb.keyArena, k...)
		pb.keySpans = append(pb.keySpans, wideKeySpan{start: start, end: uint32(len(pb.keyArena))})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		pb.appendPendingConflictSpans()
		tbl.conflicts.recordBinary(&pb)
		pb.resetPendingConflictKeys()
	}
}

func BenchmarkMemoryAccessTouched(b *testing.B) {
	keys := makeBenchKeys(256)
	strKeys := make([]string, len(keys))
	for i, k := range keys {
		strKeys[i] = string(k)
	}
	touched := make([]bool, len(keys))
	var a memoryAccess
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for _, ks := range strKeys {
			a.undo = append(a.undo, memoryUndo{key: ks})
		}
		if err := a.Touched(context.Background(), tableaccess.Mark{}, keys, touched); err != nil {
			b.Fatal(err)
		}
		a.forget()
	}
}

func BenchmarkJoinTargetsSeen(b *testing.B) {
	keys := makeBenchKeys(256)
	var j joinTargets
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if j.seen == nil {
			j.seen = bytemap.NewSet(0)
		} else {
			j.seen.Reset()
		}
		for _, k := range keys {
			j.seen.Add(k)
		}
		j.end()
	}
}

func BenchmarkTxWriteSetHasBytes(b *testing.B) {
	keys := makeBenchKeys(256)
	var w txWriteSet
	for _, k := range keys {
		w.insert(string(k), &txMutation{})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if !w.hasBytes(keys[i&255]) {
			b.Fatal("expected hit")
		}
	}
}

func BenchmarkCaptureInsertAt(b *testing.B) {
	keys := makeBenchKeys(256)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var m mutationImages
		for _, k := range keys {
			if m.at == nil || !m.at.Has(k) {
				m.add(k, mutationImage{key: k})
			}
		}
		for _, k := range keys {
			if _, ok := m.at.Get(k); !ok {
				b.Fatal("expected hit")
			}
		}
	}
}

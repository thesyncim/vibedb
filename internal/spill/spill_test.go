package spill

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"

	"runtime"
	"testing"
)

func newTestFile(t *testing.T) *File {
	t.Helper()
	if !Supported {
		t.Skip("spill unsupported")
	}
	f, err := Create(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func TestLogKeepsRecordsAcrossRegions(t *testing.T) {
	f := newTestFile(t)
	log := NewLog(f)
	var refs []Ref
	var want [][]byte
	for i := 0; i < 5000; i++ {
		rec := bytes.Repeat([]byte{byte(i)}, 1+i%2000)
		ref, err := log.Append(rec)
		if err != nil {
			t.Fatal(err)
		}
		refs, want = append(refs, ref), append(want, rec)
	}
	big := bytes.Repeat([]byte{7}, 3*logRegionMin+5)
	ref, err := log.Append(big)
	if err != nil {
		t.Fatal(err)
	}
	refs, want = append(refs, ref), append(want, big)
	for i, ref := range refs {
		if !bytes.Equal(log.Get(ref), want[i]) {
			t.Fatalf("record %d differs", i)
		}
	}
	if empty, err := log.Append(nil); err != nil || log.Get(empty) != nil {
		t.Fatalf("empty record: %v", err)
	}
}

func TestArraySetTruncate(t *testing.T) {
	f := newTestFile(t)
	a := NewArray(f, 24)
	rec := make([]byte, 24)
	const n = 3*arrayRegionRecords + 11
	for i := uint64(0); i < n; i++ {
		binary.LittleEndian.PutUint64(rec, i)
		if got, err := a.Append(rec); err != nil || got != i {
			t.Fatalf("append %d: %d %v", i, got, err)
		}
	}
	binary.LittleEndian.PutUint64(rec, 999)
	if err := a.Set(arrayRegionRecords+1, rec); err != nil {
		t.Fatal(err)
	}
	for i := uint64(0); i < n; i++ {
		want := i
		if i == arrayRegionRecords+1 {
			want = 999
		}
		if got := binary.LittleEndian.Uint64(a.Get(i)); got != want {
			t.Fatalf("record %d = %d, want %d", i, got, want)
		}
	}
	a.Truncate(5)
	binary.LittleEndian.PutUint64(rec, 42)
	if got, err := a.Append(rec); err != nil || got != 5 || binary.LittleEndian.Uint64(a.Get(5)) != 42 {
		t.Fatalf("append after truncate: %d %v", got, err)
	}
	if _, err := a.Append(make([]byte, 3)); err == nil {
		t.Fatal("a short record was accepted")
	}
}

func TestIndexFindDeleteGrow(t *testing.T) {
	f := newTestFile(t)
	x := NewIndex(f)
	keys := NewArray(f, 8)
	seed := maphash.MakeSeed()
	hash := func(k uint64) uint64 {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], k)
		// Fold to few distinct hashes to exercise collisions.
		return maphash.Bytes(seed, b[:]) & 0xffff
	}
	var b [8]byte
	const n = 50000
	for k := uint64(0); k < n; k++ {
		binary.LittleEndian.PutUint64(b[:], k*7)
		ord, err := keys.Append(b[:])
		if err != nil {
			t.Fatal(err)
		}
		if err := x.Insert(hash(k*7), ord); err != nil {
			t.Fatal(err)
		}
	}
	find := func(k uint64) (uint64, bool) {
		return x.Find(hash(k), func(ord uint64) bool { return binary.LittleEndian.Uint64(keys.Get(ord)) == k })
	}
	for k := uint64(0); k < n; k++ {
		if ord, ok := find(k * 7); !ok || ord != k {
			t.Fatalf("find %d: %d %v", k*7, ord, ok)
		}
	}
	if _, ok := find(3); ok {
		t.Fatal("found an absent key")
	}
	for k := uint64(0); k < n; k += 2 {
		if err := x.Delete(hash(k*7), k); err != nil {
			t.Fatal(err)
		}
	}
	for k := uint64(0); k < n; k++ {
		if _, ok := find(k * 7); ok != (k%2 == 1) {
			t.Fatalf("after delete, find %d = %v", k*7, ok)
		}
	}
	if x.Len() != n/2 {
		t.Fatalf("len %d", x.Len())
	}
}

func TestWriteFailurePoisons(t *testing.T) {
	f := newTestFile(t)
	log := NewLog(f)
	writeHook = func(*fileHandle, []byte, int64) (int, error) { return 0, errors.New("disk full") }
	_, err := log.Append([]byte("x"))
	if err == nil {
		err = log.Flush()
	}
	writeHook = nil
	if err == nil {
		t.Fatal("the failed write succeeded")
	}
	if _, err := log.Append([]byte("y")); err == nil || f.Err() == nil {
		t.Fatal("a poisoned file accepted a write")
	}
}

// TestHeapStaysFlat writes far more than the heap growth it allows.
func TestHeapStaysFlat(t *testing.T) {
	if testing.Short() {
		t.Skip("large spill")
	}
	f := newTestFile(t)
	log := NewLog(f)
	x := NewIndex(f)
	refs := NewArray(f, 16)
	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	value := bytes.Repeat([]byte{1}, 200)
	var rec [16]byte
	const n = 1_000_000
	for i := 0; i < n; i++ {
		key := fmt.Appendf(nil, "key-%09d", i)
		ref, err := log.Append(append(key, value...))
		if err != nil {
			t.Fatal(err)
		}
		binary.LittleEndian.PutUint32(rec[:4], ref.Region)
		binary.LittleEndian.PutUint32(rec[4:8], ref.Len)
		binary.LittleEndian.PutUint64(rec[8:], ref.Off)
		ord, err := refs.Append(rec[:])
		if err != nil {
			t.Fatal(err)
		}
		if err := x.Insert(uint64(i)*0x9e3779b97f4a7c15, ord); err != nil {
			t.Fatal(err)
		}
	}
	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	grew := int64(after.HeapInuse) - int64(before.HeapInuse)
	t.Logf("file %d MiB, heap growth %d KiB", f.Size()>>20, grew>>10)
	if grew > 8<<20 {
		t.Fatalf("heap grew %d bytes for a %d-byte spill", grew, f.Size())
	}
}

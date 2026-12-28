package spill

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func TestCoalescedWritesReduceSyscallsAndZeroLeak(t *testing.T) {
	if !Supported {
		t.Skip("spill unsupported")
	}
	before := memlife.Snapshot()
	dir := t.TempDir()

	var pwrites int
	writeHook = func(h *fileHandle, b []byte, off int64) (int, error) {
		pwrites++
		return h.WriteAt(b, off)
	}
	defer func() { writeHook = nil }()

	f, err := Create(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		memlife.AssertDeltaZero(t, before, memlife.TagSpill)
	}()

	log := NewLog(f)
	arr := NewArray(f, 24)
	defer func() {
		log.Reset(nil)
		arr.Reset(nil, 24)
	}()

	const n = 4000
	refs := make([]Ref, n)
	payload := make([]byte, 256)
	var rec [24]byte
	for i := range n {
		binary.LittleEndian.PutUint32(payload[:4], uint32(i))
		for j := 4; j < len(payload); j++ {
			payload[j] = byte(i + j)
		}
		ref, err := log.Append(payload)
		if err != nil {
			t.Fatal(err)
		}
		refs[i] = ref
		binary.LittleEndian.PutUint32(rec[0:4], ref.Region)
		binary.LittleEndian.PutUint32(rec[4:8], ref.Len)
		binary.LittleEndian.PutUint64(rec[8:16], ref.Off)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(i))
		if _, err := arr.Append(rec[:]); err != nil {
			t.Fatal(err)
		}
	}

	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := arr.Flush(); err != nil {
		t.Fatal(err)
	}
	// 1 MiB in Log (4 x 256 KiB) + 96 KiB in Array (1 x 96 KiB) = 5 pwrites.
	// Uncoalesced writes would perform 8,000 pwrites.
	if pwrites > 8 {
		t.Fatalf("got %d pwrite calls for coalesced 1 MiB log + 96 KiB array, want <= 8", pwrites)
	}

	// Verify exact round-trip including auto-flush after un-flushed tail and
	// an oversized record bypassing the write buffer.
	big := bytes.Repeat([]byte{0x5a}, writeBufBytes+123)
	bigRef, err := log.Append(big)
	if err != nil {
		t.Fatal(err)
	}
	tail := []byte("tail-after-big")
	tailRef, err := log.Append(tail)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(log.Get(tailRef), tail) {
		t.Fatal("tail record mismatch after auto-flush")
	}
	if !bytes.Equal(log.Get(bigRef), big) {
		t.Fatal("oversized record mismatch")
	}
	for i := range n {
		got := log.Get(refs[i])
		if len(got) != 256 || binary.LittleEndian.Uint32(got[:4]) != uint32(i) || got[255] != byte(i+255) {
			t.Fatalf("log record %d corrupted", i)
		}
		gotRec := arr.Get(uint64(i))
		if binary.LittleEndian.Uint64(gotRec[16:24]) != uint64(i) {
			t.Fatalf("array record %d corrupted", i)
		}
	}

	// Exercise Truncate inside buffered tail and across region boundary.
	arr.Truncate(n - 10)
	binary.LittleEndian.PutUint64(rec[16:24], 777)
	if idx, err := arr.Append(rec[:]); err != nil || idx != n-10 {
		t.Fatalf("append after truncate: idx=%d err=%v", idx, err)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 10)[16:24]); got != 777 {
		t.Fatalf("record after truncate = %d, want 777", got)
	}
	// Trigger Set auto-flush against buffered tail.
	binary.LittleEndian.PutUint64(rec[16:24], 888)
	if _, err := arr.Append(rec[:]); err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint64(rec[16:24], 999)
	if err := arr.Set(n-10, rec[:]); err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 10)[16:24]); got != 999 {
		t.Fatalf("record after Set = %d, want 999", got)
	}
	if got := binary.LittleEndian.Uint64(arr.Get(n - 9)[16:24]); got != 888 {
		t.Fatalf("buffered tail record after Set = %d, want 888", got)
	}
}

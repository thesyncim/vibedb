package memlife

import (
	"bytes"
	"fmt"
	"testing"
)

func TestByteVecBasicEmptyAndGrowth(t *testing.T) {
	var v ByteVec
	if v.Len() != 0 || v.ByteLen() != 0 {
		t.Fatalf("zero ByteVec len=%d bytes=%d, want 0/0", v.Len(), v.ByteLen())
	}
	if v.At(0) != nil || v.At(-1) != nil {
		t.Fatal("At on empty ByteVec returned non-nil")
	}

	items := []string{"", "alpha", "", "beta-gamma-delta", "", "x"}
	for _, s := range items {
		if len(s)%2 == 0 {
			v.AppendString(s)
		} else {
			v.Append([]byte(s))
		}
	}
	if v.Len() != len(items) {
		t.Fatalf("Len() = %d, want %d", v.Len(), len(items))
	}
	for i, want := range items {
		got := v.At(i)
		if string(got) != want {
			t.Fatalf("At(%d) = %q, want %q", i, got, want)
		}
		if cap(got) != len(got) {
			t.Fatalf("At(%d) not clipped: len=%d cap=%d", i, len(got), cap(got))
		}
	}
	if v.At(len(items)) != nil || v.At(-1) != nil {
		t.Fatal("out-of-bounds At returned non-nil")
	}

	// Force multiple growth doublings and verify every item survives.
	v.Reset()
	if v.Len() != 0 || v.ByteLen() != 0 {
		t.Fatalf("after Reset: len=%d bytes=%d, want 0/0", v.Len(), v.ByteLen())
	}
	var want []string
	for i := range 200 {
		s := fmt.Sprintf("item-%04d-payload", i)
		want = append(want, s)
		v.AppendString(s)
	}
	if v.Len() != len(want) {
		t.Fatalf("Len() = %d, want %d", v.Len(), len(want))
	}
	for i, w := range want {
		if !bytes.Equal(v.At(i), []byte(w)) {
			t.Fatalf("At(%d) = %q, want %q", i, v.At(i), w)
		}
	}
	v.Release()
	v.Release()
	if v.Len() != 0 || v.ByteLen() != 0 {
		t.Fatalf("after Release: len=%d bytes=%d, want 0/0", v.Len(), v.ByteLen())
	}
}

func TestByteVecResetZeroAllocs(t *testing.T) {
	var v ByteVec
	v.Reserve(64, 1024)
	payload := []byte("0123456789abcdef")

	allocs := testing.AllocsPerRun(500, func() {
		v.Reset()
		for range 32 {
			v.Append(payload)
		}
		v.AppendString("tail")
		if len(v.At(0)) != len(payload) {
			t.Fatal("unexpected item length")
		}
	})
	if allocs != 0 {
		t.Fatalf("ByteVec Reset/Append allocs = %v, want 0", allocs)
	}
}

func TestByteVecMmapBackendAndLeakCheck(t *testing.T) {
	Reset()
	defer Reset()
	disable := EnableDebugTracking()
	defer disable()

	before := Snapshot()
	backend := NewMmapBackend()
	defer backend.Close()

	v := NewByteVec(TagByteMap, backend)
	v.Reserve(8, 32)
	if LiveBytes(TagByteMap) == 0 {
		t.Fatal("expected LiveBytes > 0 after mmap Reserve")
	}
	for i := range 100 {
		v.AppendString(fmt.Sprintf("mmap-entry-%04d", i))
	}
	if v.Len() != 100 {
		t.Fatalf("Len() = %d, want 100", v.Len())
	}
	if got := string(v.At(99)); got != "mmap-entry-0099" {
		t.Fatalf("At(99) = %q, want mmap-entry-0099", got)
	}

	// Reset keeps mmap region warm with zero allocations.
	allocs := testing.AllocsPerRun(200, func() {
		v.Reset()
		for range 20 {
			v.AppendString("warm-item")
		}
	})
	if allocs != 0 {
		t.Fatalf("mmap ByteVec Reset/Append allocs = %v, want 0", allocs)
	}

	v.Release()
	v.Release()
	AssertDeltaZero(t, before, TagByteMap)

	// Closed backend falls back safely to Go heap without leaking.
	v.Append([]byte("after-backend-close"))
	if string(v.At(0)) != "after-backend-close" {
		t.Fatalf("fallback At(0) = %q", v.At(0))
	}
	v.Release()
	AssertDeltaZero(t, before, TagByteMap)
}

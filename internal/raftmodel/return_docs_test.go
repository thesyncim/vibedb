package raftmodel

import (
	"bytes"
	"testing"
)

func TestReturnDocsFrameRoundTripAndBounds(t *testing.T) {
	var buf []byte
	var count uint16
	var ok bool
	buf, count, ok = AppendReturnDocEntry(buf, count, 1, 0, []byte(`{"id":1,"v":10}`))
	if !ok || count != 1 {
		t.Fatalf("append 0 failed: count=%d ok=%v", count, ok)
	}
	buf, count, ok = AppendReturnDocEntry(buf, count, 1, 1, []byte(`{"id":2,"v":20}`))
	if !ok || count != 2 {
		t.Fatalf("append 1 failed: count=%d ok=%v", count, ok)
	}
	if !ValidateReturnDocsFrame(buf) {
		t.Fatal("valid ReturnDocs frame rejected")
	}

	// Trailing garbage fails closed.
	bad := append(append([]byte(nil), buf...), 0xff)
	if ValidateReturnDocsFrame(bad) {
		t.Fatal("frame with trailing byte accepted")
	}
	// Truncation fails closed.
	if ValidateReturnDocsFrame(buf[:len(buf)-1]) {
		t.Fatal("truncated frame accepted")
	}
	// Oversized single doc (> 4 KiB) rejected without mutating buf.
	big := make([]byte, MaxNormalApplyReturnDocBytes+1)
	if next, nextCount, ok := AppendReturnDocEntry(buf, count, 1, 2, big); ok || nextCount != count || !bytes.Equal(next, buf) {
		t.Fatalf("oversized doc accepted or mutated dst: ok=%v count=%d", ok, nextCount)
	}

	// Max count (64) accepted, 65th rejected.
	var many []byte
	var n uint16
	for i := uint32(0); i < MaxNormalApplyReturnDocsCount; i++ {
		many, n, ok = AppendReturnDocEntry(many, n, 1, i, []byte(`{}`))
		if !ok {
			t.Fatalf("append %d failed", i)
		}
	}
	if !ValidateReturnDocsFrame(many) {
		t.Fatal("64-entry frame rejected")
	}
	if _, _, ok := AppendReturnDocEntry(many, n, 1, 64, []byte(`{}`)); ok {
		t.Fatal("65th entry accepted")
	}

	// Total frame > 8 KiB rejected cleanly.
	var full []byte
	var fn uint16
	chunk := make([]byte, MaxNormalApplyReturnDocBytes)
	full, fn, ok = AppendReturnDocEntry(full, fn, 1, 0, chunk)
	if !ok {
		t.Fatal("first 4 KiB doc failed")
	}
	if _, _, ok := AppendReturnDocEntry(full, fn, 1, 1, chunk); ok {
		t.Fatal("two 4 KiB docs plus headers should exceed 8 KiB cap")
	}
}

func TestReturnDocsFrameZeroAllocs(t *testing.T) {
	buf := make([]byte, 0, MaxNormalApplyReturnDocsBytes)
	doc := []byte(`{"id":"k1","n":42}`)
	var c NormalApplyBatchCompletions
	// Warm lazy arena once.
	buf, _, _ = AppendReturnDocEntry(buf[:0], 0, 1, 0, doc)
	if err := c.StoreReturnDocs(0, buf); err != nil {
		t.Fatal(err)
	}
	c.Reset()

	allocs := testing.AllocsPerRun(1000, func() {
		buf, _, _ = AppendReturnDocEntry(buf[:0], 0, 1, 0, doc)
		if err := c.StoreReturnDocs(0, buf); err != nil {
			panic(err)
		}
		frame, ok := c.ReturnDocs(0)
		if !ok {
			panic("missing")
		}
		if !ForEachReturnDoc(frame, func(_ uint16, _ uint32, got []byte) bool {
			return len(got) == len(doc)
		}) {
			panic("decode failed")
		}
		c.Reset()
	})
	if allocs != 0 {
		t.Fatalf("ReturnDocs encode/store/decode allocs = %v, want 0", allocs)
	}
}

package corpusio

import "testing"

func TestFlatSetsAndTables(t *testing.T) {
	var s32 U32Set
	if !s32.Add(0) || s32.Add(0) || !s32.Has(0) || s32.Len() != 1 {
		t.Fatalf("U32Set zero key failed")
	}
	for i := uint32(1); i < 500; i++ {
		if !s32.Add(i * 7) {
			t.Fatalf("U32Set add %d failed", i*7)
		}
		if s32.Add(i * 7) {
			t.Fatalf("U32Set dup %d succeeded", i*7)
		}
	}
	if s32.Len() != 500 {
		t.Fatalf("U32Set len=%d want 500", s32.Len())
	}
	for i := uint32(1); i < 500; i++ {
		if !s32.Has(i * 7) {
			t.Fatalf("U32Set missing %d", i*7)
		}
	}
	var out32 []uint32
	out32 = s32.AppendTo(out32)
	if len(out32) != 500 {
		t.Fatalf("U32Set AppendTo len=%d want 500", len(out32))
	}

	var s64 U64Set
	if !s64.Add(0) || !s64.Has(0) || !s64.Delete(0) || s64.Has(0) {
		t.Fatalf("U64Set zero key lifecycle failed")
	}
	for i := uint64(1); i < 600; i++ {
		if !s64.Add(i * 13) {
			t.Fatalf("U64Set add %d failed", i*13)
		}
	}
	for i := uint64(1); i < 600; i += 2 {
		if !s64.Delete(i * 13) {
			t.Fatalf("U64Set delete %d failed", i*13)
		}
	}
	if s64.Len() != 299 {
		t.Fatalf("U64Set len=%d want 299", s64.Len())
	}
	for i := uint64(1); i < 600; i++ {
		want := i%2 == 0
		if got := s64.Has(i * 13); got != want {
			t.Fatalf("U64Set Has(%d)=%v want %v", i*13, got, want)
		}
	}

	var t64 U64Table[uint32]
	if _, rep := t64.Put(0, 42); rep {
		t.Fatalf("U64Table zero insert reported replace")
	}
	if v, ok := t64.Get(0); !ok || v != 42 {
		t.Fatalf("U64Table zero get=(%d,%v)", v, ok)
	}
	for i := uint64(1); i < 400; i++ {
		t64.Put(i, uint32(i*3))
	}
	for i := uint64(1); i < 400; i += 3 {
		if v, del := t64.Delete(i); !del || v != uint32(i*3) {
			t.Fatalf("U64Table delete %d=(%d,%v)", i, v, del)
		}
	}
	for i := uint64(1); i < 400; i++ {
		v, ok := t64.Get(i)
		want := (i-1)%3 != 0
		if ok != want || (want && v != uint32(i*3)) {
			t.Fatalf("U64Table get %d=(%d,%v) want ok=%v", i, v, ok, want)
		}
	}

	var t32 U32Table[uint64]
	t32.Put(0, 99)
	if v, ok := t32.Get(0); !ok || v != 99 {
		t.Fatalf("U32Table zero get=(%d,%v)", v, ok)
	}
	for i := uint32(1); i < 300; i++ {
		t32.Put(i, uint64(i)*11)
	}
	for i := uint32(1); i < 300; i++ {
		if v, ok := t32.Get(i); !ok || v != uint64(i)*11 {
			t.Fatalf("U32Table get %d=(%d,%v)", i, v, ok)
		}
	}
}

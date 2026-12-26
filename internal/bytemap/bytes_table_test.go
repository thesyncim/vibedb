package bytemap

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/memlife"
)

func TestBytesTableCRUDAndOracle(t *testing.T) {
	tbl := NewBytesTable(0)
	defer tbl.Close()
	ref := make(map[string]string)

	rng := rand.New(rand.NewSource(42))
	for i := range 2000 {
		k := []byte(fmt.Sprintf("key-%04d", rng.Intn(400)))
		vLen := rng.Intn(48)
		v := make([]byte, vLen)
		for j := range v {
			v[j] = byte('a' + (i+j)%26)
		}
		op := rng.Intn(10)
		switch {
		case op < 5:
			_, existed := ref[string(k)]
			replaced := tbl.Put(k, v)
			if replaced != existed {
				t.Fatalf("step %d Put(%q): replaced=%v want %v", i, k, replaced, existed)
			}
			ref[string(k)] = string(v)
		case op < 8:
			got, ok := tbl.Get(k)
			want, wok := ref[string(k)]
			if ok != wok || (ok && string(got) != want) {
				t.Fatalf("step %d Get(%q) = (%q, %v), want (%q, %v)", i, k, got, ok, want, wok)
			}
		default:
			_, existed := ref[string(k)]
			del := tbl.Delete(k)
			if del != existed {
				t.Fatalf("step %d Delete(%q) = %v, want %v", i, k, del, existed)
			}
			delete(ref, string(k))
		}
		if tbl.Len() != len(ref) {
			t.Fatalf("step %d Len = %d, want %d", i, tbl.Len(), len(ref))
		}
	}

	seen := 0
	tbl.Iterate(func(k, v []byte) bool {
		want, ok := ref[string(k)]
		if !ok || string(v) != want {
			t.Fatalf("Iterate(%q) = %q, want (%q, true)", k, v, want)
		}
		seen++
		return true
	})
	if seen != len(ref) {
		t.Fatalf("Iterate count = %d, want %d", seen, len(ref))
	}

	// Test Reset + zero-alloc reuse.
	tbl.Reset()
	if tbl.Len() != 0 || tbl.KeyArenaBytes() != 0 || tbl.ValArenaBytes() != 0 {
		t.Fatalf("after Reset: len=%d key=%d val=%d", tbl.Len(), tbl.KeyArenaBytes(), tbl.ValArenaBytes())
	}
	k := []byte("alpha")
	v := []byte("omega")
	tbl.Put(k, v)
	if got, ok := tbl.Get(k); !ok || !bytes.Equal(got, v) {
		t.Fatalf("after Reset Put/Get = (%q, %v), want (%q, true)", got, ok, v)
	}
	// Idempotent Close.
	if err := tbl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestBytesTableZeroAllocsWarm(t *testing.T) {
	const n = 256
	keys := make([][]byte, n)
	vals := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf("k-%06d", i))
		vals[i] = []byte(fmt.Sprintf("val-%06d", i))
	}
	tbl := NewBytesTable(n)
	defer tbl.Close()
	for i := range n {
		tbl.Put(keys[i], vals[i])
	}
	allocs := testing.AllocsPerRun(200, func() {
		tbl.Reset()
		for i := range n {
			tbl.Put(keys[i], vals[i])
		}
		for i := range n {
			if _, ok := tbl.Get(keys[i]); !ok {
				t.Fatal("missing key")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("warm Reset+Put+Get allocs = %v, want 0", allocs)
	}
}

func TestBytemapMemlifeBackendZeroLeaks(t *testing.T) {
	disable := memlife.EnableDebugTracking()
	defer disable()
	before := memlife.Snapshot()

	b := memlife.NewHeapBackend()
	defer b.Close()

	// 1. Table[int] with growth and compaction.
	tbl := NewTableWithBackend[int](8, b)
	for i := range 200 {
		tbl.Put([]byte(fmt.Sprintf("table-key-%06d-padding", i)), i)
	}
	for i := range 180 {
		tbl.Delete([]byte(fmt.Sprintf("table-key-%06d-padding", i)))
	}
	for i := 200; i < 400; i++ {
		tbl.Put([]byte(fmt.Sprintf("table-key-%06d-padding", i)), i)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("Table.Close: %v", err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatalf("Table second Close: %v", err)
	}

	// 2. Set.
	set := NewSetWithBackend(8, b)
	for i := range 100 {
		set.Add([]byte(fmt.Sprintf("set-key-%06d", i)))
	}
	if err := set.Close(); err != nil {
		t.Fatalf("Set.Close: %v", err)
	}

	// 3. OrderedSlab.
	slab := NewOrderedSlabWithBackend(8, 32, b)
	for i := range 100 {
		slab.Append([]byte(fmt.Sprintf("slab-item-%06d-extra", i)))
	}
	if err := slab.Close(); err != nil {
		t.Fatalf("OrderedSlab.Close: %v", err)
	}

	// 4. BytesTable with overwrites, growth, and compaction.
	bt := NewBytesTableWithBackend(8, b)
	for i := range 250 {
		bt.Put([]byte(fmt.Sprintf("bt-key-%06d", i)), []byte(fmt.Sprintf("bt-val-%06d-payload", i)))
	}
	for i := range 200 {
		bt.Delete([]byte(fmt.Sprintf("bt-key-%06d", i)))
	}
	for i := 250; i < 500; i++ {
		bt.Put([]byte(fmt.Sprintf("bt-key-%06d", i)), []byte(fmt.Sprintf("bt-val-%06d-larger-payload-bytes", i)))
	}
	if err := bt.Close(); err != nil {
		t.Fatalf("BytesTable.Close: %v", err)
	}
	if err := bt.Close(); err != nil {
		t.Fatalf("BytesTable second Close: %v", err)
	}

	memlife.AssertDeltaZero(t, before, memlife.TagByteMap)
}

func BenchmarkBytesTableVsGoMap(b *testing.B) {
	const n = 1024
	keys := make([][]byte, n)
	vals := make([][]byte, n)
	strKeys := make([]string, n)
	strVals := make([]string, n)
	for i := range n {
		k := fmt.Sprintf("tenant:%04d:row:%06d", i%16, i)
		v := fmt.Sprintf("value-payload-%06d", i)
		keys[i] = []byte(k)
		vals[i] = []byte(v)
		strKeys[i] = k
		strVals[i] = v
	}

	b.Run("BytesTable/Put", func(b *testing.B) {
		tbl := NewBytesTable(n)
		defer tbl.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			tbl.Reset()
			for i := range n {
				tbl.Put(keys[i], vals[i])
			}
		}
	})
	b.Run("GoMapStringString/Put", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			m := make(map[string]string, n)
			for i := range n {
				m[string(keys[i])] = string(vals[i])
			}
			_ = m
		}
	})

	b.Run("BytesTable/Get", func(b *testing.B) {
		tbl := NewBytesTable(n)
		defer tbl.Close()
		for i := range n {
			tbl.Put(keys[i], vals[i])
		}
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			for i := range n {
				if v, ok := tbl.Get(keys[i]); ok {
					sink += len(v)
				}
			}
		}
		_ = sink
	})
	b.Run("GoMapStringString/Get", func(b *testing.B) {
		m := make(map[string]string, n)
		for i := range n {
			m[strKeys[i]] = strVals[i]
		}
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			for i := range n {
				if v, ok := m[string(keys[i])]; ok {
					sink += len(v)
				}
			}
		}
		_ = sink
	})

	b.Run("BytesTable/ResetReuse", func(b *testing.B) {
		tbl := NewBytesTable(n)
		defer tbl.Close()
		for i := range n {
			tbl.Put(keys[i], vals[i])
		}
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			tbl.Reset()
			for i := range n {
				tbl.Put(keys[i], vals[i])
			}
			for i := range n {
				if v, ok := tbl.Get(keys[i]); ok {
					sink += len(v)
				}
			}
		}
		_ = sink
	})
	b.Run("GoMapStringString/ResetReuse", func(b *testing.B) {
		m := make(map[string]string, n)
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			clear(m)
			for i := range n {
				m[string(keys[i])] = string(vals[i])
			}
			for i := range n {
				if v, ok := m[string(keys[i])]; ok {
					sink += len(v)
				}
			}
		}
		_ = sink
	})
}

func TestBytesTableStringMethodsParityAndZeroAllocs(t *testing.T) {
	const n = 256
	keys := make([]string, n)
	vals := make([]string, n)
	keys[0], vals[0] = "", ""
	for i := 1; i < n; i++ {
		keys[i] = fmt.Sprintf("k-%06d", i)
		vals[i] = fmt.Sprintf("val-%06d", i)
	}
	tbl := NewBytesTable(n)
	defer tbl.Close()
	for i := range n {
		if tbl.PutString(keys[i], vals[i]) {
			t.Fatalf("unexpected replace at %d", i)
		}
	}
	for i := range n {
		if got, ok := tbl.GetString(keys[i]); !ok || string(got) != vals[i] {
			t.Fatalf("GetString(%q) = (%q, %v), want (%q, true)", keys[i], got, ok, vals[i])
		}
		if got, ok := tbl.Get([]byte(keys[i])); !ok || string(got) != vals[i] {
			t.Fatalf("Get(%q) = (%q, %v), want (%q, true)", keys[i], got, ok, vals[i])
		}
		if !tbl.HasString(keys[i]) {
			t.Fatalf("HasString(%q) = false", keys[i])
		}
	}
	// Replace in place (shorter and equal length) and grow (longer).
	if !tbl.PutString(keys[1], "x") {
		t.Fatal("expected replace shorter")
	}
	if got, ok := tbl.GetString(keys[1]); !ok || string(got) != "x" {
		t.Fatalf("got %q, want x", got)
	}
	if !tbl.PutString(keys[1], "much-longer-replacement-value-for-growth") {
		t.Fatal("expected replace longer")
	}
	if got, ok := tbl.GetString(keys[1]); !ok || string(got) != "much-longer-replacement-value-for-growth" {
		t.Fatalf("got %q", got)
	}
	if !tbl.DeleteString(keys[1]) || tbl.HasString(keys[1]) {
		t.Fatal("DeleteString failed")
	}
	if tbl.DeleteString(keys[1]) {
		t.Fatal("second DeleteString returned true")
	}
	// Zero-alloc warm check.
	tbl.Reset()
	for i := range n {
		tbl.PutString(keys[i], vals[i])
	}
	allocs := testing.AllocsPerRun(100, func() {
		tbl.Reset()
		for i := range n {
			tbl.PutString(keys[i], vals[i])
		}
		for i := range n {
			if v, ok := tbl.GetString(keys[i]); !ok || len(v) != len(vals[i]) {
				t.Fatal("bad get")
			}
			if !tbl.HasString(keys[i]) {
				t.Fatal("bad has")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("BytesTable *String warm allocs = %.2f, want 0", allocs)
	}
}

package bytemap

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"runtime"
	"testing"
)

func TestTableGetOrPut(t *testing.T) {
	tbl := NewTable[uint32](0)
	defer tbl.Close()
	for i := range 200 {
		k := []byte(fmt.Sprintf("k-%04d", i))
		got, ins := tbl.GetOrPut(k, uint32(i))
		if !ins || got != uint32(i) {
			t.Fatalf("insert %d: got (%d,%v) want (%d,true)", i, got, ins, i)
		}
		got2, ins2 := tbl.GetOrPut(k, uint32(i+9999))
		if ins2 || got2 != uint32(i) {
			t.Fatalf("existing %d: got (%d,%v) want (%d,false)", i, got2, ins2, i)
		}
	}
	if tbl.Len() != 200 {
		t.Fatalf("Len=%d want 200", tbl.Len())
	}
}

func TestSWARMatchExactAllBytes(t *testing.T) {
	var buf [8]byte
	for tag := range 128 {
		t.Run("", func(t *testing.T) {
			if tag > 15 && tag < 126 {
				return
			}
			for pos := range 8 {
				// Fill non-matching lanes with tricky high-bit bytes (0x80, 0x81, 0xFE, 0xFF)
				// that would carry across lanes if bit 7 were not masked before +0x7F.
				for i := range 8 {
					switch i % 4 {
					case 0:
						buf[i] = 0x80
					case 1:
						buf[i] = 0x81
					case 2:
						buf[i] = 0xFE
					default:
						buf[i] = 0xFF
					}
				}
				buf[pos] = uint8(tag)
				g := uint64(buf[0]) |
					uint64(buf[1])<<8 |
					uint64(buf[2])<<16 |
					uint64(buf[3])<<24 |
					uint64(buf[4])<<32 |
					uint64(buf[5])<<40 |
					uint64(buf[6])<<48 |
					uint64(buf[7])<<56
				m := matchH2(g, uint8(tag))
				want := uint64(0x80) << (pos * 8)
				if m != want {
					t.Fatalf("tag=0x%02x pos=%d buf=%x: got 0x%016x want 0x%016x", tag, pos, buf, m, want)
				}
				// For matchEmpty, only valid control bytes exist (0x00..0x7F, 0x80, 0xFE).
				if tag < 0x80 {
					for i := range 8 {
						if i == pos {
							continue
						}
						if i%2 == 0 {
							buf[i] = ctrlEmpty
						} else {
							buf[i] = ctrlDeleted
						}
					}
					buf[pos] = uint8(tag)
					g2 := uint64(buf[0]) |
						uint64(buf[1])<<8 |
						uint64(buf[2])<<16 |
						uint64(buf[3])<<24 |
						uint64(buf[4])<<32 |
						uint64(buf[5])<<40 |
						uint64(buf[6])<<48 |
						uint64(buf[7])<<56
					emp := matchEmpty(g2)
					wantEmp := uint64(0)
					for i := range 8 {
						if buf[i] == ctrlEmpty {
							wantEmp |= uint64(0x80) << (i * 8)
						}
					}
					if emp != wantEmp {
						t.Fatalf("matchEmpty buf=%x: got 0x%016x want 0x%016x", buf, emp, wantEmp)
					}
				}
			}
		})
	}
}

func TestTableDifferentialAgainstMap(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261223, 77))
	tbl := NewTable[int64](0)
	ref := make(map[string]int64)

	keyPool := make([][]byte, 600)
	keyPool[0] = nil // empty key
	keyPool[1] = []byte{}
	for i := 2; i < len(keyPool); i++ {
		klen := 1 + rng.IntN(256)
		if i < 40 {
			klen = i // exact coverage of 1..39B boundaries (<=3, <=8, <=16, >16)
		}
		k := make([]byte, klen)
		for j := range k {
			k[j] = byte(rng.IntN(256))
		}
		keyPool[i] = k
	}

	assertEqual := func(step int) {
		t.Helper()
		if tbl.Len() != len(ref) {
			t.Fatalf("step %d: Len got %d want %d", step, tbl.Len(), len(ref))
		}
		for k, want := range ref {
			got, ok := tbl.Get([]byte(k))
			if !ok || got != want {
				t.Fatalf("step %d: Get(len=%d) got (%d,%v) want (%d,true)", step, len(k), got, ok, want)
			}
			ptr, ok := tbl.GetPtr([]byte(k))
			if !ok || ptr == nil || *ptr != want {
				t.Fatalf("step %d: GetPtr failed", step)
			}
		}
		seen := 0
		tbl.Iterate(func(key []byte, val int64) bool {
			want, ok := ref[string(key)]
			if !ok || want != val {
				t.Fatalf("step %d: Iterate mismatch len=%d got=%d want=(%d,%v)", step, len(key), val, want, ok)
			}
			seen++
			return true
		})
		if seen != len(ref) {
			t.Fatalf("step %d: Iterate count got %d want %d", step, seen, len(ref))
		}
	}

	for step := range 25000 {
		op := rng.IntN(100)
		k := keyPool[rng.IntN(len(keyPool))]
		switch {
		case op < 52:
			v := rng.Int64()
			gotPrev, gotRep := tbl.Put(k, v)
			wantPrev, wantRep := ref[string(k)]
			ref[string(k)] = v
			if gotRep != wantRep || (wantRep && gotPrev != wantPrev) {
				t.Fatalf("step %d: Put got (%d,%v) want (%d,%v)", step, gotPrev, gotRep, wantPrev, wantRep)
			}
		case op < 78:
			got, ok := tbl.Get(k)
			want, wantOK := ref[string(k)]
			if ok != wantOK || (wantOK && got != want) {
				t.Fatalf("step %d: Get got (%d,%v) want (%d,%v)", step, got, ok, want, wantOK)
			}
			if tbl.Has(k) != wantOK {
				t.Fatalf("step %d: Has mismatch", step)
			}
		case op < 97:
			gotPrev, gotDel := tbl.Delete(k)
			wantPrev, wantDel := ref[string(k)]
			delete(ref, string(k))
			if gotDel != wantDel || (wantDel && gotPrev != wantPrev) {
				t.Fatalf("step %d: Delete got (%d,%v) want (%d,%v)", step, gotPrev, gotDel, wantPrev, wantDel)
			}
		default:
			if step%2500 == 0 {
				assertEqual(step)
				tbl.Reset()
				clear(ref)
			}
		}
		if step%1000 == 999 {
			assertEqual(step)
		}
	}
	assertEqual(25000)

	// Verify early-stop Iterate and KeyAt.
	if tbl.Len() > 2 {
		calls := 0
		tbl.Iterate(func(_ []byte, _ int64) bool {
			calls++
			return false
		})
		if calls != 1 {
			t.Fatalf("early stop Iterate called %d times, want 1", calls)
		}
	}
	foundSlot := false
	for i := range tbl.SlotCount() {
		if k := tbl.KeyAt(i); k != nil {
			if !tbl.Has(k) {
				t.Fatalf("KeyAt(%d) returned key not in table", i)
			}
			foundSlot = true
			break
		}
	}
	if tbl.Len() > 0 && !foundSlot {
		t.Fatal("KeyAt found no occupied slots on non-empty table")
	}
	if tbl.KeyAt(-1) != nil || tbl.KeyAt(tbl.SlotCount()) != nil {
		t.Fatal("out-of-bounds KeyAt must return nil")
	}
}

func TestTableTombstoneChurnReclaimsInPlace(t *testing.T) {
	tbl := NewTable[int64](64)
	var kbuf [24]byte
	// Seed 40 keys then churn 20,000 insert/delete cycles: capacity must stay bounded.
	for i := range 40 {
		copy(kbuf[:], fmt.Sprintf("init-%019d", i))
		tbl.Put(kbuf[:], int64(i))
	}
	initSlots := tbl.SlotCount()
	for i := range 20000 {
		copy(kbuf[:], fmt.Sprintf("churn-%018d", i))
		tbl.Put(kbuf[:], int64(i))
		if _, ok := tbl.Delete(kbuf[:]); !ok {
			t.Fatalf("delete failed at %d", i)
		}
	}
	if tbl.Len() != 40 {
		t.Fatalf("Len got %d want 40", tbl.Len())
	}
	if tbl.SlotCount() > initSlots*2 {
		t.Fatalf("slot count grew excessively under tombstone churn: %d -> %d", initSlots, tbl.SlotCount())
	}
	if tbl.ArenaBytes() > 64*1024 {
		t.Fatalf("arena grew excessively under tombstone churn: %d bytes", tbl.ArenaBytes())
	}
}

func TestSetDifferential(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 22))
	s := NewSet(0)
	ref := make(map[string]struct{})
	var buf [32]byte
	for i := range 5000 {
		klen := rng.IntN(33)
		for j := range klen {
			buf[j] = byte('a' + rng.IntN(6))
		}
		k := buf[:klen]
		switch rng.IntN(3) {
		case 0:
			got := s.Add(k)
			_, existed := ref[string(k)]
			ref[string(k)] = struct{}{}
			if got == existed {
				t.Fatalf("step %d: Add mismatch", i)
			}
		case 1:
			_, want := ref[string(k)]
			if s.Has(k) != want {
				t.Fatalf("step %d: Has mismatch", i)
			}
		case 2:
			got := s.Delete(k)
			_, want := ref[string(k)]
			delete(ref, string(k))
			if got != want {
				t.Fatalf("step %d: Delete mismatch", i)
			}
		}
	}
	if s.Len() != len(ref) {
		t.Fatalf("Len got %d want %d", s.Len(), len(ref))
	}
	seen := 0
	s.Iterate(func(key []byte) bool {
		if _, ok := ref[string(key)]; !ok {
			t.Fatalf("unexpected key %q", key)
		}
		seen++
		return true
	})
	if seen != len(ref) {
		t.Fatalf("Iterate got %d want %d", seen, len(ref))
	}
	s.Reset()
	if s.Len() != 0 {
		t.Fatalf("Reset Len got %d want 0", s.Len())
	}
}

func TestOrderedSlabAppendTruncateReset(t *testing.T) {
	slab := NewOrderedSlab(4, 32)
	want := [][]byte{nil, []byte("alpha"), []byte("beta-gamma"), []byte("d"), []byte("epsilon-zeta")}
	for _, b := range want {
		slab.Append(b)
	}
	if slab.Len() != len(want) {
		t.Fatalf("Len got %d want %d", slab.Len(), len(want))
	}
	for i, w := range want {
		if !bytes.Equal(slab.Get(i), w) {
			t.Fatalf("Get(%d) got %q want %q", i, slab.Get(i), w)
		}
	}
	// Savepoint rollback to 2 elements.
	slab.Truncate(2)
	if slab.Len() != 2 || slab.Bytes() != len("alpha") {
		t.Fatalf("Truncate(2) got len=%d bytes=%d", slab.Len(), slab.Bytes())
	}
	slab.Append([]byte("new"))
	if !bytes.Equal(slab.Get(2), []byte("new")) {
		t.Fatalf("after truncate append got %q", slab.Get(2))
	}
	// Ensure returned slice is capacity-capped.
	v := slab.Get(1)
	if cap(v) != len(v) {
		t.Fatalf("Get slice not capacity-capped: len=%d cap=%d", len(v), cap(v))
	}
	slab.Reset()
	if slab.Len() != 0 || slab.Bytes() != 0 {
		t.Fatalf("Reset got len=%d bytes=%d", slab.Len(), slab.Bytes())
	}
}

func TestBytemapZeroAllocsWarm(t *testing.T) {
	const n = 256
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = fmt.Appendf(nil, "row-key-%06d", i)
	}

	tbl := NewTable[int64](n)
	tbl.Reserve(n)
	for i, k := range keys {
		tbl.Put(k, int64(i))
	}

	if a := testing.AllocsPerRun(50, func() {
		for _, k := range keys {
			if _, ok := tbl.Get(k); !ok {
				t.Fatal("missing")
			}
		}
	}); a != 0 {
		t.Fatalf("Table.Get allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		for i, k := range keys {
			tbl.Put(k, int64(i+1))
		}
	}); a != 0 {
		t.Fatalf("Table.Put overwrite allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		tbl.Iterate(func(_ []byte, _ int64) bool { return true })
	}); a != 0 {
		t.Fatalf("Table.Iterate allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		tbl.Reset()
		for i, k := range keys {
			tbl.Put(k, int64(i))
		}
	}); a != 0 {
		t.Fatalf("Table.Reset+Put allocs=%.2f want 0", a)
	}

	if a := testing.AllocsPerRun(50, func() {
		for _, k := range keys {
			tbl.Delete(k)
		}
		for i, k := range keys {
			tbl.Put(k, int64(i))
		}
	}); a != 0 {
		t.Fatalf("Table.Delete+Put allocs=%.2f want 0", a)
	}

	set := NewSet(n)
	for _, k := range keys {
		set.Add(k)
	}
	if a := testing.AllocsPerRun(50, func() {
		set.Reset()
		for _, k := range keys {
			set.Add(k)
		}
		for _, k := range keys {
			if !set.Has(k) {
				t.Fatal("missing")
			}
		}
		for _, k := range keys {
			set.Delete(k)
		}
	}); a != 0 {
		t.Fatalf("Set Reset+Add+Has+Delete allocs=%.2f want 0", a)
	}

	slab := NewOrderedSlab(n, n*16)
	for _, k := range keys {
		slab.Append(k)
	}
	if a := testing.AllocsPerRun(50, func() {
		slab.Reset()
		for _, k := range keys {
			slab.Append(k)
		}
		for i := range n {
			_ = slab.Get(i)
		}
		slab.Truncate(n / 2)
	}); a != 0 {
		t.Fatalf("OrderedSlab Reset+Append+Get+Truncate allocs=%.2f want 0", a)
	}
}

func makeBenchKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = fmt.Appendf(nil, "acct-%010d", i)
	}
	return keys
}

func BenchmarkTableVsGoMap(b *testing.B) {
	const n = 4096
	keys := makeBenchKeys(n)

	b.Run("Get/bytemap", func(b *testing.B) {
		tbl := NewTable[int64](n)
		for i, k := range keys {
			tbl.Put(k, int64(i))
		}
		b.ResetTimer()
		var sum int64
		for i := range b.N {
			v, _ := tbl.Get(keys[i&(n-1)])
			sum += v
		}
		_ = sum
	})

	b.Run("Get/gomap", func(b *testing.B) {
		m := make(map[string]int64, n)
		for i, k := range keys {
			m[string(k)] = int64(i)
		}
		b.ResetTimer()
		var sum int64
		for i := range b.N {
			sum += m[string(keys[i&(n-1)])]
		}
		_ = sum
	})

	b.Run("Put/bytemap", func(b *testing.B) {
		tbl := NewTable[int64](n)
		for i, k := range keys {
			tbl.Put(k, int64(i))
		}
		b.ResetTimer()
		for i := range b.N {
			idx := i & (n - 1)
			if idx == 0 {
				tbl.Reset()
			}
			tbl.Put(keys[idx], int64(i))
		}
	})

	b.Run("Put/gomap", func(b *testing.B) {
		m := make(map[string]int64, n)
		b.ResetTimer()
		for i := range b.N {
			idx := i & (n - 1)
			if idx == 0 {
				clear(m)
			}
			m[string(keys[idx])] = int64(i)
		}
	})

	b.Run("DeleteInsert/bytemap", func(b *testing.B) {
		tbl := NewTable[int64](n)
		for i, k := range keys {
			tbl.Put(k, int64(i))
		}
		b.ResetTimer()
		for i := range b.N {
			k := keys[i&(n-1)]
			tbl.Delete(k)
			tbl.Put(k, int64(i))
		}
	})

	b.Run("DeleteInsert/gomap", func(b *testing.B) {
		m := make(map[string]int64, n)
		for i, k := range keys {
			m[string(k)] = int64(i)
		}
		b.ResetTimer()
		for i := range b.N {
			k := keys[i&(n-1)]
			delete(m, string(k))
			m[string(k)] = int64(i)
		}
	})
}

func TestMemoryAndGCCost100k(t *testing.T) {
	const n = 100000
	keys := makeBenchKeys(n)

	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	tbl := NewTable[int64](n)
	for i, k := range keys {
		tbl.Put(k, int64(i))
	}
	runtime.ReadMemStats(&m1)
	runtime.GC()
	var m2 runtime.MemStats
	runtime.ReadMemStats(&m2)
	bytemapTotal := m1.TotalAlloc - m0.TotalAlloc
	bytemapMallocs := m1.Mallocs - m0.Mallocs
	bytemapLive := int64(m2.HeapAlloc) - int64(m0.HeapAlloc)
	bytemapObjs := int64(m2.HeapObjects) - int64(m0.HeapObjects)
	arenaBytes := tbl.ArenaBytes()
	slotCount := tbl.SlotCount()
	runtime.KeepAlive(tbl)
	tbl = nil

	runtime.GC()
	runtime.ReadMemStats(&m0)
	gm := make(map[string]int64, n)
	for i, k := range keys {
		gm[string(k)] = int64(i)
	}
	runtime.ReadMemStats(&m1)
	runtime.GC()
	runtime.ReadMemStats(&m2)
	gomapTotal := m1.TotalAlloc - m0.TotalAlloc
	gomapMallocs := m1.Mallocs - m0.Mallocs
	gomapLive := int64(m2.HeapAlloc) - int64(m0.HeapAlloc)
	gomapObjs := int64(m2.HeapObjects) - int64(m0.HeapObjects)
	runtime.KeepAlive(gm)

	t.Logf("100k entries:\n  bytemap: TotalAlloc=%dB Mallocs=%d LiveDelta=%dB Objs=%d (arena=%dB slots=%d)\n  gomap:   TotalAlloc=%dB Mallocs=%d LiveDelta=%dB Objs=%d",
		bytemapTotal, bytemapMallocs, bytemapLive, bytemapObjs, arenaBytes, slotCount,
		gomapTotal, gomapMallocs, gomapLive, gomapObjs)
}

func TestHashStringMatchesHashBytes(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 123))
	for n := range 4097 {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(rng.IntN(256))
		}
		s := string(buf)
		if hb, hs := hashBytes(buf), hashString(s); hb != hs {
			t.Fatalf("len=%d: hashBytes=0x%016x != hashString=0x%016x", n, hb, hs)
		}
	}
	// Verify every byte position affects the hash across all branch boundaries.
	for _, n := range []int{1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 47, 48, 49, 63, 64, 65, 80, 96, 112, 127, 128, 129, 255, 256, 512, 1024} {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(rng.IntN(256))
		}
		base := hashBytes(buf)
		for pos := range n {
			buf[pos] ^= 0x01
			if h := hashBytes(buf); h == base {
				t.Fatalf("len=%d pos=%d: bit flip did not change hash (0x%016x)", n, pos, base)
			}
			if hs := hashString(string(buf)); hs != hashBytes(buf) {
				t.Fatalf("len=%d pos=%d: hashString != hashBytes after flip", n, pos)
			}
			buf[pos] ^= 0x01
		}
	}
}

func TestTableAndSetStringMethodsParityAndZeroAllocs(t *testing.T) {
	const n = 512
	strKeys := make([]string, n)
	byteKeys := make([][]byte, n)
	strKeys[0], byteKeys[0] = "", nil
	for i := 1; i < n; i++ {
		if i < 40 {
			buf := make([]byte, i)
			for j := range buf {
				buf[j] = byte('a' + (i+j)%26)
			}
			strKeys[i] = string(buf)
			byteKeys[i] = buf
		} else {
			strKeys[i] = fmt.Sprintf("acct:%04d:k:%06d", i%16, i)
			byteKeys[i] = []byte(strKeys[i])
		}
	}

	tbl := NewTable[uint64](0)
	defer tbl.Close()
	set := NewSet(0)
	defer set.Close()

	// Cross-API parity: PutString <-> Get/Has/Delete, Put <-> GetString/HasString/DeleteString.
	for i := range n {
		if i%2 == 0 {
			if _, repl := tbl.PutString(strKeys[i], uint64(i)); repl {
				t.Fatalf("unexpected replace at %d", i)
			}
			if !set.PutString(strKeys[i]) {
				t.Fatalf("unexpected duplicate in set at %d", i)
			}
		} else {
			if _, repl := tbl.Put(byteKeys[i], uint64(i)); repl {
				t.Fatalf("unexpected replace at %d", i)
			}
			if !set.Add(byteKeys[i]) {
				t.Fatalf("unexpected duplicate in set at %d", i)
			}
		}
	}
	if tbl.Len() != n || set.Len() != n {
		t.Fatalf("len mismatch: tbl=%d set=%d want %d", tbl.Len(), set.Len(), n)
	}
	for i := range n {
		if v, ok := tbl.GetString(strKeys[i]); !ok || v != uint64(i) {
			t.Fatalf("GetString(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
		if v, ok := tbl.Get(byteKeys[i]); !ok || v != uint64(i) {
			t.Fatalf("Get(%d) = (%d, %v), want (%d, true)", i, v, ok, i)
		}
		if !tbl.HasString(strKeys[i]) || !set.HasString(strKeys[i]) || !set.Has(byteKeys[i]) {
			t.Fatalf("HasString/Has false for %d", i)
		}
		if p, ok := tbl.GetPtrString(strKeys[i]); !ok || *p != uint64(i) {
			t.Fatalf("GetPtrString(%d) = (%v, %v)", i, p, ok)
		} else {
			*p = uint64(i + 1000)
		}
		if v, ok := tbl.GetString(strKeys[i]); !ok || v != uint64(i+1000) {
			t.Fatalf("post-GetPtrString(%d) = (%d, %v)", i, v, ok)
		}
	}
	// Replace in place via PutString.
	for i := range n {
		prev, repl := tbl.PutString(strKeys[i], uint64(i))
		if !repl || prev != uint64(i+1000) {
			t.Fatalf("replace %d: prev=%d repl=%v", i, prev, repl)
		}
	}
	// Delete half with DeleteString, half with Delete.
	for i := range n {
		if i%2 == 0 {
			prev, del := tbl.DeleteString(strKeys[i])
			if !del || prev != uint64(i) {
				t.Fatalf("DeleteString(%d) = (%d, %v)", i, prev, del)
			}
			if !set.DeleteString(strKeys[i]) {
				t.Fatalf("Set.DeleteString(%d) = false", i)
			}
		} else {
			prev, del := tbl.Delete(byteKeys[i])
			if !del || prev != uint64(i) {
				t.Fatalf("Delete(%d) = (%d, %v)", i, prev, del)
			}
			if !set.Delete(byteKeys[i]) {
				t.Fatalf("Set.Delete(%d) = false", i)
			}
		}
	}
	if tbl.Len() != 0 || set.Len() != 0 {
		t.Fatalf("after deletes: tbl=%d set=%d", tbl.Len(), set.Len())
	}

	// Zero-alloc warm check for all *String methods.
	tbl.Reset()
	set.Reset()
	for i := range n {
		tbl.PutString(strKeys[i], uint64(i))
		set.AddString(strKeys[i])
	}
	allocs := testing.AllocsPerRun(100, func() {
		for i := range n {
			if _, ok := tbl.GetString(strKeys[i]); !ok {
				t.Fatal("missing")
			}
			if !tbl.HasString(strKeys[i]) || !set.HasString(strKeys[i]) {
				t.Fatal("missing has")
			}
			if _, ok := tbl.GetPtrString(strKeys[i]); !ok {
				t.Fatal("missing ptr")
			}
			tbl.PutString(strKeys[i], uint64(i+1))
		}
		tbl.Reset()
		set.Reset()
		for i := range n {
			tbl.PutString(strKeys[i], uint64(i))
			set.AddString(strKeys[i])
		}
	})
	if allocs != 0 {
		t.Fatalf("Table/Set *String warm allocs = %.2f, want 0", allocs)
	}
}

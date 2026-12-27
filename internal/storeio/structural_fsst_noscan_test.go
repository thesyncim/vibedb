package storeio

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"reflect"
	"testing"
)

func TestFSSTTrainerNoscanZeroAllocs(t *testing.T) {
	assertPointerFree(t, reflect.TypeFor[fsstDirectCountTable]())
	assertPointerFree(t, reflect.TypeFor[fsstCand]())

	rows := makeFSSTBenchRows("hex", 128, 128)
	var sc fsstScratch
	dst := make([]byte, 0, 32<<10)
	var ok bool
	dst, ok = tryEncodeFSST(dst[:0], rows, &sc)
	if !ok {
		t.Fatal("tryEncodeFSST returned ok=false on hex corpus")
	}

	// Decode every row back and verify exact byte-for-byte parity.
	var col StructuralColumn
	col.rows = len(rows)
	hdrLen := len(appendStructuralHeader(nil, StructuralFSST, len(rows)))
	if err := col.parseFSSTMode(dst[hdrLen:], true); err != nil {
		t.Fatalf("parseFSSTMode: %v", err)
	}
	var decBuf []byte
	for i, want := range rows {
		s, e, err := col.fsst.offsets.rowSpan(i, len(col.fsst.data))
		if err != nil {
			t.Fatal(err)
		}
		decBuf = col.fsst.decode(decBuf[:0], col.fsst.data[s:e])
		if !bytes.Equal(decBuf, want) {
			t.Fatalf("row %d decode mismatch: got %q, want %q", i, decBuf, want)
		}
	}

	// Warm zero-alloc gate.
	if allocs := testing.AllocsPerRun(50, func() {
		dst, ok = tryEncodeFSST(dst[:0], rows, &sc)
		if !ok {
			panic("tryEncodeFSST failed warm")
		}
	}); allocs != 0 {
		t.Fatalf("tryEncodeFSST warm allocated %v allocs/op, want 0", allocs)
	}
}

func TestFSSTDirectCountCollisionsAndWrap(t *testing.T) {
	var counts fsstDirectCountTable
	counts.reset()
	for range 100 {
		counts.incFast(42, 2)
	}
	hot := counts.active[0]
	// Force collisions in every set. Singleton pairs compete for the
	// second slot without displacing the frequent pair.
	for i := range 1 << 16 {
		counts.incFast(uint64(i), 2)
	}
	if counts.activeLen != len(counts.slots) {
		t.Fatalf("active slots = %d, want %d", counts.activeLen, len(counts.slots))
	}
	if s := counts.slots[hot]; s.val != 42 || s.count != 101 {
		t.Fatalf("frequent pair lost after collisions: %+v", s)
	}
	var seen [fsstDirectSize]bool
	for _, idx := range counts.active[:counts.activeLen] {
		s := counts.slots[idx]
		if seen[idx] || s.genLen != counts.gen<<4|2 || s.count == 0 {
			t.Fatalf("invalid active slot %d: %+v", idx, s)
		}
		seen[idx] = true
	}

	counts.reset()
	counts.incFast(42, 2)
	if counts.activeLen != 1 || counts.slots[hot].count != 1 {
		t.Fatal("counter carried over into a new generation")
	}
	counts.gen = fsstMaxGen
	counts.reset()
	if counts.gen != 1 || counts.activeLen != 0 || counts.slots != [fsstDirectSize]fsstCountSlot{} {
		t.Fatal("generation wrap retained stale counters")
	}
}

func TestFSSTCandidateHeapOrder(t *testing.T) {
	// Worst first by gain, then shorter symbols, then larger values.
	want := []fsstCand{
		{sym: fsstSymbol{10, 4}, gain: 1},
		{sym: fsstSymbol{20, 1}, gain: 5},
		{sym: fsstSymbol{40, 2}, gain: 5},
		{sym: fsstSymbol{30, 2}, gain: 5},
		{sym: fsstSymbol{50, 1}, gain: 6},
	}
	heap := []fsstCand{want[4], want[2], want[3], want[0], want[1]}
	for i := len(heap)/2 - 1; i >= 0; i-- {
		fsstMinHeapSiftDown(heap, i)
	}
	for i, candidate := range want {
		if heap[0] != candidate {
			t.Fatalf("pop %d: got %+v, want %+v", i, heap[0], candidate)
		}
		heap[0] = heap[len(heap)-1]
		heap = heap[:len(heap)-1]
		fsstMinHeapSiftDown(heap, 0)
	}
}

func makeFSSTBenchRows(kind string, count, width int) [][]byte {
	rows := make([][]byte, count)
	var state uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < count; i++ {
		switch kind {
		case "hex":
			b := make([]byte, width)
			var raw [8]byte
			var hx [16]byte
			for pos := 0; pos < width; {
				state += 0x9e3779b97f4a7c15
				z := state
				z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
				z = (z ^ (z >> 27)) * 0x94d049bb133111eb
				z = z ^ (z >> 31)
				binary.LittleEndian.PutUint64(raw[:], z)
				hex.Encode(hx[:], raw[:])
				pos += copy(b[pos:], hx[:])
			}
			rows[i] = b
		case "urls":
			rows[i] = []byte(fmt.Sprintf("https://api.example.com/v2/tenants/%04d/projects/%05d/items?limit=50&sort=updated_at", i%97, i*37%10000))
		default:
			rows[i] = []byte(fmt.Sprintf(`{"service":"gateway","region":"us-east-1","status":200,"user":"user_%05d","latency_ms":%d}`, i, (i*13)%250))
		}
	}
	return rows
}

func BenchmarkTrainFSST(b *testing.B) {
	for _, tc := range []struct {
		name  string
		kind  string
		count int
		width int
	}{
		{"hex_128x128", "hex", 128, 128},
		{"urls_128", "urls", 128, 0},
		{"logs_128", "logs", 128, 0},
	} {
		rows := makeFSSTBenchRows(tc.kind, tc.count, tc.width)
		var rawBytes int
		for _, r := range rows {
			rawBytes += len(r)
		}
		var sc fsstScratch
		dst := make([]byte, 0, rawBytes+4096)
		// Warm up scratch.
		dst, ok := tryEncodeFSST(dst[:0], rows, &sc)
		if !ok {
			b.Fatalf("%s: tryEncodeFSST returned false", tc.name)
		}
		ratio := float64(len(dst)) / float64(rawBytes)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rawBytes))
			for i := 0; i < b.N; i++ {
				dst, ok = tryEncodeFSST(dst[:0], rows, &sc)
				if !ok {
					b.Fatal("tryEncodeFSST failed")
				}
			}
			b.ReportMetric(ratio, "comp/raw")
		})
	}
}

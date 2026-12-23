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
	for _, rt := range []reflect.Type{
		reflect.TypeOf(fsstCountSlot{}),
		reflect.TypeOf(fsstGainSlot{}),
	} {
		for i := 0; i < rt.NumField(); i++ {
			k := rt.Field(i).Type.Kind()
			if k != reflect.Uint32 && k != reflect.Uint64 {
				t.Fatalf("%s.%s has non-noscan kind %v", rt.Name(), rt.Field(i).Name, k)
			}
		}
	}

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

func TestFSSTCountAndGainTableGrowAndWrap(t *testing.T) {
	var ct fsstCountTable
	ct.reset()
	const n = 2500 // forces grow beyond initial 2048 slots
	for i := 0; i < n; i++ {
		sym := fsstSymbol{val: uint64(i), len: 4}
		ct.inc(sym)
		ct.inc(sym)
	}
	if len(ct.active) != n {
		t.Fatalf("count active = %d, want %d", len(ct.active), n)
	}
	for _, idx := range ct.active {
		if ct.slots[idx].count != 2 {
			t.Fatalf("slot %d count = %d, want 2", idx, ct.slots[idx].count)
		}
	}
	// Trigger wraparound reset.
	ct.gen = fsstMaxGen
	ct.reset()
	if ct.gen != 1 || len(ct.active) != 0 {
		t.Fatalf("count wrap reset = (gen=%d, active=%d), want (1, 0)", ct.gen, len(ct.active))
	}

	var gt fsstGainTable
	gt.reset()
	for i := 0; i < n; i++ {
		sym := fsstSymbol{val: uint64(i), len: 3}
		gt.setMax(sym, uint64(i))
		gt.setMax(sym, uint64(i+10))
		gt.setMax(sym, uint64(i+5))
	}
	if len(gt.active) != n {
		t.Fatalf("gain active = %d, want %d", len(gt.active), n)
	}
	for _, idx := range gt.active {
		s := gt.slots[idx]
		if s.gain != s.val+10 {
			t.Fatalf("gain for %d = %d, want %d", s.val, s.gain, s.val+10)
		}
	}
	gt.gen = fsstMaxGen
	gt.reset()
	if gt.gen != 1 || len(gt.active) != 0 {
		t.Fatalf("gain wrap reset = (gen=%d, active=%d), want (1, 0)", gt.gen, len(gt.active))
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

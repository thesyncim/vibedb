package delta

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func TestWriteElisionZeroPointers(t *testing.T) {
	// Verify every per-slot slab is 100% pointer-free (noscan).
	b, err := NewWriteElisionBuffer(20, 1024)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []any{b.slotGen, b.keys, b.changed, b.order, b.baseVals, b.curVals} {
		elem := reflect.TypeOf(s).Elem()
		if elem.Kind() == reflect.Pointer || elem.Kind() == reflect.Slice || elem.Kind() == reflect.String || elem.Kind() == reflect.Map {
			t.Fatalf("slab element %s contains Go pointers", elem)
		}
	}
}

func TestWriteElisionParityAndABACancel(t *testing.T) {
	const (
		numKeys = 200
		cols    = 20
		ops     = 20_000
	)
	rng := rand.New(rand.NewSource(0x9e3779))
	truth := make([][]uint64, numKeys)
	walState := make([][]uint64, numKeys)
	for k := range numKeys {
		truth[k] = make([]uint64, cols)
		walState[k] = make([]uint64, cols)
		for c := range cols {
			v := uint64(k*100 + c)
			truth[k][c] = v
			walState[k][c] = v
		}
	}

	buf, err := NewWriteElisionBuffer(cols, 512)
	if err != nil {
		t.Fatal(err)
	}
	after := make([]uint64, cols)
	var frameBuf []byte

	// Exercise explicit ABA cancellation: 5 -> 999 -> 5 produces 0 WAL bytes.
	copy(after, truth[0])
	after[3] = 999
	if out, err := buf.Submit(0, truth[0], after); err != nil || out != ElisionRecorded {
		t.Fatalf("ABA step1: out=%v err=%v", out, err)
	}
	after[3] = truth[0][3]
	if out, err := buf.Submit(0, truth[0], after); err != nil || out != ElisionCollapsed {
		t.Fatalf("ABA step2: out=%v err=%v", out, err)
	}
	var n int
	frameBuf, n = buf.FlushInto(frameBuf[:0])
	if n != 0 || len(frameBuf) != 0 {
		t.Fatalf("ABA flush expected 0 entries & 0 bytes, got n=%d len=%d", n, len(frameBuf))
	}
	if buf.Stats().ABACancelled != 1 {
		t.Fatalf("ABACancelled=%d, want 1", buf.Stats().ABACancelled)
	}

	// Random workload with hot keys, no-op retries, and 1-of-20-col ORM updates.
	for i := range ops {
		var key int
		if rng.Float64() < 0.70 {
			key = rng.Intn(16)
		} else {
			key = rng.Intn(numKeys)
		}
		copy(after, truth[key])
		if rng.Float64() >= 0.20 {
			col := rng.Intn(cols)
			after[col] ^= uint64(1 + rng.Intn(15))
		}
		out, err := buf.Submit(uint64(key), truth[key], after)
		if errors.Is(err, ErrElisionFull) {
			frameBuf, _ = buf.FlushInto(frameBuf[:0])
			if len(frameBuf) != 0 {
				if _, err := ApplyWEL1(frameBuf, func(k uint64, c int, xor uint64) {
					walState[k][c] ^= xor
				}); err != nil {
					t.Fatalf("ApplyWEL1: %v", err)
				}
			}
			out, err = buf.Submit(uint64(key), truth[key], after)
		}
		if err != nil {
			t.Fatalf("Submit(%d): %v", i, err)
		}
		_ = out
		copy(truth[key], after)

		// Periodic group-commit flush every 256 ops.
		if (i+1)%256 == 0 {
			frameBuf, _ = buf.FlushInto(frameBuf[:0])
			if len(frameBuf) != 0 {
				if _, err := ApplyWEL1(frameBuf, func(k uint64, c int, xor uint64) {
					walState[k][c] ^= xor
				}); err != nil {
					t.Fatalf("ApplyWEL1 periodic: %v", err)
				}
			}
		}
	}
	frameBuf, _ = buf.FlushInto(frameBuf[:0])
	if len(frameBuf) != 0 {
		if _, err := ApplyWEL1(frameBuf, func(k uint64, c int, xor uint64) {
			walState[k][c] ^= xor
		}); err != nil {
			t.Fatalf("ApplyWEL1 final: %v", err)
		}
	}

	// Exact state parity oracle across every key and column.
	for k := range numKeys {
		for c := range cols {
			if walState[k][c] != truth[k][c] {
				t.Fatalf("parity mismatch key=%d col=%d got=%d want=%d", k, c, walState[k][c], truth[k][c])
			}
		}
	}
	st := buf.Stats()
	if st.AffectedRows != ops+2 {
		t.Fatalf("AffectedRows=%d, want %d", st.AffectedRows, ops+2)
	}
	t.Logf("parity OK: ops=%d noop=%d collapsed=%d aba=%d emitted_entries=%d emitted_cols=%d raw=%d B wal=%d B (%.2fx smaller)",
		st.Submitted, st.NoOpElided, st.HotCollapsed, st.ABACancelled,
		st.EmittedEntries, st.EmittedCols, st.RawFullRowBytes, st.EmittedWALBytes,
		float64(st.RawFullRowBytes)/float64(st.EmittedWALBytes))
}

func TestWriteElisionZeroAllocsWarm(t *testing.T) {
	const cols = 20
	buf, err := NewWriteElisionBuffer(cols, 1024)
	if err != nil {
		t.Fatal(err)
	}
	before := make([]uint64, cols)
	after := make([]uint64, cols)
	after[5] = 1
	frame := make([]byte, 0, 64*1024)

	// Warm up once.
	if _, err := buf.Submit(1, before, after); err != nil {
		t.Fatal(err)
	}
	frame, _ = buf.FlushInto(frame[:0])

	allocs := testing.AllocsPerRun(50, func() {
		if _, err := buf.Submit(1, before, before); err != nil {
			panic(err)
		}
		if _, err := buf.Submit(2, before, after); err != nil {
			panic(err)
		}
		if _, err := buf.Submit(2, before, after); err != nil {
			panic(err)
		}
		frame, _ = buf.FlushInto(frame[:0])
	})
	if allocs != 0 {
		t.Fatalf("Submit+FlushInto allocs/run = %.2f, want 0", allocs)
	}
}

func resignWEL1(src []byte) []byte {
	out := append([]byte(nil), src...)
	off := len(out) - welTrailerLen
	binary.LittleEndian.PutUint32(out[off:], crc32.Checksum(out[:off], castagnoliTable))
	return out
}

func TestWriteElisionFailClosedCodec(t *testing.T) {
	buf, err := NewWriteElisionBuffer(20, 64)
	if err != nil {
		t.Fatal(err)
	}
	before := make([]uint64, 20)
	after := make([]uint64, 20)
	after[0] = 42
	raw, n := buf.FlushInto(nil)
	if n != 0 || len(raw) != 0 {
		t.Fatalf("empty flush n=%d len=%d", n, len(raw))
	}
	if _, err := buf.Submit(7, before, after); err != nil {
		t.Fatal(err)
	}
	raw, n = buf.FlushInto(nil)
	if n != 1 {
		t.Fatalf("expected 1 entry, got %d", n)
	}
	if _, err := ApplyWEL1(raw, nil); err != nil {
		t.Fatalf("valid frame rejected: %v", err)
	}

	cases := []struct {
		name string
		mut  func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 9; return resignWEL1(c) }},
		{"bad_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[len(c)-1] ^= 0xff; return c }},
		{"trailing_byte", func(b []byte) []byte { return append(append([]byte(nil), b...), 0) }},
		{"reserved_nonzero", func(b []byte) []byte { c := append([]byte(nil), b...); c[6] = 1; return resignWEL1(c) }},
		{"zero_entries", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[8:12], 0)
			return resignWEL1(c)
		}},
		{"invalid_col_bit", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			// mask sits at offset welHeaderSize+8 (4 bytes for cols=20).
			binary.LittleEndian.PutUint32(c[welHeaderSize+8:welHeaderSize+12], uint32(1)<<25)
			return resignWEL1(c)
		}},
		{"zero_mask", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[welHeaderSize+8:welHeaderSize+12], 0)
			return resignWEL1(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ApplyWEL1(tc.mut(raw), nil); !errors.Is(err, ErrCorruptWEL1) {
				t.Fatalf("%s: got %v, want ErrCorruptWEL1", tc.name, err)
			}
		})
	}
}

func makeZipfKeys(n, domain int, s float64, seed uint64) []uint64 {
	cdf := make([]float64, domain)
	var sum float64
	for i := range domain {
		sum += 1.0 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	for i := range domain {
		cdf[i] /= sum
	}
	rng := rand.New(rand.NewSource(int64(seed)))
	out := make([]uint64, n)
	for i := range n {
		u := rng.Float64()
		lo, hi := 0, domain-1
		for lo < hi {
			mid := (lo + hi) >> 1
			if cdf[mid] < u {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		out[i] = uint64(lo)
	}
	return out
}

func TestWriteElision100kOLTPZipf099(t *testing.T) {
	const (
		ops       = 100_000
		cols      = 20
		domain    = 4096
		batchSize = 256
	)
	keys := makeZipfKeys(ops, domain, 0.99, 0x123456)
	rng := rand.New(rand.NewSource(0x654321))

	rows := make([][]uint64, domain)
	for k := range domain {
		rows[k] = make([]uint64, cols)
		for c := range cols {
			rows[k][c] = uint64(k*31 + c)
		}
	}
	buf, err := NewWriteElisionBuffer(cols, 1024)
	if err != nil {
		t.Fatal(err)
	}
	after := make([]uint64, cols)
	frame := make([]byte, 0, 128*1024)
	var totalOut int

	for i := range ops {
		k := int(keys[i])
		copy(after, rows[k])
		// 20% idempotent retries, 80% 1-of-20-column ORM updates.
		if rng.Float64() >= 0.20 {
			after[rng.Intn(cols)]++
		}
		if _, err := buf.Submit(uint64(k), rows[k], after); errors.Is(err, ErrElisionFull) {
			frame, _ = buf.FlushInto(frame[:0])
			totalOut += len(frame)
			if _, err := buf.Submit(uint64(k), rows[k], after); err != nil {
				t.Fatal(err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		copy(rows[k], after)
		if (i+1)%batchSize == 0 {
			frame, _ = buf.FlushInto(frame[:0])
			totalOut += len(frame)
		}
	}
	frame, _ = buf.FlushInto(frame[:0])
	totalOut += len(frame)

	st := buf.Stats()
	ratio := float64(st.RawFullRowBytes) / float64(st.EmittedWALBytes)
	t.Logf("100k OLTP Zipf(0.99) 20-col ORM + 20%% retries (batch=%d): noop=%d collapsed=%d aba=%d emitted_entries=%d emitted_cols=%d raw=%d B wal=%d B (%.2fx smaller)",
		batchSize, st.NoOpElided, st.HotCollapsed, st.ABACancelled,
		st.EmittedEntries, st.EmittedCols, st.RawFullRowBytes, st.EmittedWALBytes, ratio)
	if ratio < 20.0 {
		t.Fatalf("expected >= 20x WAL reduction, got %.2fx", ratio)
	}
}

func BenchmarkWriteElision100kZipf099(b *testing.B) {
	const (
		ops       = 100_000
		cols      = 20
		domain    = 4096
		batchSize = 256
	)
	keys := makeZipfKeys(ops, domain, 0.99, 0x123456)
	rng := rand.New(rand.NewSource(0x654321))
	colPick := make([]int, ops)
	isNoOp := make([]bool, ops)
	for i := range ops {
		isNoOp[i] = rng.Float64() < 0.20
		colPick[i] = rng.Intn(cols)
	}
	baseRow := make([]uint64, cols)
	after := make([]uint64, cols)
	buf, err := NewWriteElisionBuffer(cols, 1024)
	if err != nil {
		b.Fatal(err)
	}
	frame := make([]byte, 0, 128*1024)
	// Warm once.
	_, _ = buf.Submit(1, baseRow, after)
	frame, _ = buf.FlushInto(frame[:0])
	buf.ResetStats()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		buf.Reset()
		for i := range ops {
			k := keys[i]
			copy(after, baseRow)
			if !isNoOp[i] {
				after[colPick[i]] = uint64(i + 1)
			}
			if _, err := buf.Submit(k, baseRow, after); errors.Is(err, ErrElisionFull) {
				frame, _ = buf.FlushInto(frame[:0])
				_, _ = buf.Submit(k, baseRow, after)
			}
			if (i+1)%batchSize == 0 {
				frame, _ = buf.FlushInto(frame[:0])
			}
		}
		frame, _ = buf.FlushInto(frame[:0])
	}
	st := buf.Stats()
	elapsedSec := b.Elapsed().Seconds()
	b.ReportMetric(float64(ops*b.N)/elapsedSec, "ops/s")
	if st.EmittedWALBytes > 0 {
		b.ReportMetric(float64(st.RawFullRowBytes)/float64(st.EmittedWALBytes), "x-smaller")
	}
}

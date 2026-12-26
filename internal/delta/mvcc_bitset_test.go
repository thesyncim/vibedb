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

func TestMVCCBitsetZeroPointers(t *testing.T) {
	m := NewMVCCBitset(1_000_000)
	for _, s := range []any{m.allVisibleBits, m.leafSlot, m.dirtyList, m.dirtyPos, m.dirtyPool, m.freeLeaves, m.deltas, m.freeDeltas} {
		elem := reflect.TypeOf(s).Elem()
		if elem.Kind() == reflect.Pointer || elem.Kind() == reflect.Slice || elem.Kind() == reflect.String || elem.Kind() == reflect.Map {
			t.Fatalf("slab element %s contains Go pointers", elem)
		}
	}
}

func TestMVCCBitsetSnapshotIsolationParity(t *testing.T) {
	const (
		n         = 16384
		numTx     = 500
		numReads  = 2000
		maxActive = 16
	)
	rng := rand.New(rand.NewSource(0x5a5a5a))
	baseVals := make([]uint64, n)
	for i := range n {
		baseVals[i] = uint64(i + 1)
	}
	m := NewMVCCBitset(n)

	type snapState struct {
		ts    uint64
		vals  []uint64
		alive []bool
	}
	snaps := make([]snapState, 0, numTx+1)
	aliveNow := make([]bool, n)
	for i := range n {
		aliveNow[i] = true
	}
	recordSnap := func(ts uint64) {
		if len(snaps) >= 64 {
			return
		}
		vc := make([]uint64, n)
		ac := make([]bool, n)
		copy(vc, baseVals)
		copy(ac, aliveNow)
		snaps = append(snaps, snapState{ts: ts, vals: vc, alive: ac})
	}
	recordSnap(0)

	// Run mixed UPDATE, DELETE, and re-INSERT mutations with periodic snapshots.
	for tx := uint64(1); tx <= numTx; tx++ {
		row := rng.Intn(n)
		switch rng.Intn(5) {
		case 0: // DELETE
			if err := m.Delete(row, tx, baseVals); err != nil {
				t.Fatalf("Delete(row=%d tx=%d): %v", row, tx, err)
			}
			aliveNow[row] = false
		default: // UPDATE (or re-INSERT after delete)
			nv := uint64(tx*1000 + uint64(row))
			if err := m.Update(row, tx, nv, baseVals); err != nil {
				t.Fatalf("Update(row=%d tx=%d): %v", row, tx, err)
			}
			aliveNow[row] = true
		}
		if tx%8 == 0 {
			recordSnap(tx)
		}
	}

	// Verify exact point-read AND ScanSum parity across EVERY saved snapshot.
	for _, s := range snaps {
		var wantSum, wantCnt uint64
		for i := range n {
			gotV, gotVis := m.Read(i, s.ts, baseVals)
			if gotVis != s.alive[i] {
				t.Fatalf("snap ts=%d row=%d vis=%v want=%v", s.ts, i, gotVis, s.alive[i])
			}
			if gotVis && gotV != s.vals[i] {
				t.Fatalf("snap ts=%d row=%d val=%d want=%d", s.ts, i, gotV, s.vals[i])
			}
			if s.alive[i] {
				wantSum += s.vals[i]
				wantCnt++
			}
		}
		gotSum, gotCnt := m.ScanSum(s.ts, baseVals)
		if gotSum != wantSum || gotCnt != wantCnt {
			t.Fatalf("ScanSum ts=%d got=(%d,%d) want=(%d,%d)", s.ts, gotSum, gotCnt, wantSum, wantCnt)
		}
	}

	// AdvanceHorizon past all mutations -> all surviving non-deleted leaves restore allVisible.
	reclaimed, restored := m.AdvanceHorizon(numTx + 1)
	if reclaimed == 0 {
		t.Fatalf("expected reclaimed delta slots > 0")
	}
	st := m.Stats()
	if st.LiveDeltas != 0 {
		t.Fatalf("expected 0 live deltas after full AdvanceHorizon, got %d", st.LiveDeltas)
	}
	t.Logf("SI parity OK (%d snaps, %d txs): reclaimed=%d restored=%d dirty_left=%d",
		len(snaps), numTx, reclaimed, restored, st.DirtyLeaves)
}

func TestMVCCBitsetHorizonRestoresAllVisibleAndZeroAllocsWarm(t *testing.T) {
	const n = 65536
	baseVals := make([]uint64, n)
	for i := range n {
		baseVals[i] = uint64(i)
	}
	m := NewMVCCBitset(n)

	// Update + reclaim once to warm freeLists.
	if err := m.Update(100, 1, 999, baseVals); err != nil {
		t.Fatal(err)
	}
	if _, restored := m.AdvanceHorizon(1); restored != 1 {
		t.Fatalf("expected 1 restored leaf, got %d", restored)
	}
	if st := m.Stats(); st.DirtyLeaves != 0 || st.LiveDeltas != 0 {
		t.Fatalf("expected clean state, got %+v", st)
	}

	var ts uint64 = 2
	allocs := testing.AllocsPerRun(50, func() {
		ts++
		if err := m.Update(100, ts, ts, baseVals); err != nil {
			panic(err)
		}
		if v, vis := m.Read(100, ts, baseVals); !vis || v != ts {
			panic("bad read")
		}
		m.ScanSum(ts, baseVals)
		m.AdvanceHorizon(ts)
	})
	if allocs != 0 {
		t.Fatalf("Update+Read+ScanSum+AdvanceHorizon allocs/run = %.2f, want 0", allocs)
	}
}

func resignMVB1(src []byte) []byte {
	out := append([]byte(nil), src...)
	off := len(out) - mvbTrailerSize
	binary.LittleEndian.PutUint32(out[off:], crc32.Checksum(out[:off], castagnoliTable))
	return out
}

func TestMVCCBitsetCodecRoundTripAndFailClosed(t *testing.T) {
	const n = 16384
	baseVals := make([]uint64, n)
	for i := range n {
		baseVals[i] = uint64(i + 10)
	}
	m := NewMVCCBitset(n)
	if err := m.Update(5, 1, 111, baseVals); err != nil {
		t.Fatal(err)
	}
	if err := m.Delete(5000, 2, baseVals); err != nil {
		t.Fatal(err)
	}
	raw := m.MarshalInto(nil)
	reopened, err := OpenMVCCBitset(raw)
	if err != nil {
		t.Fatalf("OpenMVCCBitset: %v", err)
	}
	for _, ts := range []uint64{0, 1, 2} {
		s1, c1 := m.ScanSum(ts, baseVals)
		s2, c2 := reopened.ScanSum(ts, baseVals)
		if s1 != s2 || c1 != c2 {
			t.Fatalf("ts=%d mismatch: orig=(%d,%d) reopened=(%d,%d)", ts, s1, c1, s2, c2)
		}
	}

	cases := []struct {
		name string
		mut  func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 9; return resignMVB1(c) }},
		{"bad_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[len(c)-1] ^= 0xff; return c }},
		{"trailing_byte", func(b []byte) []byte { return append(append([]byte(nil), b...), 0) }},
		{"reserved_nonzero", func(b []byte) []byte { c := append([]byte(nil), b...); c[5] = 1; return resignMVB1(c) }},
		{"bad_dirty_count", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[20:24], 999)
			return resignMVB1(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenMVCCBitset(tc.mut(raw)); !errors.Is(err, ErrCorruptMVB1) {
				t.Fatalf("%s: got %v, want ErrCorruptMVB1", tc.name, err)
			}
		})
	}
}

func TestOpenMVCCBitsetRejectsNumRowsOverflowAndDeletedMismatch(t *testing.T) {
	// 1. numRows near math.MaxUint64 wraps (numRows+4095)>>12 to 0.
	empty := NewMVCCBitset(0).MarshalInto(nil)
	binary.LittleEndian.PutUint64(empty[8:16], math.MaxUint64)
	crc := crc32.Checksum(empty[:len(empty)-4], castagnoliTable)
	binary.LittleEndian.PutUint32(empty[len(empty)-4:], crc)
	if _, err := OpenMVCCBitset(empty); !errors.Is(err, ErrCorruptMVB1) {
		t.Fatalf("numRows overflow got %v, want ErrCorruptMVB1", err)
	}

	// 2. Tampered hasDeleted=0 while deletedBits has live tombstone bits.
	m := NewMVCCBitset(128)
	base := make([]uint64, 128)
	if err := m.Delete(7, 1, base); err != nil {
		t.Fatal(err)
	}
	frame := m.MarshalInto(nil)
	// Offset: 24B header + 8B allVisibleBits (1 word) + 4B leafID = 36 (flagByte).
	flagOff := mvbHeaderSize + len(m.allVisibleBits)*8 + 4
	if frame[flagOff] != 1 {
		t.Fatalf("expected hasDeleted flag=1 at offset %d, got %d", flagOff, frame[flagOff])
	}
	frame[flagOff] = 0
	crc = crc32.Checksum(frame[:len(frame)-4], castagnoliTable)
	binary.LittleEndian.PutUint32(frame[len(frame)-4:], crc)
	if _, err := OpenMVCCBitset(frame); !errors.Is(err, ErrCorruptMVB1) {
		t.Fatalf("hasDeleted mismatch got %v, want ErrCorruptMVB1", err)
	}
}

func TestMVCCBitset1MOverheadReport(t *testing.T) {
	const n = 1_000_000
	baseVals := make([]uint64, n)
	m := NewMVCCBitset(n)
	// Dirty 2 leaves (< 1% of 245 leaves) with 100 hot updates.
	for i := range 50 {
		if err := m.Update(i, uint64(i+1), uint64(i+100), baseVals); err != nil {
			t.Fatal(err)
		}
		if err := m.Update(500_000+i, uint64(i+1), uint64(i+200), baseVals); err != nil {
			t.Fatal(err)
		}
	}
	st := m.Stats()
	pgHeaderBytes := int64(n) * 24 // PostgreSQL 24 B/row tuple header
	t.Logf("1M rows (<1%% dirty): clean_header=%d B (%.6f bits/row, %.0fx less vs PG 24B/row) total_mvcc=%d B (%.1fx less vs PG 24MB)",
		st.HeaderBytes,
		float64(st.HeaderBytes*8)/float64(n),
		float64(pgHeaderBytes)/float64(st.HeaderBytes),
		st.TotalMVCCBytes,
		float64(pgHeaderBytes)/float64(st.TotalMVCCBytes))
}

type pgTupleHeader struct {
	xmin uint64
	xmax uint64
	cid  uint64 // 24 B/row mimicking PostgreSQL tuple header overhead
}

func BenchmarkMVCCBitset1MScan(b *testing.B) {
	const n = 1_000_000
	baseVals := make([]uint64, n)
	for i := range n {
		baseVals[i] = uint64(i & 255)
	}
	m := NewMVCCBitset(n)
	// Dirty 2 leaves (< 1% of 245 leaves) while 64 concurrent snapshots remain active.
	for i := range 64 {
		_ = m.Update(i*7, uint64(i+1), uint64(i+99), baseVals)
		_ = m.Update(500_000+i*11, uint64(i+1), uint64(i+77), baseVals)
	}
	hdrs := make([]pgTupleHeader, n)
	for i := range n {
		hdrs[i] = pgTupleHeader{xmin: 1, xmax: ^uint64(0)}
	}

	b.Run("MVB1_ScanSum_1M_1pct_dirty", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			s, c := m.ScanSum(uint64(i&63), baseVals)
			sink += s + c
		}
		_ = sink
		st := m.Stats()
		b.ReportMetric(float64(st.HeaderBytes), "hdr-B")
		b.ReportMetric(float64(st.TotalMVCCBytes), "tot-mvcc-B")
	})

	b.Run("PerRow24BHeader_ScanSum_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink uint64
		for i := range b.N {
			ts := uint64(i & 63)
			var s, c uint64
			for r := range n {
				h := hdrs[r]
				if h.xmin <= ts && ts < h.xmax {
					s += baseVals[r]
					c++
				}
			}
			sink += s + c
		}
		_ = sink
		b.ReportMetric(float64(n*24), "hdr-B")
	})
}

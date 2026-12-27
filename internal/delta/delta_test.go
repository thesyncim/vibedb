package delta

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"testing"
)

// memCrashDisk is a self-contained in-memory BlockIO backend supporting torn
// writes, truncation, and byte-level fault injection.
type memCrashDisk struct {
	data []byte
}

func (m *memCrashDisk) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative offset")
	}
	end := int(off) + len(p)
	if end > len(m.data) {
		if cap(m.data) >= end {
			m.data = m.data[:end]
		} else {
			grown := make([]byte, end, max(end*2, 4096))
			copy(grown, m.data)
			m.data = grown
		}
	}
	return copy(m.data[int(off):end], p), nil
}

func (m *memCrashDisk) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || int(off) >= len(m.data) {
		return 0, errors.New("EOF")
	}
	return copy(p, m.data[int(off):]), nil
}

func (m *memCrashDisk) Sync() error          { return nil }
func (m *memCrashDisk) Size() (int64, error) { return int64(len(m.data)), nil }
func (m *memCrashDisk) Truncate(size int64) error {
	if size < 0 {
		return errors.New("negative truncate")
	}
	if int(size) <= len(m.data) {
		m.data = m.data[:int(size)]
	}
	return nil
}

func TestCrashRecovery100kPoints(t *testing.T) {
	const numRecords = 24
	const numLeaves = 8
	disk := &memCrashDisk{}
	var encBuf []byte
	var nextLSN uint32 = 1
	var tailOff int64
	appendRec := func(r Record) (uint32, int64) {
		lsn := nextLSN
		nextLSN++
		r.Header.LSN = lsn
		var err error
		encBuf, err = EncodeRecordInto(encBuf[:0], r)
		if err != nil {
			t.Fatal(err)
		}
		n, err := disk.WriteAt(encBuf, tailOff)
		if err != nil {
			t.Fatal(err)
		}
		tailOff += int64(n)
		return lsn, tailOff
	}

	type oracleRec struct {
		leafID uint32
		keyFP  uint16
		lsn    uint32
		endOff int64
		fold   bool
	}
	var oracle []oracleRec
	for i := range numRecords {
		lid := uint32(i % numLeaves)
		payload := make([]byte, 32)
		keyFP := uint16(i + 1)
		binary.LittleEndian.PutUint16(payload[0:2], keyFP)
		binary.LittleEndian.PutUint32(payload[2:6], uint32(i*17))
		lsn, endOff := appendRec(Record{
			Header:  Header{LeafID: lid, CommitTS: uint32(i + 1), OpCount: 1, ColMask: 1},
			Payload: payload,
		})
		oracle = append(oracle, oracleRec{leafID: lid, keyFP: keyFP, lsn: lsn, endOff: endOff})
		if i == 11 {
			flsn, fendOff := appendRec(Record{
				Header:  Header{LeafID: 3, CommitTS: uint32(i + 1), Flags: FlagFoldMarker},
				Payload: make([]byte, 64),
			})
			oracle = append(oracle, oracleRec{leafID: 3, lsn: flsn, endOff: fendOff, fold: true})
		}
	}

	fullSnap := append([]byte(nil), disk.data...)
	expectedValidCount := func(cut int) (wantLSN uint32, wantOff int64, wantRecs uint64, wantFolds uint64) {
		for _, o := range oracle {
			if int64(cut) >= o.endOff {
				wantLSN = o.lsn
				wantOff = o.endOff
				if o.fold {
					wantFolds++
				} else {
					wantRecs++
				}
			} else {
				break
			}
		}
		return
	}

	posBound := func(pos int) int64 {
		var best int64
		for _, o := range oracle {
			if o.endOff <= int64(pos) {
				best = o.endOff
			} else {
				break
			}
		}
		return best
	}

	rng := rand.New(rand.NewPCG(2026, 77))
	idx := NewDeltaIndex(numLeaves, 128)
	faultDisk := &memCrashDisk{data: make([]byte, len(fullSnap))}

	// 100,000 simulated crash points across tail truncation, bit-flips, and torn 512B sectors.
	const totalPoints = 100000
	for p := range totalPoints {
		mode := p % 3
		var cut int
		switch mode {
		case 0: // Exact tail truncation sweep across every byte offset.
			cut = p % (len(fullSnap) + 1)
			faultDisk.data = append(faultDisk.data[:0], fullSnap[:cut]...)
		case 1: // Single bit-flip at random byte inside log.
			pos := rng.IntN(len(fullSnap))
			faultDisk.data = append(faultDisk.data[:0], fullSnap...)
			faultDisk.data[pos] ^= byte(1 << uint(rng.IntN(8)))
			cut = pos
		case 2: // Torn 512B sector: zero bytes from torn offset to sector boundary.
			pos := rng.IntN(len(fullSnap))
			end := min(len(fullSnap), ((pos/512)+1)*512)
			faultDisk.data = append(faultDisk.data[:0], fullSnap...)
			clear(faultDisk.data[pos:end])
			cut = pos
		}

		idx.Reset()
		res, err := Replay(faultDisk, 1, idx, nil)
		if err != nil {
			t.Fatalf("point %d (mode=%d cut=%d): unexpected error %v", p, mode, cut, err)
		}
		wantLSN, wantOff, _, _ := expectedValidCount(cut)
		if mode == 0 {
			if res.LastValidLSN != wantLSN || res.LastValidOffset != wantOff {
				t.Fatalf("truncate(%d): got (lsn=%d off=%d) want (lsn=%d off=%d)",
					cut, res.LastValidLSN, res.LastValidOffset, wantLSN, wantOff)
			}
		} else {
			// Find the exact first modified byte (a zeroed 0x00 byte is a no-op).
			firstDiff := -1
			for bi := range fullSnap {
				if faultDisk.data[bi] != fullSnap[bi] {
					firstDiff = bi
					break
				}
			}
			if firstDiff >= 0 {
				if res.LastValidOffset > posBound(firstDiff) {
					t.Fatalf("fault(mode=%d pos=%d firstDiff=%d): recovered past corrupt offset! got off=%d", mode, cut, firstDiff, res.LastValidOffset)
				}
			} else if res.LastValidOffset != int64(len(fullSnap)) {
				t.Fatalf("fault(mode=%d pos=%d): clean no-op tear stopped early at %d/%d", mode, cut, res.LastValidOffset, len(fullSnap))
			}
			// Verify atomic prefix invariant: replaying clean prefix matches oracle exactly.
			if res.LastValidLSN > 0 {
				var matched bool
				for _, o := range oracle {
					if o.lsn == res.LastValidLSN && o.endOff == res.LastValidOffset {
						matched = true
						break
					}
				}
				if !matched {
					t.Fatalf("fault(mode=%d pos=%d): non-atomic prefix (lsn=%d off=%d)", mode, cut, res.LastValidLSN, res.LastValidOffset)
				}
			}
		}
	}
}

func TestXORCompressAndFailClosed(t *testing.T) {
	orig := make([]byte, 512)
	orig[10] = 0xab
	orig[11] = 0xcd
	orig[300] = 0x7f
	comp := CompressXORInto(nil, orig)
	if len(comp) >= len(orig)/4 {
		t.Fatalf("expected strong XOR zero-RLE compression: comp=%d orig=%d", len(comp), len(orig))
	}
	decomp, err := DecompressXORInto(nil, comp)
	if err != nil || !bytes.Equal(orig, decomp) {
		t.Fatalf("round-trip failed: err=%v len=%d", err, len(decomp))
	}
	if _, err := DecompressXORInto(nil, []byte{0x00}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on truncated RLE, got %v", err)
	}
	if _, err := DecompressXORInto(nil, []byte{0x80}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on reserved tag, got %v", err)
	}
}

func TestDeltaIndexBackwardShiftAndZeroAllocs(t *testing.T) {
	idx := NewDeltaIndex(32, 256)
	for i := range 200 {
		if err := idx.Put(uint32(i%16), uint16(i+1), uint64(i*64)); err != nil {
			t.Fatal(err)
		}
	}
	if idx.Len() != 200 {
		t.Fatalf("len=%d want 200", idx.Len())
	}
	// Delete every other entry (triggers backward-shift relocation across chains).
	for i := 0; i < 200; i += 2 {
		if !idx.Delete(uint32(i%16), uint16(i+1)) {
			t.Fatalf("missing key %d", i)
		}
	}
	// Verify every surviving odd entry is still reachable and exact!
	for i := 1; i < 200; i += 2 {
		off, ok := idx.Lookup(uint32(i%16), uint16(i+1))
		if !ok || off != uint64(i*64) {
			t.Fatalf("surviving key %d mismatch: off=%d ok=%v", i, off, ok)
		}
	}
	// Delete leaf 3 completely.
	removed := idx.DeleteLeaf(3)
	if removed == 0 || idx.LeafPendingCount(3) != 0 {
		t.Fatalf("DeleteLeaf(3): removed=%d pending=%d", removed, idx.LeafPendingCount(3))
	}

	// Strict 0.00 allocs/run warm gate.
	payload := make([]byte, 32)
	binary.LittleEndian.PutUint16(payload[0:2], 7)
	rec := Record{Header: Header{LeafID: 1, LSN: 1, CommitTS: 1, OpCount: 1, ColMask: 1}, Payload: payload}
	encBuf := make([]byte, 0, 128)
	encBuf, _ = EncodeRecordInto(encBuf[:0], rec)

	allocs := testing.AllocsPerRun(100, func() {
		var err error
		encBuf, err = EncodeRecordInto(encBuf[:0], rec)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := DecodeRecordView(encBuf); err != nil {
			t.Fatal(err)
		}
		if err := idx.Put(2, 999, 12345); err != nil {
			t.Fatal(err)
		}
		if _, ok := idx.Lookup(2, 999); !ok {
			t.Fatal("missing lookup")
		}
		idx.Delete(2, 999)
	})
	if allocs != 0 {
		t.Fatalf("warm allocs/run = %.2f, want 0", allocs)
	}
}

// ============================================================================
// Benchmarks
// ============================================================================

func BenchmarkDeltaEncodeDecode(b *testing.B) {
	payload := make([]byte, 64)
	binary.LittleEndian.PutUint16(payload[0:2], 42)
	rec := Record{Header: Header{LeafID: 3, LSN: 1, CommitTS: 1, OpCount: 1, ColMask: 3}, Payload: payload}
	buf := make([]byte, 0, 128)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var err error
		buf, err = EncodeRecordInto(buf[:0], rec)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err := DecodeRecordView(buf); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDeltaIndexLookup(b *testing.B) {
	idx := NewDeltaIndex(64, 4096)
	for i := range 2048 {
		_ = idx.Put(uint32(i&63), uint16(i+1), uint64(i*128))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := i & 2047
		if _, ok := idx.Lookup(uint32(k&63), uint16(k+1)); !ok {
			b.Fatal("miss")
		}
	}
}

package delta

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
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

func TestBetaWriteAmpPhysics(t *testing.T) {
	betas := []float64{0.002, 0.02, 0.10}
	type workload struct {
		name         string
		leafBytes    int
		numLeaves    int
		numOps       int
		zipf         bool
		incompressib bool
		patchBytes   int
	}
	workloads := []workload{
		{name: "uniform_xor_compressed", leafBytes: 65536 - 64, numLeaves: 64, numOps: 8000, zipf: false, incompressib: false, patchBytes: 24},
		{name: "zipf099_xor_compressed", leafBytes: 65536 - 64, numLeaves: 64, numOps: 8000, zipf: true, incompressib: false, patchBytes: 24},
		{name: "uniform_random_incomp", leafBytes: 16384, numLeaves: 64, numOps: 2000, zipf: false, incompressib: true, patchBytes: 1024},
	}

	t.Logf("%-24s %7s %8s %8s %10s %10s %8s %8s", "WORKLOAD", "BETA", "d_c/d", "WA_meas", "WA_cont", "WA_disc", "ratio", "dbl_wr")
	for _, wl := range workloads {
		for _, beta := range betas {
			disk := &memCrashDisk{data: make([]byte, 0, 1<<20)}
			// Fold payload equals full logical leaf size (capped to uint16 max).
			log, err := NewLog(disk, LogConfig{
				LeafBytes:        wl.leafBytes,
				MaxBloatRatio:    beta,
				MaxLeaves:        wl.numLeaves,
				MaxDeltas:        wl.numOps + 64,
				FoldPayloadBytes: wl.leafBytes,
			})
			if err != nil {
				t.Fatalf("NewLog(%s, %.3f): %v", wl.name, beta, err)
			}

			rng := rand.New(rand.NewPCG(42, uint64(beta*100000)))
			var zipfGen *rand.Zipf
			if wl.zipf {
				zipfGen = rand.NewZipf(rng, 1.01, 1.0, uint64(wl.numLeaves-1)) // near-Zipf 0.99
			}
			patch := make([]byte, wl.patchBytes)
			for i := range wl.numOps {
				var lid uint32
				if zipfGen != nil {
					lid = uint32(zipfGen.Uint64())
				} else {
					lid = uint32(rng.IntN(wl.numLeaves))
				}
				binary.LittleEndian.PutUint16(patch[0:2], uint16(i))
				if wl.incompressib {
					for j := 2; j+8 <= len(patch); j += 8 {
						binary.LittleEndian.PutUint64(patch[j:j+8], rng.Uint64())
					}
				}
				var flags uint16
				payload := patch
				if !wl.incompressib {
					flags = FlagCompressed
				}
				if _, err := log.Commit(Record{
					Header: Header{
						LeafID:   lid,
						CommitTS: uint32(i + 1),
						OpCount:  1,
						Flags:    flags,
						ColMask:  1,
					},
					Payload: payload,
				}); err != nil {
					t.Fatalf("Commit(%d): %v", i, err)
				}
			}

			st := log.Stats()
			dc := float64(HeaderSize + wl.patchBytes + TrailerSize)
			d := float64(wl.leafBytes)
			dcOverD := dc / d
			waMeas := st.WriteAmp()
			waCont := dcOverD * (1.0 + 1.0/beta)
			kDisc := math.Max(1.0, math.Ceil((beta*d)/dc))
			dFold := float64(HeaderSize + wl.leafBytes + TrailerSize)
			waDisc := (kDisc*dc + dFold) / (kDisc * d)
			// Compare measured WA against discrete expectation when folds occurred.
			ratio := 1.0
			if st.FoldCount > 0 {
				ratio = waMeas / waDisc
			}
			t.Logf("%-24s %7.3f %8.5f %8.4f %10.4f %10.4f %8.2f %8.3f",
				wl.name, beta, dcOverD, waMeas, waCont, waDisc, ratio, st.DoubleWriteRatio())

			// Double-write check: DeviceBytesWritten <= 1.15 * EncodedBytes.
			if st.DoubleWriteRatio() > 1.15 {
				t.Fatalf("%s beta=%.3f double-write ratio %.3f > 1.15", wl.name, beta, st.DoubleWriteRatio())
			}
			// Physics check: when enough folds occur (amortizing tail), measured WA <= 1.25x discrete formula.
			if st.FoldCount >= uint64(wl.numLeaves) && (ratio > 1.25 || ratio < 0.70) {
				t.Fatalf("%s beta=%.3f WA ratio %.2f outside [0.70, 1.25] (meas=%.4f disc=%.4f folds=%d)",
					wl.name, beta, ratio, waMeas, waDisc, st.FoldCount)
			}
		}
	}
}

func TestCrashRecovery100kPoints(t *testing.T) {
	const numRecords = 24
	const numLeaves = 8
	disk := &memCrashDisk{}
	log, err := NewLog(disk, LogConfig{
		LeafBytes:        1024,
		MaxBloatRatio:    10.0, // keep all deltas unfolded so we verify full chain
		MaxLeaves:        numLeaves,
		MaxDeltas:        128,
		FoldPayloadBytes: 64,
	})
	if err != nil {
		t.Fatal(err)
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
		if _, err := log.Commit(Record{
			Header:  Header{LeafID: lid, CommitTS: uint32(i + 1), OpCount: 1, ColMask: 1},
			Payload: payload,
		}); err != nil {
			t.Fatal(err)
		}
		oracle = append(oracle, oracleRec{leafID: lid, keyFP: keyFP, lsn: log.NextLSN() - 1, endOff: log.TailOffset()})
		if i == 11 {
			if err := log.FoldLeaf(3, uint32(i+1), make([]byte, 64)); err != nil {
				t.Fatal(err)
			}
			oracle = append(oracle, oracleRec{leafID: 3, lsn: log.NextLSN() - 1, endOff: log.TailOffset(), fold: true})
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

func TestLogCommitIndexFullDoesNotWriteOrAdvance(t *testing.T) {
	disk := &memCrashDisk{}
	log, err := NewLog(disk, LogConfig{
		LeafBytes:     4096,
		MaxBloatRatio: 100.0,
		MaxLeaves:     16,
		MaxDeltas:     32,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 16)
	capEntries := log.Index().Cap()
	for i := range capEntries {
		binary.LittleEndian.PutUint16(payload[0:2], uint16(i+1))
		if _, err := log.Commit(Record{
			Header:  Header{LeafID: 1, CommitTS: uint32(i + 1), OpCount: 1, ColMask: 1},
			Payload: payload,
		}); err != nil {
			t.Fatalf("Commit(%d): %v", i, err)
		}
	}
	tailBefore := log.TailOffset()
	lsnBefore := log.NextLSN()
	recsBefore := log.Stats().DeltaRecords

	binary.LittleEndian.PutUint16(payload[0:2], uint16(capEntries+100))
	if _, err := log.Commit(Record{
		Header:  Header{LeafID: 1, CommitTS: 999, OpCount: 1, ColMask: 1},
		Payload: payload,
	}); !errors.Is(err, ErrIndexFull) {
		t.Fatalf("expected ErrIndexFull, got %v", err)
	}
	if log.TailOffset() != tailBefore || log.NextLSN() != lsnBefore || log.Stats().DeltaRecords != recsBefore {
		t.Fatalf("failed Commit mutated log state: tail=%d/%d lsn=%d/%d recs=%d/%d",
			log.TailOffset(), tailBefore, log.NextLSN(), lsnBefore, log.Stats().DeltaRecords, recsBefore)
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
	disk := &memCrashDisk{data: make([]byte, 0, 1<<20)}
	log, err := NewLog(disk, LogConfig{LeafBytes: 16384, MaxBloatRatio: 100.0, MaxLeaves: 16, MaxDeltas: 256})
	if err != nil {
		t.Fatal(err)
	}
	// Pre-warm log buffer to avoid resizing during measurement.
	if _, err := log.Commit(rec); err != nil {
		t.Fatal(err)
	}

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
		if _, err := log.Commit(rec); err != nil {
			t.Fatal(err)
		}
		if log.TailOffset() > 512<<10 {
			log.tailOff = 0
		}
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

func BenchmarkDeltaCommitFold(b *testing.B) {
	disk := &memCrashDisk{data: make([]byte, 0, 8<<20)}
	log, err := NewLog(disk, LogConfig{
		LeafBytes:        16384,
		MaxBloatRatio:    0.05,
		MaxLeaves:        64,
		MaxDeltas:        1024,
		FoldPayloadBytes: 16384,
	})
	if err != nil {
		b.Fatal(err)
	}
	payload := make([]byte, 64)
	binary.LittleEndian.PutUint16(payload[0:2], 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if log.TailOffset() > 4<<20 {
			log.tailOff = 0
		}
		if _, err := log.Commit(Record{
			Header:  Header{LeafID: uint32(i & 63), CommitTS: uint32(i + 1), OpCount: 1, ColMask: 1},
			Payload: payload,
		}); err != nil {
			b.Fatal(err)
		}
	}
}

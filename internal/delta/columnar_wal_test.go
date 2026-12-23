package delta

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/sim"
)

func makeOLTPBatches(totalRows, batchSize int) [][]WALMutation {
	rng := rand.New(rand.NewPCG(2026, 42))
	nBatches := totalRows / batchSize
	batches := make([][]WALMutation, nBatches)
	lsn := uint64(1000)
	ts := uint64(1_700_000_000_000)
	for bi := range nBatches {
		b := make([]WALMutation, batchSize)
		leaf := uint32(bi % 16)
		baseKey := uint64(bi * batchSize)
		var prevPayload [48]byte
		copy(prevPayload[:], "acct:tenant-0001|status:active  |bal:00000010000")
		for i := range batchSize {
			lsn++
			ts += uint64(rng.IntN(3))
			mask := uint16(0x0018) // typical 2-column hot update
			if i%16 == 0 {
				mask = 0x003F
			}
			// Hot row/leaf locality: slight mutation relative to prior payload.
			p := prevPayload
			if i%3 == 0 {
				leaf = uint32((bi + i/64) % 16)
			}
			bal := 10000 + (bi*batchSize+i)%5000
			p[40] = byte('0' + (bal/10000)%10)
			p[41] = byte('0' + (bal/1000)%10)
			p[42] = byte('0' + (bal/100)%10)
			p[43] = byte('0' + (bal/10)%10)
			p[44] = byte('0' + bal%10)
			p[14] = byte('0' + (i/16)%10)
			p[15] = byte('0' + i%4)
			prevPayload = p
			cp := make([]byte, len(p))
			copy(cp, p[:])
			b[i] = WALMutation{
				LSN:      lsn,
				CommitTS: ts,
				LeafID:   leaf,
				Key:      baseKey + uint64(i),
				ColMask:  mask,
				Payload:  cp,
			}
		}
		batches[bi] = b
	}
	return batches
}

func encodeRowWAL(dst []byte, batch []WALMutation) []byte {
	dst = dst[:0]
	for _, m := range batch {
		var hdr [32]byte
		binary.LittleEndian.PutUint64(hdr[0:8], m.LSN)
		binary.LittleEndian.PutUint64(hdr[8:16], m.CommitTS)
		binary.LittleEndian.PutUint32(hdr[16:20], m.LeafID)
		binary.LittleEndian.PutUint64(hdr[20:28], m.Key)
		binary.LittleEndian.PutUint16(hdr[28:30], m.ColMask)
		binary.LittleEndian.PutUint16(hdr[30:32], uint16(len(m.Payload)))
		dst = append(dst, hdr[:]...)
		dst = append(dst, m.Payload...)
	}
	return dst
}

func assertMutationsEqual(t *testing.T, got, want []WALMutation) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("len mismatch: got %d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].LSN != want[i].LSN ||
			got[i].CommitTS != want[i].CommitTS ||
			got[i].LeafID != want[i].LeafID ||
			got[i].Key != want[i].Key ||
			got[i].ColMask != want[i].ColMask ||
			!bytes.Equal(got[i].Payload, want[i].Payload) {
			t.Fatalf("mutation[%d] mismatch: got %+v want %+v", i, got[i], want[i])
		}
	}
}

func TestCWL1RoundTripAndZeroAllocs(t *testing.T) {
	batches := makeOLTPBatches(2048, 256)
	var sc CWL1Scratch
	var wal []byte
	var dec []WALMutation

	// Variable payload sizes + single-row batch edge case.
	edge := []WALMutation{
		{LSN: 1, CommitTS: 100, LeafID: 7, Key: 42, ColMask: 1, Payload: []byte{}},
		{LSN: 5, CommitTS: 101, LeafID: 7, Key: 10, ColMask: 1, Payload: []byte("alpha")},
		{LSN: 2, CommitTS: 99, LeafID: 9, Key: 999999999999, ColMask: 0xFFFF, Payload: []byte("bravo!")},
		{LSN: 2, CommitTS: 99, LeafID: 9, Key: 999999999999, ColMask: 0xFFFF, Payload: []byte("charli")},
	}
	edgeFrame, _, err := EncodeCWL1Into(nil, 1, edge, &sc)
	if err != nil {
		t.Fatalf("encode edge: %v", err)
	}
	dec, seq, consumed, err := DecodeCWL1Into(dec[:0], edgeFrame, &sc)
	if err != nil || seq != 1 || consumed != len(edgeFrame) {
		t.Fatalf("decode edge: seq=%d consumed=%d err=%v", seq, consumed, err)
	}
	assertMutationsEqual(t, dec, edge)

	single := edge[:1]
	sFrame, _, err := EncodeCWL1Into(nil, 2, single, &sc)
	if err != nil {
		t.Fatalf("encode single: %v", err)
	}
	dec, seq, consumed, err = DecodeCWL1Into(dec[:0], sFrame, &sc)
	if err != nil || seq != 2 || consumed != len(sFrame) {
		t.Fatalf("decode single: seq=%d consumed=%d err=%v", seq, consumed, err)
	}
	assertMutationsEqual(t, dec, single)

	// Full multi-batch stream round-trip.
	wal = wal[:0]
	for bi, b := range batches {
		wal, _, err = EncodeCWL1Into(wal, uint64(bi+1), b, &sc)
		if err != nil {
			t.Fatalf("encode batch %d: %v", bi, err)
		}
	}
	idx := 0
	validBytes, replayed, err := ReplayCWL1StreamInto(wal, dec[:0], &sc, func(seq uint64, got []WALMutation) error {
		if seq != uint64(idx+1) {
			t.Fatalf("seq mismatch: got %d want %d", seq, idx+1)
		}
		assertMutationsEqual(t, got, batches[idx])
		idx++
		return nil
	})
	if err != nil || validBytes != len(wal) || replayed != len(batches) {
		t.Fatalf("replay: valid=%d/%d batches=%d/%d err=%v", validBytes, len(wal), replayed, len(batches), err)
	}

	// Zero-alloc warm gate for both EncodeCWL1Into and DecodeCWL1Into.
	var frameBuf []byte
	frameBuf, _, err = EncodeCWL1Into(frameBuf[:0], 1, batches[0], &sc)
	if err != nil {
		t.Fatal(err)
	}
	dec, _, _, err = DecodeCWL1Into(dec[:0], frameBuf, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(100, func() {
		var e error
		frameBuf, _, e = EncodeCWL1Into(frameBuf[:0], 1, batches[0], &sc)
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("EncodeCWL1Into warm allocs: got %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		var e error
		dec, _, _, e = DecodeCWL1Into(dec[:0], frameBuf, &sc)
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("DecodeCWL1Into warm allocs: got %.2f, want 0", a)
	}
}

func TestCWL1FailClosedAnd10kSimDiskTornCrashes(t *testing.T) {
	batches := makeOLTPBatches(2048, 128) // 16 batches
	var sc CWL1Scratch
	var frames [][]byte
	var fullWAL []byte
	prefixEnds := make([]int, len(batches)+1)

	for bi, b := range batches {
		f, _, err := EncodeCWL1Into(nil, uint64(bi+1), b, &sc)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, f)
		fullWAL = append(fullWAL, f...)
		prefixEnds[bi+1] = len(fullWAL)
	}

	// Fail-closed single-bit flip check across every header & body field.
	var dec []WALMutation
	sample := frames[0]
	for pos := range len(sample) {
		bad := bytes.Clone(sample)
		bad[pos] ^= 0x01
		if _, _, _, err := DecodeCWL1Into(dec[:0], bad, &sc); err == nil {
			t.Fatalf("bit flip at byte %d/%d unexpectedly accepted", pos, len(sample))
		}
	}
	// Crafted non-zero reserved field with valid header CRC must fail closed.
	badRes := bytes.Clone(sample)
	badRes[20] = 1
	binary.LittleEndian.PutUint32(badRes[28:32], crc32.Checksum(badRes[0:28], castagnoliTable))
	if _, _, _, err := DecodeCWL1Into(dec[:0], badRes, &sc); err == nil {
		t.Fatal("reserved field unexpectedly accepted")
	}

	// Non-monotonic BatchSeq appended to valid stream must stop cleanly at tail.
	dupTail := append(bytes.Clone(frames[0]), frames[0]...)
	validBytes, nBatches, err := ReplayCWL1StreamInto(dupTail, dec[:0], &sc, nil)
	if err != nil || nBatches != 1 || validBytes != len(frames[0]) {
		t.Fatalf("dup seq tail: valid=%d batches=%d err=%v", validBytes, nBatches, err)
	}

	// 10,000 simulated torn 512B-sector crash points on internal/sim.Disk!
	disk := sim.NewDisk(len(fullWAL) * 2)
	const trials = 10_000
	validPrefixSet := make(map[int]int, len(prefixEnds))
	for k, end := range prefixEnds {
		validPrefixSet[end] = k
	}

	for trial := range trials {
		// Pick a durable prefix k in [0..len(batches)-1] and append remaining frames unsynced.
		k := trial % len(batches)
		disk.LoadDurable(fullWAL[:prefixEnds[k]])
		off := int64(prefixEnds[k])
		for bi := k; bi < len(batches); bi++ {
			if _, err := disk.WriteAt(frames[bi], off); err != nil {
				t.Fatal(err)
			}
			off += int64(len(frames[bi]))
		}

		// Mix deterministic 512B-sector torn modes and randomized multi-op drops/reorders.
		var img []byte
		switch trial % 4 {
		case 0:
			sec := 1 + (trial/4)%4
			img = disk.CrashAtWriteTorn(0, sec, sim.TornPrefix)
		case 1:
			sec := 1 + (trial/4)%4
			img = disk.CrashAtWriteTorn(0, sec, sim.TornSuffix)
		case 2:
			img = disk.CrashAtWriteTorn(0, 0, sim.TornOddSectors)
		default:
			img = disk.CrashAndRecover(uint64(trial+1), sim.DiskFaultConfig{
				DropProb:    0.25,
				TornProb:    0.50,
				ReorderProb: 0.25,
			})
		}

		gotIdx := 0
		vb, nb, err := ReplayCWL1StreamInto(img, dec[:0], &sc, func(seq uint64, got []WALMutation) error {
			if seq != uint64(gotIdx+1) {
				t.Fatalf("trial %d: non-contiguous seq %d want %d", trial, seq, gotIdx+1)
			}
			assertMutationsEqual(t, got, batches[gotIdx])
			gotIdx++
			return nil
		})
		if err != nil {
			t.Fatalf("trial %d: unexpected replay err: %v", trial, err)
		}
		wantBatches, ok := validPrefixSet[vb]
		if !ok || wantBatches != nb || nb < k {
			t.Fatalf("trial %d: invalid atomic boundary vb=%d nb=%d durable_k=%d", trial, vb, nb, k)
		}
	}
}

func BenchmarkCWL1vsRowWAL_64k(b *testing.B) {
	const totalRows = 65_536
	const batchSize = 256
	batches := makeOLTPBatches(totalRows, batchSize)

	var rawWAL []byte
	var rawBatch []byte
	var lz4Comp lz4.Compressor
	var lz4Total int
	var gzTotal int
	var cwlWAL []byte
	var sc CWL1Scratch
	var lz4Buf = make([]byte, lz4.CompressBlockBound(batchSize*128))
	var gzBuf bytes.Buffer

	for bi, batch := range batches {
		rawBatch = encodeRowWAL(rawBatch[:0], batch)
		rawWAL = append(rawWAL, rawBatch...)

		n, _ := lz4Comp.CompressBlock(rawBatch, lz4Buf)
		lz4Total += n + 4

		gzBuf.Reset()
		gw := gzip.NewWriter(&gzBuf)
		_, _ = gw.Write(rawBatch)
		_ = gw.Close()
		gzTotal += gzBuf.Len()

		var err error
		cwlWAL, _, err = EncodeCWL1Into(cwlWAL, uint64(bi+1), batch, &sc)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Logf("65,536 OLTP writes (256-tx batches, %d B raw WAL):", len(rawWAL))
	b.Logf("  Row WAL (Raw) : %7d B (%6.2f B/tx, 1.00x)", len(rawWAL), float64(len(rawWAL))/totalRows)
	b.Logf("  Row WAL + LZ4 : %7d B (%6.2f B/tx, %.2fx)", lz4Total, float64(lz4Total)/totalRows, float64(len(rawWAL))/float64(lz4Total))
	b.Logf("  Row WAL + gzip: %7d B (%6.2f B/tx, %.2fx)", gzTotal, float64(gzTotal)/totalRows, float64(len(rawWAL))/float64(gzTotal))
	b.Logf("  CWL1 Transp.  : %7d B (%6.2f B/tx, %.2fx)", len(cwlWAL), float64(len(cwlWAL))/totalRows, float64(len(rawWAL))/float64(len(cwlWAL)))

	var encBuf []byte
	var decBuf []WALMutation
	encBuf = make([]byte, 0, len(cwlWAL))
	decBuf = make([]WALMutation, batchSize)
	b.Run("Encode_64k", func(b *testing.B) {
		b.SetBytes(int64(len(rawWAL)))
		b.ReportAllocs()
		for range b.N {
			encBuf = encBuf[:0]
			for bi, batch := range batches {
				encBuf, _, _ = EncodeCWL1Into(encBuf, uint64(bi+1), batch, &sc)
			}
		}
	})
	b.Run("Replay_64k", func(b *testing.B) {
		b.SetBytes(int64(len(rawWAL)))
		b.ReportAllocs()
		for range b.N {
			_, _, _ = ReplayCWL1StreamInto(cwlWAL, decBuf[:0], &sc, nil)
		}
	})
}

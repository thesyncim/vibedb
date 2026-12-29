package seglog

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/storeio/zerospan"
	"os"
	"testing"
)

func TestCanonicalUvarintParity(t *testing.T) {
	cases := [][]byte{
		{0x00},
		{0x01},
		{0x7f},
		{0x80, 0x01},
		{0x80, 0x00},       // non-canonical zero
		{0x81, 0x00},       // non-canonical 1
		{0x81, 0x80, 0x00}, // non-canonical 1 (3 bytes)
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01},
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}, // overflow
		{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01},
		{0x80}, // truncated
	}
	for i, raw := range cases {
		var canonical [10]byte
		wantVal, n := binary.Uvarint(raw)
		wantOK := n > 0 && binary.PutUvarint(canonical[:], wantVal) == n

		c := canonicalCursor{data: raw}
		gotVal := c.uvarint()
		err := c.err
		if (err == nil) != wantOK || (wantOK && (gotVal != wantVal || c.off != n)) {
			t.Fatalf("cursor case %d (%x): got=(%d,%d,%v) want=(%d,%d,%v)", i, raw, gotVal, c.off, err, wantVal, n, wantOK)
		}

		gotR, rerr := readCanonicalUvarint(bytes.NewReader(raw))
		if (rerr == nil) != wantOK || (wantOK && gotR != wantVal) {
			t.Fatalf("reader case %d (%x): got=(%d,%v) want=(%d,%v)", i, raw, gotR, rerr, wantVal, wantOK)
		}
	}
}

func TestAllZeroAndTrailingZeroParity(t *testing.T) {
	var buf [65]byte
	for n := range len(buf) {
		slice := buf[:n]
		if !allZero(slice) {
			t.Fatalf("allZero len=%d want true", n)
		}
		if got := zerospan.Trailing(slice); got != n {
			t.Fatalf("trailingZeroBytes len=%d got=%d", n, got)
		}
		if isAllZeroBytes(slice) != (n > 0) {
			t.Fatalf("isAllZeroBytes len=%d mismatch", n)
		}
		for pos := range n {
			slice[pos] = 0x5a
			if allZero(slice) {
				t.Fatalf("allZero len=%d pos=%d want false", n, pos)
			}
			if isAllZeroBytes(slice) {
				t.Fatalf("isAllZeroBytes len=%d pos=%d want false", n, pos)
			}
			wantTZ := n - pos - 1
			if got := zerospan.Trailing(slice); got != wantTZ {
				t.Fatalf("trailingZeroBytes len=%d pos=%d got=%d want=%d", n, pos, got, wantTZ)
			}
			slice[pos] = 0
		}
	}
}

func TestCarryCheckpointRetirementsSemanticsAndZeroAllocs(t *testing.T) {
	id1 := fileID{1}
	id2 := fileID{2}
	id3 := fileID{3}
	id4 := fileID{4}
	h1 := [32]byte{1}
	h2 := [32]byte{2}
	h3 := [32]byte{3}
	h4 := [32]byte{4}

	store := &metadataStore{
		slotIndex:  0,
		bankUsable: [2]bool{true, true},
		bankSlots: [2]metadataSlot{
			{CheckpointID: id1, CheckpointHash: h1, PreviousCheckpointID: id2, PreviousCheckpointHash: h2},
			{CheckpointID: id3, CheckpointHash: h3, PreviousCheckpointID: id4, PreviousCheckpointHash: h4},
		},
	}
	baseNext := metadataSlot{CheckpointID: id1, CheckpointHash: h1}
	next := baseNext
	if err := store.carryCheckpointRetirements(&next); err != nil {
		t.Fatal(err)
	}
	if next.RetiredCheckpointCount != 2 || next.RetiredCheckpoints[0].ID != id3 || next.RetiredCheckpoints[1].ID != id4 {
		t.Fatalf("unexpected retired checkpoints: count=%d %+v", next.RetiredCheckpointCount, next.RetiredCheckpoints[:next.RetiredCheckpointCount])
	}

	// Conflicting hash in opposite bank fails closed.
	bad := *store
	bad.bankSlots[1].CheckpointID = id3
	bad.bankSlots[1].CheckpointHash = [32]byte{9}
	cand := baseNext
	cand.RetiredCheckpointCount = 1
	cand.RetiredCheckpoints[0] = retiredCheckpointDescriptor{ID: id3, Hash: h3}
	if err := bad.carryCheckpointRetirements(&cand); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt on conflicting hash, got %v", err)
	}

	if a := testing.AllocsPerRun(100, func() {
		n := baseNext
		if err := store.carryCheckpointRetirements(&n); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("carryCheckpointRetirements allocated %v times warm, want 0", a)
	}
}

func makeBenchRouteEntries(n int) []routeEntry {
	entries := make([]routeEntry, n)
	var batch WaveID
	batch[0] = 7
	for i := range n {
		entries[i] = routeEntry{
			Term:         uint64(1 + i/32),
			Type:         0,
			ExtentOffset: uint64(segmentHeaderBytes + (i/8)*4096),
			ExtentBytes:  4096,
			ExtentID:     uint64(1 + i/8),
			DataOffset:   uint64((i % 8) * 128),
			DataBytes:    128,
			BatchID:      batch,
		}
	}
	return entries
}

func makeBenchSealedRuns(n int) []sealedGroupRun {
	runs := make([]sealedGroupRun, n)
	for i := range n {
		k := byte(1 + i%4)
		var wid WaveID
		wid[0] = k
		var dig [32]byte
		dig[0] = k
		runs[i] = sealedGroupRun{
			GroupID:           uint64(i + 1),
			First:             1,
			Last:              10,
			DescriptorOrdinal: uint64(i),
			DescriptorCount:   1,
			BlockEntries:      sealedDefaultBlockEntries,
			ExtentOffset:      segmentHeaderBytes,
			ExtentBytes:       1024,
			Summary: sealedRunSummary{
				LastIndex:          10,
				LastTerm:           1,
				LatestWaveID:       wid,
				LatestWaveDigest:   dig,
				LatestWaveSequence: uint64(k),
			},
		}
	}
	return runs
}

func TestSeglogCodecHotPathsZeroAllocs(t *testing.T) {
	hdr := segmentHeader{ID: 2, Generation: 2, PreviousID: 1, LogID: testLogID, FileID: fileID{1}, Capacity: 1 << 20}
	ftr := segmentFooter{ID: 2, Generation: 2, Records: 10, DataBytes: 4096, IndexOffset: 4096, IndexBytes: sealedIndexHeaderBytes}
	entries := makeBenchRouteEntries(256)
	payloadBuf := make([]byte, 0, sealedMaxBlockRouteBytes)
	decoded := make([]routeEntry, 256)
	var hb [segmentIdentityBytes]byte
	if a := testing.AllocsPerRun(100, func() {
		marshalSegmentHeaderInto(&hb, hdr)
		if hb[0] != 'V' {
			t.Fatal("bad hdr")
		}
	}); a != 0 {
		t.Errorf("marshalSegmentHeaderInto allocated %v times warm, want 0", a)
	}
	var fb [segmentFooterBytes]byte
	if a := testing.AllocsPerRun(100, func() {
		marshalSegmentFooterInto(&fb, ftr)
		if fb[0] != 'V' {
			t.Fatal("bad ftr")
		}
	}); a != 0 {
		t.Errorf("marshalSegmentFooterInto allocated %v times warm, want 0", a)
	}
	var enc []byte
	var err error
	if a := testing.AllocsPerRun(100, func() {
		enc, err = appendRoutePayload(payloadBuf[:0], entries)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Errorf("appendRoutePayload allocated %v times warm, want 0", a)
	}
	var metaBuf [metadataSlotBytes]byte
	metaSlot := metadataSlot{
		Generation:  1,
		LogID:       testLogID,
		CatalogTail: metadataCatalogStart,
		Active:      activeDescriptor{FileID: fileID{1}, ID: 1, Generation: 1, Capacity: 1 << 20},
	}
	mac := hmac.New(sha256.New, testAuthKey[:])
	var sum [32]byte
	if a := testing.AllocsPerRun(100, func() {
		if merr := marshalMetadataSlotMAC(metaBuf[:], metaSlot, mac, &sum); merr != nil {
			panic(merr)
		}
	}); a != 0 {
		t.Errorf("marshalMetadataSlotMAC allocated %v times warm, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		dec, derr := decodeRoutePayload(enc, uint32(len(entries)), decoded[:0])
		if derr != nil || len(dec) != len(entries) {
			panic(derr)
		}
	}); a != 0 {
		t.Errorf("decodeRoutePayload allocated %v times warm, want 0", a)
	}
}

func BenchmarkAllZero4K(b *testing.B) {
	buf := make([]byte, 4096)
	b.ResetTimer()
	for range b.N {
		if !allZero(buf) {
			b.Fatal("expected zero")
		}
	}
}

func BenchmarkTrailingZero4K(b *testing.B) {
	buf := make([]byte, 4096)
	buf[0] = 1
	b.ResetTimer()
	for range b.N {
		if zerospan.Trailing(buf) != 4095 {
			b.Fatal("bad tz")
		}
	}
}

func BenchmarkRoutePayloadEncodeDecode256(b *testing.B) {
	entries := makeBenchRouteEntries(256)
	encBuf := make([]byte, 0, sealedMaxBlockRouteBytes)
	decBuf := make([]routeEntry, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		enc, err := appendRoutePayload(encBuf[:0], entries)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := decodeRoutePayload(enc, 256, decBuf[:0]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalSegmentHeaderFooter(b *testing.B) {
	hdr := segmentHeader{ID: 2, Generation: 2, PreviousID: 1, LogID: testLogID, FileID: fileID{1}, Capacity: 1 << 20}
	ftr := segmentFooter{ID: 2, Generation: 2, Records: 10, DataBytes: 4096, IndexOffset: 4096, IndexBytes: sealedIndexHeaderBytes}
	var hb [segmentIdentityBytes]byte
	var fb [segmentFooterBytes]byte
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		marshalSegmentHeaderInto(&hb, hdr)
		marshalSegmentFooterInto(&fb, ftr)
		if hb[0] == 0 || fb[0] == 0 {
			b.Fatal("bad")
		}
	}
}

func BenchmarkCarryCheckpointRetirements(b *testing.B) {
	id1, id2, id3, id4 := fileID{1}, fileID{2}, fileID{3}, fileID{4}
	h1, h2, h3, h4 := [32]byte{1}, [32]byte{2}, [32]byte{3}, [32]byte{4}
	store := &metadataStore{
		slotIndex:  0,
		bankUsable: [2]bool{true, true},
		bankSlots: [2]metadataSlot{
			{CheckpointID: id1, CheckpointHash: h1, PreviousCheckpointID: id2, PreviousCheckpointHash: h2},
			{CheckpointID: id3, CheckpointHash: h3, PreviousCheckpointID: id4, PreviousCheckpointHash: h4},
		},
	}
	baseNext := metadataSlot{CheckpointID: id1, CheckpointHash: h1}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		n := baseNext
		if err := store.carryCheckpointRetirements(&n); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSealedDirectory16(b *testing.B) {
	runs := makeBenchSealedRuns(16)
	dst := make([]byte, 0, 4096)
	dec := make([]sealedGroupRun, 0, 16)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		enc, retryBytes, retryCount, err := appendSealedDirectory(dst[:0], runs)
		if err != nil {
			b.Fatal(err)
		}
		hdr := sealedIndexHeader{
			TotalBytes:     sealedIndexHeaderBytes + uint32(len(enc)),
			Runs:           uint32(len(runs)),
			DirectoryBytes: uint32(len(enc)),
			RetryBytes:     retryBytes,
			RetryCount:     retryCount,
		}
		if dec, err = decodeSealedDirectoryInto(enc, hdr, dec[:0]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMarshalMetadataSlot(b *testing.B) {
	var buf [metadataSlotBytes]byte
	slot := metadataSlot{
		Generation:  1,
		LogID:       testLogID,
		CatalogTail: metadataCatalogStart,
		Active:      activeDescriptor{FileID: fileID{1}, ID: 1, Generation: 1, Capacity: 1 << 20},
	}
	mac := hmac.New(sha256.New, testAuthKey[:])
	var sum [32]byte
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := marshalMetadataSlotMAC(buf[:], slot, mac, &sum); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPrepareWaveWarm(b *testing.B) {
	dir := b.TempDir()
	e, err := CreateEngineAuthenticated(dir, testLogID, testAuthKey, 64<<20)
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	e.SetDataSyncForTesting(func(*os.File) error { return nil })
	if err := e.Reserve(64<<10, 4096, 128); err != nil {
		b.Fatal(err)
	}
	const groups = 4
	for g := uint64(1); g <= groups; g++ {
		if err := e.ReserveGroup(g, 128); err != nil {
			b.Fatal(err)
		}
	}
	payload := make([]byte, 128)
	batches := make([]ReadyBatch, groups)
	for i := range groups {
		g := uint64(i + 1)
		var rd [16]byte
		rd[0] = byte(g)
		batches[i] = ReadyBatch{
			GroupID:         g,
			NodeIncarnation: 1,
			ReadyID:         1,
			ReadyDigest:     rd,
			Hard:            &HardState{Term: 1, Commit: 1},
			Entries:         []Entry{{Index: 1, Term: 1, Data: payload}},
		}
	}
	var wID WaveID
	wID[0] = 1
	w := Wave{ID: wID, Batches: batches}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		frame, _, events, perr := e.prepareWave(w, true)
		if perr != nil || len(frame) == 0 || len(events) == 0 {
			b.Fatalf("prepareWave failed: %v", perr)
		}
	}
}

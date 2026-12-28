package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

const tornWriteFaultSeed = int64(0x6003cafe)

func flipBitCopy(src []byte, offset int, mask byte) []byte {
	out := make([]byte, len(src))
	copy(out, src)
	out[offset] ^= mask
	return out
}

func zeroRangeCopy(src []byte, start, end int) []byte {
	out := make([]byte, len(src))
	copy(out, src)
	if start < 0 {
		start = 0
	}
	if end > len(out) {
		end = len(out)
	}
	clear(out[start:end])
	return out
}

func appendGarbageCopy(src []byte, n int, rng *rand.Rand) []byte {
	out := make([]byte, len(src)+n)
	copy(out, src)
	for i := len(src); i < len(out); i++ {
		out[i] = byte(rng.Intn(256))
	}
	if n > 0 && bytes.Equal(out[len(src):], make([]byte, n)) {
		out[len(src)] = 0xA5
	}
	return out
}

func sectorBounds(total int) []int {
	var cuts []int
	for off := 0; off < total; off += 512 {
		cuts = append(cuts, off)
	}
	return cuts
}

func runNoPanic(fn func() error) (err error, panicked any) {
	defer func() {
		if r := recover(); r != nil {
			panicked = r
		}
	}()
	return fn(), nil
}

// TestTornWriteSealedContainerV2 injects truncation, 512B zeroed sector tears,
// bit-flips (header, descriptors, metadata, SHA-256, CRCs, payloads), trailing
// garbage, and directory corruption against SealedContainerV2.
func TestTornWriteSealedContainerV2(t *testing.T) {
	t.Logf("TestTornWriteSealedContainerV2 seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed))
	dir := t.TempDir()
	cleanPath := filepath.Join(dir, "clean.vseal")
	magic := [8]byte{'V', 'F', 'L', 'T', '0', '0', '0', '2'}

	sec1Data := make([]byte, 512*8)
	for i := 0; i < len(sec1Data); i += 8 {
		binary.LittleEndian.PutUint64(sec1Data[i:], uint64(0x1000+i))
	}
	sec2Data := make([]byte, 1024*4)
	for i := 0; i < len(sec2Data); i += 4 {
		binary.LittleEndian.PutUint32(sec2Data[i:], uint32(0x2000+i))
	}
	sec3Data := bytes.Repeat([]byte("sealed-fault-payload-0123456789!"), 64)
	metaBytes := []byte("sealed-sidecar-meta-v2")

	sections := []SealedSectionInput{
		{ID: 1, ElemSize: 8, Length: uint64(len(sec1Data)), Write: func(w io.Writer) error { _, err := w.Write(sec1Data); return err }},
		{ID: 2, ElemSize: 4, Length: uint64(len(sec2Data)), Write: func(w io.Writer) error { _, err := w.Write(sec2Data); return err }},
		{ID: 3, ElemSize: 1, Length: uint64(len(sec3Data)), Write: func(w io.Writer) error { _, err := w.Write(sec3Data); return err }},
	}
	ordMeta := OrdinalMeta{Generation: 17, Count: 512, TierACount: 128}
	if err := WriteSealedV2Atomic(cleanPath, magic, 0x3, ordMeta, metaBytes, sections); err != nil {
		t.Fatalf("WriteSealedV2Atomic: %v", err)
	}
	cleanBytes, err := os.ReadFile(cleanPath)
	if err != nil {
		t.Fatalf("ReadFile clean: %v", err)
	}

	// Verify clean open succeeds and matches exact bytes.
	verifyClean := func(c *SealedContainerV2) error {
		defer func() { _ = c.Close() }()
		if got := c.Header(); got.Generation != 17 || got.OrdinalCount != 512 || got.SectionCount != 3 {
			return fmt.Errorf("unexpected header: %+v", got)
		}
		if !bytes.Equal(c.SidecarMeta(), metaBytes) {
			return fmt.Errorf("sidecar meta mismatch")
		}
		for _, want := range []struct {
			id   uint32
			data []byte
		}{
			{1, sec1Data}, {2, sec2Data}, {3, sec3Data},
		} {
			_, got, ok := c.Section(want.id)
			if !ok || !bytes.Equal(got, want.data) {
				return fmt.Errorf("section %d mismatch (ok=%v len=%d)", want.id, ok, len(got))
			}
		}
		return nil
	}
	clean, err := OpenSealedV2(cleanPath, magic, SealedOpenOptions{
		VerifyFullSHA256:      true,
		HasExpectedGeneration: true,
		ExpectedGeneration:    17,
	})
	if err != nil {
		t.Fatalf("clean OpenSealedV2: %v", err)
	}
	if err := verifyClean(clean); err != nil {
		t.Fatalf("verify clean: %v", err)
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		p := filepath.Join(dir, "fault.vseal")
		if err := os.WriteFile(p, mutated, 0o600); err != nil {
			t.Fatalf("%s: write: %v", label, err)
		}
		var opened *SealedContainerV2
		openErr, panicked := runNoPanic(func() error {
			c, err := OpenSealedV2(p, magic, SealedOpenOptions{
				VerifyFullSHA256:      true,
				HasExpectedGeneration: true,
				ExpectedGeneration:    17,
			})
			if err == nil {
				opened = c
			}
			return err
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		if openErr == nil {
			defer func() { _ = opened.Close() }()
			t.Fatalf("%s: expected explicit error on corrupted sealed container, got nil", label)
		}
	}

	// 1. Truncations: empty, header cuts, sector cuts, EOF-1.
	truncOffsets := []int{0, 1, 7, 51, 52, 56, 64, 96, SealedHeaderSize - 1, SealedHeaderSize,
		SealedHeaderSize + SealedSectionDescSize - 1, SectionAlign - 512, SectionAlign - 1,
		SectionAlign, SectionAlign + 512, len(cleanBytes) - 512, len(cleanBytes) - 16, len(cleanBytes) - 1}
	for _, off := range truncOffsets {
		if off >= 0 && off < len(cleanBytes) {
			testCase(fmt.Sprintf("trunc/%d", off), cleanBytes[:off])
		}
	}

	// 2. Zeroed 512B sectors across header page and start of each section.
	for _, start := range []int{0, 512, SectionAlign, SectionAlign + 512,
		2 * SectionAlign, 3 * SectionAlign, len(cleanBytes) - 512} {
		if start+512 <= len(cleanBytes) {
			mut := zeroRangeCopy(cleanBytes, start, start+512)
			if !bytes.Equal(mut, cleanBytes) {
				testCase(fmt.Sprintf("zero512/%d", start), mut)
			}
		}
	}

	// 3. Targeted bit-flips: magic, version, flags, HeaderCRC32C, FileSHA256,
	// section descriptors, sidecar meta, and each section's first/last bytes.
	metaStart := SealedHeaderSize + 3*SealedSectionDescSize
	targeted := []int{
		0, 7, 8, 12, 16, 20, 24, 32, 40, 48, 52, 55, 64, 95,
		SealedHeaderSize, SealedHeaderSize + 8, SealedHeaderSize + 16, SealedHeaderSize + 24,
		SealedHeaderSize + SealedSectionDescSize,
		SealedHeaderSize + 2*SealedSectionDescSize,
		metaStart, metaStart + len(metaBytes) - 1,
		SectionAlign, SectionAlign + len(sec1Data) - 1,
		2 * SectionAlign, 2*SectionAlign + len(sec2Data) - 1,
		3 * SectionAlign, 3*SectionAlign + len(sec3Data) - 1,
		// Zero-padding tail inside header page and section page must fail closed.
		metaStart + len(metaBytes), SectionAlign - 1, SectionAlign + len(sec1Data),
	}
	for _, off := range targeted {
		if off < len(cleanBytes) {
			testCase(fmt.Sprintf("flip/%d", off), flipBitCopy(cleanBytes, off, 0x01))
		}
	}

	// 4. Deterministic random bit-flips across entire container.
	for i := range 24 {
		off := rng.Intn(len(cleanBytes))
		mask := byte(1 << uint(rng.Intn(8)))
		testCase(fmt.Sprintf("randflip/%d@%d", i, off), flipBitCopy(cleanBytes, off, mask))
	}

	// 5. Trailing garbage bytes appended past FileSize.
	for _, extra := range []int{1, 17, 512, SectionAlign} {
		testCase(fmt.Sprintf("trailing/%d", extra), appendGarbageCopy(cleanBytes, extra, rng))
	}

	t.Logf("TestTornWriteSealedContainerV2 scenarios=%d", scenarios.Load())
}

// TestTornWriteCompactPrimaryStripe injects truncation, 512B zeroed sector tears,
// bit-flips, and trailing garbage against VCS1 compact primary stripe pages.
func TestTornWriteCompactPrimaryStripe(t *testing.T) {
	t.Logf("TestTornWriteCompactPrimaryStripe seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 1))

	cleanPage, cleanView, records := compactPrimaryTestPage(t, 256, false)
	if cleanView.Len() != len(records) {
		t.Fatalf("clean rows=%d want %d", cleanView.Len(), len(records))
	}
	storeID := unifiedTestStoreID()
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	bounds := unifiedTestBounds()
	makeRef := func(length int) PageRef {
		return PageRef{
			Offset: 4096, Length: uint32(length), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		}
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		openErr, panicked := runNoPanic(func() error {
			view, err := OpenCompactPrimaryStripe(mutated, storeID, 0, makeRef(len(mutated)), 1, bounds)
			if err != nil {
				return err
			}
			// If a page somehow opens, verify every single row matches ground truth.
			if view.Len() != len(records) {
				t.Fatalf("%s: SILENT CORRUPTION rows=%d want %d", label, view.Len(), len(records))
			}
			var kbuf, vbuf []byte
			for row := range records {
				k, ok := view.AppendKey(kbuf[:0], row)
				if !ok || !bytes.Equal(k, records[row].Key) {
					t.Fatalf("%s: SILENT CORRUPTION row=%d key mismatch ok=%v", label, row, ok)
				}
				if _, ok := view.AppendValue(vbuf[:0], row); !ok {
					t.Fatalf("%s: SILENT CORRUPTION row=%d value decode failed", label, row)
				}
			}
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		if openErr == nil {
			t.Fatalf("%s: expected explicit corruption error on mutated VCS1 stripe, got nil", label)
		}
	}

	// Truncation cuts: empty, header, payload, 512B boundaries, trailer.
	cuts := []int{0, 1, PageHeaderSize - 1, PageHeaderSize, PageHeaderSize + 1,
		PageHeaderSize + compactPrimaryHeaderBytes - 1, len(cleanPage) / 2,
		len(cleanPage) - PageTrailerSize, len(cleanPage) - PageTrailerSize + 1, len(cleanPage) - 1}
	for _, off := range sectorBounds(len(cleanPage)) {
		cuts = append(cuts, off)
	}
	for _, off := range cuts {
		if off >= 0 && off < len(cleanPage) {
			testCase(fmt.Sprintf("trunc/%d", off), cleanPage[:off])
		}
	}

	// Zeroed 512B sectors across the entire page.
	for _, start := range sectorBounds(len(cleanPage)) {
		mut := zeroRangeCopy(cleanPage, start, start+512)
		if !bytes.Equal(mut, cleanPage) {
			testCase(fmt.Sprintf("zero512/%d", start), mut)
		}
	}

	// Targeted bit-flips: header, stripe magic, payload, trailer.
	targeted := []int{
		0, 7, 16, PageHeaderSize - 1,
		PageHeaderSize, PageHeaderSize + 3, PageHeaderSize + 4, PageHeaderSize + 39,
		len(cleanPage) / 2,
		len(cleanPage) - PageTrailerSize - 1,
		len(cleanPage) - PageTrailerSize,
		len(cleanPage) - 4,
		len(cleanPage) - 1,
	}
	for _, off := range targeted {
		if off >= 0 && off < len(cleanPage) {
			testCase(fmt.Sprintf("flip/%d", off), flipBitCopy(cleanPage, off, 0x04))
		}
	}
	for i := range 32 {
		off := rng.Intn(len(cleanPage))
		testCase(fmt.Sprintf("randflip/%d@%d", i, off), flipBitCopy(cleanPage, off, byte(1<<uint(rng.Intn(8)))))
	}

	// Trailing garbage.
	for _, extra := range []int{1, 16, 512} {
		testCase(fmt.Sprintf("trailing/%d", extra), appendGarbageCopy(cleanPage, extra, rng))
	}

	t.Logf("TestTornWriteCompactPrimaryStripe scenarios=%d", scenarios.Load())
}

// TestTornWriteColumnarPrimaryLeaf injects truncation, 512B zeroed sector tears,
// bit-flips, and trailing garbage against VCSB columnar primary leaves.
func TestTornWriteColumnarPrimaryLeaf(t *testing.T) {
	t.Logf("TestTornWriteColumnarPrimaryLeaf seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 2))

	storeID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	bucket := BucketID(7)
	logicalID, ok := CommonPrimaryLeafLogicalID(bucket)
	if !ok {
		t.Fatal("CommonPrimaryLeafLogicalID failed")
	}
	keys, batch := makeTestColumnarBatch(128)
	defer columnbatch.PutBatch(batch)
	var builder ColumnarPrimaryLeafBuilder
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	cleanPage, err := EncodeBestColumnarPrimaryLeaf(
		dst,
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 3, Bucket: bucket},
		keys, batch, &builder,
	)
	if err != nil {
		t.Fatalf("EncodeBestColumnarPrimaryLeaf: %v", err)
	}
	cleanPage = append([]byte(nil), cleanPage...)
	bounds := CommonPrimaryLeafBounds{
		FileEnd:           1 << 20,
		NextLogicalID:     CommonPrimaryLeafFirstDynamicLogicalID + 100,
		AllocationQuantum: 4096,
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		openErr, panicked := runNoPanic(func() error {
			ref := PageRef{
				Offset: 4096, LogicalID: logicalID, Generation: 3,
				Length: uint32(len(mutated)), Kind: PagePrimaryLeaf,
			}
			view, err := OpenColumnarPrimaryLeaf(mutated, storeID, bucket, ref, 3, bounds)
			if err != nil {
				return err
			}
			if view.Len() != len(keys) {
				t.Fatalf("%s: SILENT CORRUPTION rows=%d want %d", label, view.Len(), len(keys))
			}
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		if openErr == nil {
			t.Fatalf("%s: expected explicit error on mutated VCSB leaf, got nil", label)
		}
	}

	for _, off := range []int{0, 1, PageHeaderSize - 1, PageHeaderSize, PageHeaderSize + 4,
		len(cleanPage) / 2, len(cleanPage) - PageTrailerSize, len(cleanPage) - 1} {
		if off < len(cleanPage) {
			testCase(fmt.Sprintf("trunc/%d", off), cleanPage[:off])
		}
	}
	for _, start := range sectorBounds(len(cleanPage)) {
		mut := zeroRangeCopy(cleanPage, start, start+512)
		if !bytes.Equal(mut, cleanPage) {
			testCase(fmt.Sprintf("zero512/%d", start), mut)
		}
	}
	for _, off := range []int{0, PageHeaderSize, PageHeaderSize + 3, len(cleanPage) / 3,
		len(cleanPage) - PageTrailerSize, len(cleanPage) - 1} {
		if off < len(cleanPage) {
			testCase(fmt.Sprintf("flip/%d", off), flipBitCopy(cleanPage, off, 0x08))
		}
	}
	for i := range 32 {
		off := rng.Intn(len(cleanPage))
		testCase(fmt.Sprintf("randflip/%d@%d", i, off), flipBitCopy(cleanPage, off, byte(1<<uint(rng.Intn(8)))))
	}
	for _, extra := range []int{1, 512} {
		testCase(fmt.Sprintf("trailing/%d", extra), appendGarbageCopy(cleanPage, extra, rng))
	}

	t.Logf("TestTornWriteColumnarPrimaryLeaf scenarios=%d", scenarios.Load())
}

// TestTornWriteIndexTermLeaf injects truncation, 512B zeroed sectors, bit-flips,
// and trailing garbage against IndexTermLeaf pages.
func TestTornWriteIndexTermLeaf(t *testing.T) {
	t.Logf("TestTornWriteIndexTermLeaf seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 3))

	fixture := makeIndexTermLeafFixture(t, 48, 1)
	storeID := indexTermLeafTestStoreID()
	clean, err := AppendIndexTermLeaf(nil, storeID, fixture.terms)
	if err != nil {
		t.Fatalf("AppendIndexTermLeaf: %v", err)
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		openErr, panicked := runNoPanic(func() error {
			view, err := OpenIndexTermLeaf(mutated, storeID, fixture.lookup)
			if err != nil {
				return err
			}
			if view.Len() != len(fixture.terms) {
				t.Fatalf("%s: SILENT CORRUPTION Len=%d want %d", label, view.Len(), len(fixture.terms))
			}
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		if openErr == nil {
			t.Fatalf("%s: expected explicit error on mutated IndexTermLeaf, got nil", label)
		}
	}

	for _, off := range []int{0, 1, 16, 64, len(clean) / 2, len(clean) - 16, len(clean) - 1} {
		if off < len(clean) {
			testCase(fmt.Sprintf("trunc/%d", off), clean[:off])
		}
	}
	for _, start := range sectorBounds(len(clean)) {
		mut := zeroRangeCopy(clean, start, start+512)
		if !bytes.Equal(mut, clean) {
			testCase(fmt.Sprintf("zero512/%d", start), mut)
		}
	}
	for i := range 32 {
		off := rng.Intn(len(clean))
		testCase(fmt.Sprintf("randflip/%d@%d", i, off), flipBitCopy(clean, off, byte(1<<uint(rng.Intn(8)))))
	}
	for _, extra := range []int{1, 19, 512} {
		testCase(fmt.Sprintf("trailing/%d", extra), appendGarbageCopy(clean, extra, rng))
	}

	t.Logf("TestTornWriteIndexTermLeaf scenarios=%d", scenarios.Load())
}

// TestTornWriteTxnMarker injects byte-by-byte tail truncations, 512B sector
// tears, bit-flips, and trailing garbage against TxnMarker (txn.vtm).
// Every recovery must yield either an explicit error or an exact atomic prefix
// of committed decisions (never a torn/corrupted decision or panic).
func TestTornWriteTxnMarker(t *testing.T) {
	t.Logf("TestTornWriteTxnMarker seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 4))

	dir := t.TempDir()
	path := filepath.Join(dir, "txn.vtm")
	marker, err := CreateTxnMarker(path, TxnMarkerOptions{})
	if err != nil {
		t.Fatalf("CreateTxnMarker: %v", err)
	}
	type wantDecision struct {
		txnID   uint64
		targets []TxnTableRef
	}
	var want []wantDecision
	for i := uint64(1); i <= 4; i++ {
		targets := []TxnTableRef{
			{StoreID: [16]byte{byte(i), 1}, JournalID: [16]byte{byte(i), 2}, PreparedGeneration: 10 + i},
			{StoreID: [16]byte{byte(i), 3}, JournalID: [16]byte{byte(i), 4}, PreparedGeneration: 20 + i},
		}
		if _, err := marker.AppendDecision(i, targets); err != nil {
			t.Fatalf("AppendDecision(%d): %v", i, err)
		}
		want = append(want, wantDecision{txnID: i, targets: targets})
	}
	if _, err := marker.AppendRetirement([16]byte{99, 1, 2}); err != nil {
		t.Fatalf("AppendRetirement: %v", err)
	}
	if err := marker.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	cursor := int(marker.Cursor())
	if err := marker.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	cleanBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	liveEnd := txnMarkerRegionStart + cursor

	checkDecisionsPrefix := func(label string, dec *TxnDecisions) {
		var got []wantDecision
		dec.RangeDecisions(func(txnID uint64, targets []TxnTableRef) bool {
			cp := append([]TxnTableRef(nil), targets...)
			got = append(got, wantDecision{txnID: txnID, targets: cp})
			return true
		})
		if len(got) > len(want) {
			t.Fatalf("%s: SILENT CORRUPTION recovered %d decisions > committed %d", label, len(got), len(want))
		}
		for i := range got {
			if got[i].txnID != want[i].txnID || len(got[i].targets) != len(want[i].targets) {
				t.Fatalf("%s: SILENT CORRUPTION decision[%d]=%+v want=%+v", label, i, got[i], want[i])
			}
			for j := range got[i].targets {
				if got[i].targets[j] != want[i].targets[j] {
					t.Fatalf("%s: SILENT CORRUPTION decision[%d].targets[%d]=%+v want=%+v",
						label, i, j, got[i].targets[j], want[i].targets[j])
				}
			}
		}
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		subDir := t.TempDir()
		p := filepath.Join(subDir, "txn.vtm")
		if err := os.WriteFile(p, mutated, 0o600); err != nil {
			t.Fatalf("%s: write: %v", label, err)
		}
		_, panicked := runNoPanic(func() error {
			m, dec, err := OpenTxnMarker(p, TxnMarkerOptions{})
			if err != nil {
				return err
			}
			defer func() { _ = m.Close() }()
			checkDecisionsPrefix(label, dec)
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
	}

	// 1. Truncations across header slots and live record region.
	for _, off := range []int{0, 1, 256, TxnMarkerHeaderSize - 1, TxnMarkerHeaderSize,
		txnMarkerRegionStart - 1, txnMarkerRegionStart} {
		testCase(fmt.Sprintf("trunc/%d", off), cleanBytes[:off])
	}
	// Every 32 bytes across the live record region + final 512B boundary.
	for off := txnMarkerRegionStart; off < liveEnd; off += 32 {
		testCase(fmt.Sprintf("trunc-live/%d", off), cleanBytes[:off])
	}
	testCase(fmt.Sprintf("trunc-live/%d", liveEnd-1), cleanBytes[:liveEnd-1])

	// 2. Zeroed 512B sectors across header and live records.
	for off := 0; off < liveEnd; off += 512 {
		testCase(fmt.Sprintf("zero512/%d", off), zeroRangeCopy(cleanBytes, off, off+512))
	}

	// 3. Bit-flips in header slots and live records.
	for off := 0; off < txnMarkerRegionStart; off += 64 {
		testCase(fmt.Sprintf("hdr-flip/%d", off), flipBitCopy(cleanBytes, off, 0x20))
	}
	for i := range 40 {
		off := txnMarkerRegionStart + rng.Intn(max(1, liveEnd-txnMarkerRegionStart))
		testCase(fmt.Sprintf("live-flip/%d@%d", i, off), flipBitCopy(cleanBytes, off, byte(1<<uint(rng.Intn(8)))))
	}

	// 4. Trailing garbage appended past live cursor (inside region) and past EOF.
	for _, extra := range []int{1, 17, 512} {
		inRegion := append([]byte(nil), cleanBytes...)
		if liveEnd+extra <= len(inRegion) {
			for i := liveEnd; i < liveEnd+extra; i++ {
				inRegion[i] = byte(rng.Intn(254) + 1)
			}
			testCase(fmt.Sprintf("tail-garbage-inregion/%d", extra), inRegion)
		}
		testCase(fmt.Sprintf("tail-garbage-eof/%d", extra), appendGarbageCopy(cleanBytes, extra, rng))
	}

	t.Logf("TestTornWriteTxnMarker scenarios=%d", scenarios.Load())
}

// TestTornWriteRecoveryJournal injects truncations, 512B zeroed sector tears,
// bit-flips, and trailing garbage against RecoveryJournal files.
// Recovery must yield either an explicit error or an exact atomic prefix of
// committed records matching the reference list.
func TestTornWriteRecoveryJournal(t *testing.T) {
	t.Logf("TestTornWriteRecoveryJournal seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 5))

	dir := t.TempDir()
	path := filepath.Join(dir, "clean.vjl")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	storeID := [16]byte{0x10, 0x20, 0x30, 0x40}
	journalID := [16]byte{0xaa, 0xbb, 0xcc, 0xdd}
	hdr := RecoveryJournalHeader{
		Format:         RecoveryJournalFormat,
		StoreID:        storeID,
		JournalID:      journalID,
		PageSize:       4096,
		SectorSize:     RecoveryJournalMinSectorSize,
		BaseGeneration: 1,
		BaseSequence:   1,
		Capacity:       64 << 10,
	}
	rj, err := CreateRecoveryJournal(f, hdr)
	if err != nil {
		_ = f.Close()
		t.Fatalf("CreateRecoveryJournal: %v", err)
	}

	type wantRec struct {
		seq   uint64
		gen   uint64
		kind  uint16
		key   []byte
		value []byte
	}
	var want []wantRec
	for i := uint64(1); i <= 6; i++ {
		kind := uint16(RecoveryRecordKindPut)
		key := []byte(fmt.Sprintf("key-%03d", i))
		val := bytes.Repeat([]byte{byte('a' + i)}, int(120+i*30))
		if i == 4 {
			kind = RecoveryRecordKindDelete
			val = nil
		}
		seq, err := rj.Append(kind, 1+i, key, val)
		if err != nil {
			_ = rj.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		want = append(want, wantRec{seq: seq, gen: 1 + i, kind: kind, key: key, value: val})
	}
	if err := rj.Sync(false); err != nil {
		_ = rj.Close()
		t.Fatalf("Sync: %v", err)
	}
	liveEnd := RecoveryJournalHeaderSize*recoveryJournalHeaderSlots + int(rj.Cursor())
	if err := rj.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	cleanBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	var scenarios atomic.Int64
	testCase := func(label string, mutated []byte) {
		scenarios.Add(1)
		p := filepath.Join(t.TempDir(), "fault.vjl")
		if err := os.WriteFile(p, mutated, 0o600); err != nil {
			t.Fatalf("%s: write: %v", label, err)
		}
		_, panicked := runNoPanic(func() error {
			jf, err := os.OpenFile(p, os.O_RDWR, 0o600)
			if err != nil {
				return err
			}
			defer func() { _ = jf.Close() }()
			j, err := OpenRecoveryJournal(jf)
			if err != nil {
				return err
			}
			defer func() { _ = j.Close() }()
			var got []wantRec
			if err := j.Replay(1, func(rec RecoveryRecord) error {
				got = append(got, wantRec{
					seq:   rec.Sequence,
					gen:   rec.Generation,
					kind:  rec.Kind,
					key:   append([]byte(nil), rec.Key...),
					value: append([]byte(nil), rec.Value...),
				})
				return nil
			}); err != nil {
				return err
			}
			if len(got) > len(want) {
				t.Fatalf("%s: SILENT CORRUPTION replayed %d records > committed %d", label, len(got), len(want))
			}
			for i := range got {
				if got[i].seq != want[i].seq || got[i].gen != want[i].gen ||
					got[i].kind != want[i].kind ||
					!bytes.Equal(got[i].key, want[i].key) ||
					!bytes.Equal(got[i].value, want[i].value) {
					t.Fatalf("%s: SILENT CORRUPTION rec[%d] mismatch: got=%+v want=%+v", label, i, got[i], want[i])
				}
			}
			return nil
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
	}

	hdrEnd := RecoveryJournalHeaderSize * recoveryJournalHeaderSlots
	for _, off := range []int{0, 1, 256, RecoveryJournalHeaderSize - 1, RecoveryJournalHeaderSize, hdrEnd - 1, hdrEnd} {
		testCase(fmt.Sprintf("trunc-hdr/%d", off), cleanBytes[:off])
	}
	for off := hdrEnd; off < liveEnd; off += 64 {
		testCase(fmt.Sprintf("trunc-live/%d", off), cleanBytes[:off])
	}
	for off := 0; off < liveEnd; off += 512 {
		testCase(fmt.Sprintf("zero512/%d", off), zeroRangeCopy(cleanBytes, off, off+512))
	}
	for off := 0; off < hdrEnd; off += 64 {
		testCase(fmt.Sprintf("hdr-flip/%d", off), flipBitCopy(cleanBytes, off, 0x40))
	}
	for i := range 40 {
		off := hdrEnd + rng.Intn(max(1, liveEnd-hdrEnd))
		testCase(fmt.Sprintf("live-flip/%d@%d", i, off), flipBitCopy(cleanBytes, off, byte(1<<uint(rng.Intn(8)))))
	}
	for _, extra := range []int{1, 17, 512} {
		inRegion := append([]byte(nil), cleanBytes...)
		if liveEnd+extra <= len(inRegion) {
			for i := liveEnd; i < liveEnd+extra; i++ {
				inRegion[i] = byte(rng.Intn(254) + 1)
			}
			testCase(fmt.Sprintf("tail-garbage-inregion/%d", extra), inRegion)
		}
		testCase(fmt.Sprintf("tail-garbage-eof/%d", extra), appendGarbageCopy(cleanBytes, extra, rng))
	}

	t.Logf("TestTornWriteRecoveryJournal scenarios=%d", scenarios.Load())
}

// TestTornWriteRootVectorAndMaterializationJournal exercises alternating-slot
// RootVector banks and MaterializationJournal slots under truncation, 512B
// zeroed sector tears, and bit-flips.
func TestTornWriteRootVectorAndMaterializationJournal(t *testing.T) {
	t.Logf("TestTornWriteRootVectorAndMaterializationJournal seed=0x%x", tornWriteFaultSeed)
	rng := rand.New(rand.NewSource(tornWriteFaultSeed + 6))

	var scenarios atomic.Int64

	// Part A: RootVector dual-slot banks.
	vecOld := rootVectorTestFixture(t, 4, 5)
	vecNew := rootVectorTestFixture(t, 8, 9)
	vecNew.Sequence = 2
	bankBytes, err := RootVectorBankBytes(len(vecOld.Members))
	if err != nil {
		t.Fatal(err)
	}
	slot0 := make([]byte, bankBytes)
	slot1 := make([]byte, bankBytes)
	if _, err := EncodeRootVectorBank(slot0, vecOld); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeRootVectorBank(slot1, vecNew); err != nil {
		t.Fatal(err)
	}
	var scratch RootVectorScratch
	for i := range 24 {
		off := rng.Intn(bankBytes)
		mask := byte(1 << uint(rng.Intn(8)))
		// Single-slot corruption must fall back cleanly to the intact slot.
		corrupt1 := flipBitCopy(slot1, off, mask)
		scenarios.Add(1)
		_, panicked := runNoPanic(func() error {
			got, _, picked, converged, err := scratch.Inspect(slot0, corrupt1)
			if err != nil {
				t.Fatalf("rv-single/%d@%d: unexpected error when slot0 intact: %v", i, off, err)
			}
			if converged || picked != 0 || !RootVectorSameContent(got, vecOld) {
				t.Fatalf("rv-single/%d@%d: SILENT CORRUPTION picked=%d converged=%v", i, off, picked, converged)
			}
			return nil
		})
		if panicked != nil {
			t.Fatalf("rv-single/%d: PANIC: %v", i, panicked)
		}

		// Dual-slot corruption must fail closed (ensure slot0 is actually mutated).
		corrupt0 := flipBitCopy(slot0, off, mask)
		scenarios.Add(1)
		err, panicked := runNoPanic(func() error {
			_, _, _, _, err := scratch.Inspect(corrupt0, corrupt1)
			return err
		})
		if panicked != nil {
			t.Fatalf("rv-dual/%d: PANIC: %v", i, panicked)
		}
		if err == nil {
			t.Fatalf("rv-dual/%d: expected error when both slots corrupted", i)
		}
	}

	// Part B: MaterializationJournal slot.
	fixture := newMaterializationJournalFixture(t, 42)
	mjClean := encodeMaterializationFixture(t, fixture)
	testMJ := func(label string, mutated []byte) {
		scenarios.Add(1)
		err, panicked := runNoPanic(func() error {
			_, err := OpenMaterializationJournal(mutated)
			return err
		})
		if panicked != nil {
			t.Fatalf("%s: PANIC: %v", label, panicked)
		}
		if err == nil {
			t.Fatalf("%s: expected error on corrupted MaterializationJournal, got nil", label)
		}
	}
	for _, off := range []int{0, 1, 64, 512, len(mjClean) / 2, len(mjClean) - 1} {
		if off < len(mjClean) {
			testMJ(fmt.Sprintf("mj-trunc/%d", off), mjClean[:off])
		}
	}
	for off := 0; off < len(mjClean); off += 512 {
		mut := zeroRangeCopy(mjClean, off, off+512)
		if !bytes.Equal(mut, mjClean) {
			testMJ(fmt.Sprintf("mj-zero512/%d", off), mut)
		}
	}
	for i := range 24 {
		off := rng.Intn(len(mjClean))
		testMJ(fmt.Sprintf("mj-flip/%d@%d", i, off), flipBitCopy(mjClean, off, byte(1<<uint(rng.Intn(8)))))
	}

	t.Logf("TestTornWriteRootVectorAndMaterializationJournal scenarios=%d", scenarios.Load())
}

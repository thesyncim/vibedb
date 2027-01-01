package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func makeMacroColumnarKey(group, row int) []byte {
	key := bytes.Repeat([]byte{'p'}, 128)
	key[0] = byte('a' + (group/26)%26)
	key[1] = byte('a' + group%26)
	key[len(key)-1] = byte('0' + row)
	return key
}

func buildMacroColumnarBatch(startGroup, groupCount, rowsPerGroup int, payloadBytes int) ([][]byte, *columnbatch.Batch) {
	total := groupCount * rowsPerGroup
	keys := make([][]byte, 0, total)
	b := columnbatch.GetBatch()
	b.ResetSchema(
		columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
		columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeBytes},
	)
	// Use incompressible pseudo-random bytes per row so each row occupies a
	// dedicated leaf (~1 row per 48 KiB leaf) and 540 leaves reliably exceed
	// the 16-anchor-page boundary with 128-byte fences.
	buf := make([]byte, payloadBytes)
	for g := range groupCount {
		group := startGroup + g
		for r := range rowsPerGroup {
			id := group*rowsPerGroup + r
			keys = append(keys, makeMacroColumnarKey(group, r))
			b.Cols[0].AppendInt64(int64(id))
			b.Cols[1].AppendInt64(int64(id%1000 + 1))
			x := uint64(id)*2654435761 + 17
			for i := range buf {
				x = x*6364136223846793005 + 1442695040888963407
				buf[i] = byte(x >> 56)
			}
			b.Cols[2].AppendBytes(buf)
		}
	}
	b.Rows = total
	return keys, b
}

func TestColumnarMultiTabletMacroSplit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "macro_columnar.vdb")
	f := openTestColumnarFile(t, path)
	opts := Options{
		Durability:    DurabilityAsyncVisible,
		ResidentBytes: 128 << 20,
		MaxKeyBytes:   256,
	}
	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const (
		totalGroups  = 180
		rowsPerGroup = 3
		totalRows    = totalGroups * rowsPerGroup // 540 leaves > ~432 anchor limit
		payloadBytes = 36 << 10                   // 1 row per 48 KiB leaf
		batchGroups  = 20
	)

	// Seed the first 60 groups (180 rows) and pin a pre-split snapshot.
	var preSplitSnap *Snapshot
	var preSplitSum int64
	var wantSum int64
	allKeys := make([][]byte, 0, totalRows)

	for startGroup := 0; startGroup < totalGroups; startGroup += batchGroups {
		count := min(batchGroups, totalGroups-startGroup)
		keys, b := buildMacroColumnarBatch(startGroup, count, rowsPerGroup, payloadBytes)
		if err := col.PutColumnarBatch(keys, b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch groups [%d,%d): %v", startGroup, startGroup+count, err)
		}
		for i := range len(keys) {
			id := int64(startGroup*rowsPerGroup + i)
			wantSum += id%1000 + 1
		}
		allKeys = append(allKeys, keys...)
		columnbatch.PutBatch(b)

		if startGroup+count == 60 {
			preSplitSum = wantSum
			preSplitSnap, err = col.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot pre-split: %v", err)
			}
		}
	}

	stats := col.Stats()
	if stats.PrimaryMacroSplits == 0 {
		t.Fatalf("expected PrimaryMacroSplits > 0, got 0 (required=%d)", stats.PrimaryMacroSplitRequired)
	}
	if stats.PrimaryMacroSplitRequired != 0 {
		t.Fatalf("expected PrimaryMacroSplitRequired == 0, got %d", stats.PrimaryMacroSplitRequired)
	}

	// Verify resident router spans >= 2 distinct tablets.
	router := col.primaryRouter.Load()
	if router == nil {
		t.Fatal("nil primaryRouter after macro-split")
	}
	tablets := make(map[uint32]int)
	for rank := range router.Len() {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			t.Fatalf("RouteAtRank(%d) failed", rank)
		}
		tid, _, ok := storeio.SplitTabletLocalIdentityBucket(uint32(route.Bucket))
		if !ok {
			t.Fatalf("invalid bucket %d", route.Bucket)
		}
		tablets[tid]++
	}
	if len(tablets) < 2 {
		t.Fatalf("expected >= 2 tablets after macro-split, got %d (%v)", len(tablets), tablets)
	}
	t.Logf("VCLF macro-split: %d tablets (%v), macroSplits=%d", len(tablets), tablets, stats.PrimaryMacroSplits)

	// Verify snapshot isolation: pre-split snapshot must still observe exact 180 rows & sum.
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var snapRows int
	var snapSum int64
	if err := preSplitSnap.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
		s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
		snapSum += s
		snapRows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("preSplitSnap.ScanColumnarInto: %v", err)
	}
	if snapRows != 60*rowsPerGroup || snapSum != preSplitSum {
		t.Fatalf("pre-split snapshot got rows=%d sum=%d, want %d / %d", snapRows, snapSum, 60*rowsPerGroup, preSplitSum)
	}
	if err := preSplitSnap.Close(); err != nil {
		t.Fatalf("preSplitSnap.Close: %v", err)
	}

	// Verify exact Len(), sorted projected scan, and SIMD sum across all tablets.
	if col.Len() != totalRows {
		t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
	}
	verifyScan := func(label string, c *Table, wantRows int, expectSum int64) {
		t.Helper()
		var gotRows int
		var gotSum int64
		prevID := int64(-1)
		if err := c.ScanColumnarInto([]int{0, 1}, dst, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				id := b.Cols[0].Int64(r)
				if id <= prevID {
					return fmt.Errorf("%s: out-of-order id %d after %d", label, id, prevID)
				}
				prevID = id
			}
			s, _, _ := columnbatch.SumInt64(&b.Cols[1], nil)
			gotSum += s
			gotRows += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("%s ScanColumnarInto: %v", label, err)
		}
		if gotRows != wantRows || gotSum != expectSum {
			t.Fatalf("%s scan got rows=%d sum=%d, want %d / %d", label, gotRows, gotSum, wantRows, expectSum)
		}
	}
	verifyScan("post-macro-split", col, totalRows, wantSum)

	// Verify FindKey (GetColumnarInto) across tablet boundaries (first, middle, last, miss).
	rowDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(rowDst)
	for _, probeIdx := range []int{0, 1, totalRows/2 - 1, totalRows / 2, totalRows - 2, totalRows - 1} {
		found, err := col.GetColumnarInto(allKeys[probeIdx], []int{0, 1}, rowDst)
		if err != nil || !found {
			t.Fatalf("GetColumnarInto(%d): found=%v err=%v", probeIdx, found, err)
		}
		if rowDst.Rows != 1 || rowDst.Cols[0].Int64(0) != int64(probeIdx) || rowDst.Cols[1].Int64(0) != int64(probeIdx%1000+1) {
			t.Fatalf("GetColumnarInto(%d) value mismatch: id=%d amt=%d", probeIdx, rowDst.Cols[0].Int64(0), rowDst.Cols[1].Int64(0))
		}
	}
	if found, err := col.GetColumnarInto([]byte("zzz-missing-key"), []int{0}, rowDst); err != nil || found {
		t.Fatalf("GetColumnarInto miss: found=%v err=%v", found, err)
	}

	// Verify CompactOnline on the multi-tablet VCLF table.
	if _, err := col.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline multi-tablet: %v", err)
	}
	verifyScan("post-compact-online", col, totalRows, wantSum)

	// Verify DeleteColumnarKeys across all tablets + inline tailReclaim.
	infoBeforeDelete, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat before delete: %v", err)
	}
	delCount := (totalRows * 3) / 4
	delKeys := allKeys[:delCount]
	for i := range delCount {
		wantSum -= int64(i%1000 + 1)
	}
	deleted, err := col.DeleteColumnarKeys(delKeys)
	if err != nil || deleted != delCount {
		t.Fatalf("DeleteColumnarKeys across tablets: deleted=%d err=%v, want %d", deleted, err, delCount)
	}
	remaining := totalRows - delCount
	if col.Len() != uint64(remaining) {
		t.Fatalf("Len() after cross-tablet delete = %d, want %d", col.Len(), remaining)
	}
	verifyScan("post-delete", col, remaining, wantSum)
	if found, err := col.GetColumnarInto(allKeys[0], []int{0}, rowDst); err != nil || found {
		t.Fatalf("deleted key 0 still found: found=%v err=%v", found, err)
	}
	if found, err := col.GetColumnarInto(allKeys[totalRows-1], []int{0}, rowDst); err != nil || !found || rowDst.Cols[0].Int64(0) != int64(totalRows-1) {
		t.Fatalf("surviving key %d lookup failed: found=%v err=%v", totalRows-1, found, err)
	}
	infoAfterDelete, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat after delete: %v", err)
	}
	t.Logf("VCLF multi-tablet delete: size before=%d after=%d", infoBeforeDelete.Size(), infoAfterDelete.Size())

	// Flush, Close, Verify, and Reopen!
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	f.Close()

	fV := openTestColumnarFile(t, path)
	report, err := Verify(fV)
	fV.Close()
	if err != nil || !report.OK() {
		t.Fatalf("Verify after multi-tablet macro-split: err=%v findings=%+v", err, report.Findings)
	}
	if report.Documents != remaining {
		t.Fatalf("Verify documents=%d want %d", report.Documents, remaining)
	}

	f2 := openTestColumnarFile(t, path)
	col2, err := Open(f2, opts)
	if err != nil {
		f2.Close()
		t.Fatalf("Open after multi-tablet macro-split: %v", err)
	}
	defer func() {
		_ = col2.Close()
		_ = f2.Close()
	}()
	if col2.Len() != uint64(remaining) {
		t.Fatalf("reopened Len()=%d want %d", col2.Len(), remaining)
	}
	verifyScan("reopened-multi-tablet", col2, remaining, wantSum)
}

func TestColumnarSalvageCatalogLossAndCorruptLeaf(t *testing.T) {
	createSource := func(t *testing.T, totalRows int) (*os.File, int64) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "src.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, Options{Durability: DurabilitySync})
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		var sum int64
		for start := 0; start < totalRows; start += 1000 {
			n := min(1000, totalRows-start)
			keys, b := buildColumnarTestBatch(start, n)
			if err := col.PutColumnarBatch(keys, b); err != nil {
				columnbatch.PutBatch(b)
				t.Fatalf("PutColumnarBatch: %v", err)
			}
			columnbatch.PutBatch(b)
			for i := range n {
				id := start + i
				sum += int64((id % 1000) + 1)
			}
		}
		if err := col.Close(); err != nil {
			f.Close()
			t.Fatalf("Close: %v", err)
		}
		return f, sum
	}

	t.Run("CatalogLossExactRecovery", func(t *testing.T) {
		const totalRows = 4000
		src, wantSum := createSource(t, totalRows)
		defer src.Close()

		// Destroy all catalog and tablet-route pages.
		catalog := verifyScanFile(t, src, storeio.PagePrimaryCatalog)
		tablets := verifyScanFile(t, src, storeio.PageTabletRoute)
		if len(catalog) == 0 || len(tablets) == 0 {
			t.Fatalf("expected catalog & tablet pages, got %d / %d", len(catalog), len(tablets))
		}
		for _, ref := range catalog {
			verifyBreakChecksum(t, src, ref)
		}
		for _, ref := range tablets {
			verifyBreakChecksum(t, src, ref)
		}
		if col, err := Open(src, Options{}); err == nil {
			_ = col.Close()
			t.Fatal("Open accepted VCLF store with destroyed catalog")
		}

		outPath := filepath.Join(t.TempDir(), "salvaged.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(src, out, Options{})
		if err != nil {
			t.Fatalf("Salvage: %v", err)
		}
		if report.Documents != totalRows {
			t.Fatalf("Salvage recovered %d docs, want %d", report.Documents, totalRows)
		}
		if report.BucketsKept == 0 || report.OutputFileEnd == 0 {
			t.Fatalf("unexpected Salvage report: %+v", report)
		}

		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify salvaged VCLF store: err=%v findings=%+v", err, vReport.Findings)
		}

		col, err := Open(out, Options{})
		if err != nil {
			t.Fatalf("Open salvaged VCLF store: %v", err)
		}
		defer col.Close()
		if col.Len() != totalRows {
			t.Fatalf("salvaged Len()=%d want %d", col.Len(), totalRows)
		}
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		var gotRows int
		var gotSum int64
		if err := col.ScanColumnarInto([]int{1}, dst, func(b *columnbatch.Batch) error {
			s, _, _ := columnbatch.SumInt64(&b.Cols[0], nil)
			gotSum += s
			gotRows += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("salvaged ScanColumnarInto: %v", err)
		}
		if gotRows != totalRows || gotSum != wantSum {
			t.Fatalf("salvaged scan got rows=%d sum=%d, want %d / %d", gotRows, gotSum, totalRows, wantSum)
		}
	})

	t.Run("CorruptLeafFailClosed", func(t *testing.T) {
		const totalRows = 12000
		src, _ := createSource(t, totalRows)
		defer src.Close()

		// Find all live VCLF leaves on disk grouped by distinct LogicalID.
		leaves := verifyScanFile(t, src, storeio.PagePrimaryLeaf)
		byLogical := make(map[uint64][]storeio.PageRef)
		var logicalOrder []uint64
		for _, ref := range leaves {
			page := make([]byte, ref.Length)
			if _, err := src.ReadAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
			if storeio.PrimaryLeafClass(page) == storeio.CommonPrimaryLeafColumnar {
				if _, exists := byLogical[ref.LogicalID]; !exists {
					logicalOrder = append(logicalOrder, ref.LogicalID)
				}
				byLogical[ref.LogicalID] = append(byLogical[ref.LogicalID], ref)
			}
		}
		if len(logicalOrder) < 3 {
			t.Fatalf("expected >= 3 distinct VCLF leaf buckets, got %d", len(logicalOrder))
		}
		// Corrupt bucket 1 via checksum break (all generations of that bucket).
		victimChecksum := logicalOrder[1]
		for _, ref := range byLogical[victimChecksum] {
			verifyBreakChecksum(t, src, ref)
		}
		// Corrupt bucket 2 via payload bit-flip + page reseal (OpenPage succeeds,
		// OpenColumnarPrimaryLeaf must reject the damaged final column).
		victimPayload := logicalOrder[2]
		for _, ref := range byLogical[victimPayload] {
			page := make([]byte, ref.Length)
			if _, err := src.ReadAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
			payload := page[storeio.PageHeaderSize:]
			h, err := columnbatch.ParseLeafHeader(payload)
			if err != nil || h.Flags&^columnbatch.LeafFlagWideSkip != 0 || h.StripeSecLen == 0 {
				t.Fatalf("want inline stripe leaf, got %+v, %v", h, err)
			}
			end := columnbatch.LeafHeaderBytes + int(h.KeySecLen) + int(h.StripeSecLen)
			payload[end-1] ^= 0x80
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatalf("SealPage: %v", err)
			}
			if _, err := src.WriteAt(page, int64(ref.Offset)); err != nil {
				t.Fatal(err)
			}
		}
		// Destroy catalog as well to force pure leaf-scan salvage.
		for _, ref := range verifyScanFile(t, src, storeio.PagePrimaryCatalog) {
			verifyBreakChecksum(t, src, ref)
		}

		outPath := filepath.Join(t.TempDir(), "salvaged_partial.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(src, out, Options{})
		if err != nil {
			t.Fatalf("Salvage with corrupt leaves: %v", err)
		}
		if report.Documents <= 0 || report.Documents >= totalRows {
			t.Fatalf("expected partial salvage 0 < docs < %d, got %+v", totalRows, report)
		}
		if report.BucketsKept != len(logicalOrder)-2 {
			t.Fatalf("BucketsKept=%d want %d (2 corrupted buckets rejected)", report.BucketsKept, len(logicalOrder)-2)
		}

		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify partial salvaged store: err=%v findings=%+v", err, vReport.Findings)
		}

		col, err := Open(out, Options{})
		if err != nil {
			t.Fatalf("Open partial salvaged store: %v", err)
		}
		defer col.Close()
		if col.Len() != uint64(report.Documents) {
			t.Fatalf("salvaged Len()=%d want %d", col.Len(), report.Documents)
		}
		// Every surviving row must decode cleanly with exact expected column values.
		dst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(dst)
		var scanned int
		if err := col.ScanColumnarInto([]int{0, 1, 4}, dst, func(b *columnbatch.Batch) error {
			for r := range b.Rows {
				id := b.Cols[0].Int64(r)
				if b.Cols[1].Int64(r) != (id%1000)+1 {
					return fmt.Errorf("corrupt amount for id=%d: got %d", id, b.Cols[1].Int64(r))
				}
				wantRegion := fmt.Sprintf("us-east-%d", id%8)
				if string(b.Cols[2].Bytes(r)) != wantRegion {
					return fmt.Errorf("corrupt region for id=%d: got %q want %q", id, b.Cols[2].Bytes(r), wantRegion)
				}
			}
			scanned += b.Rows
			return nil
		}); err != nil {
			t.Fatalf("salvaged ScanColumnarInto: %v", err)
		}
		if scanned != report.Documents {
			t.Fatalf("scanned=%d want %d", scanned, report.Documents)
		}
	})

	t.Run("MultiTabletOverlappingGenerationsNewerWins", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "src_macro_salvage.vdb")
		f := openTestColumnarFile(t, path)
		opts := Options{
			Durability:    DurabilityAsyncVisible,
			ResidentBytes: 64 << 20,
			MaxKeyBytes:   256,
		}
		col, err := Create(f, opts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		const (
			totalGroups  = 160
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
		)
		// Seed initial rows, then pin a snapshot so pre-split tablet-0 leaves
		// are retained on disk (not overwritten by reuse) across the macro-split
		// and subsequent update.
		seedKeys, seedB := buildMacroColumnarBatch(0, 80, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(seedKeys, seedB)
		columnbatch.PutBatch(seedB)
		if err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch seed: %v", err)
		}
		pinSnap, err := col.Snapshot()
		if err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("Snapshot: %v", err)
		}
		restKeys, restB := buildMacroColumnarBatch(80, totalGroups-80, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(restKeys, restB)
		columnbatch.PutBatch(restB)
		if err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch rest: %v", err)
		}
		allKeys := append(seedKeys, restKeys...)
		if col.Stats().PrimaryMacroSplits == 0 {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("expected macro-split before salvage")
		}
		// Update a key that was in the pre-split seed and relocated into tablet 1
		// (or updated in place) with a distinct sentinel amount so Salvage sees
		// both the older generation and the newer generation on disk.
		updatedIdx := 79*rowsPerGroup + 2
		updBatch := columnbatch.GetBatch()
		updBatch.ResetSchema(
			columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "amount", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "payload", Type: columnbatch.TypeBytes},
		)
		updBatch.Cols[0].AppendInt64(int64(updatedIdx))
		updBatch.Cols[1].AppendInt64(999_999)
		updBatch.Cols[2].AppendBytes([]byte("updated-in-new-tablet"))
		updBatch.Rows = 1
		err = col.PutColumnarBatch([][]byte{allKeys[updatedIdx]}, updBatch)
		columnbatch.PutBatch(updBatch)
		if err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("PutColumnarBatch update: %v", err)
		}
		if err := col.Flush(); err != nil {
			_ = pinSnap.Close()
			_ = col.Close()
			f.Close()
			t.Fatalf("Flush: %v", err)
		}
		if err := pinSnap.Close(); err != nil {
			_ = col.Close()
			f.Close()
			t.Fatalf("pinSnap.Close: %v", err)
		}
		if err := col.Close(); err != nil {
			f.Close()
			t.Fatalf("Close: %v", err)
		}
		defer f.Close()

		// Destroy catalog and tablet roots to force pure leaf-scan salvage.
		for _, ref := range verifyScanFile(t, f, storeio.PagePrimaryCatalog) {
			verifyBreakChecksum(t, f, ref)
		}
		for _, ref := range verifyScanFile(t, f, storeio.PageTabletRoute) {
			verifyBreakChecksum(t, f, ref)
		}

		outPath := filepath.Join(t.TempDir(), "salvaged_macro.vdb")
		out, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()

		report, err := Salvage(f, out, opts)
		if err != nil {
			t.Fatalf("Salvage multi-tablet: %v", err)
		}
		if report.Documents != totalRows {
			t.Fatalf("Salvage Documents=%d want %d", report.Documents, totalRows)
		}
		if report.DuplicateSkipped == 0 {
			t.Fatalf("expected DuplicateSkipped > 0 across retired+relocated split leaves, got 0")
		}
		vReport, err := Verify(out)
		if err != nil || !vReport.OK() {
			t.Fatalf("Verify salvaged multi-tablet store: err=%v findings=%+v", err, vReport.Findings)
		}
		salvaged, err := Open(out, opts)
		if err != nil {
			t.Fatalf("Open salvaged multi-tablet store: %v", err)
		}
		defer salvaged.Close()
		rowDst := columnbatch.GetBatch()
		defer columnbatch.PutBatch(rowDst)
		found, err := salvaged.GetColumnarInto(allKeys[updatedIdx], []int{0, 1}, rowDst)
		if err != nil || !found {
			t.Fatalf("GetColumnarInto updated key: found=%v err=%v", found, err)
		}
		if rowDst.Cols[1].Int64(0) != 999_999 {
			t.Fatalf("Salvage did not preserve newer generation value: got %d want 999999", rowDst.Cols[1].Int64(0))
		}
	})
}

func TestColumnarMacroSplitBoundedTransactionAndSingleMassiveBatch(t *testing.T) {
	tightOpts := Options{
		Durability:        DurabilityAsyncVisible,
		ResidentBytes:     16 << 20,
		MaxDocumentBytes:  16 << 10,
		MaxBatchDocuments: 8,
		BufferCount:       256,
		MaxKeyBytes:       256,
	}

	t.Run("MacroSplitWithTightTransactionBudget", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "macro_tight_tx.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, tightOpts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()
		t.Logf("maxTransactionPages=%d MaxRetiredExtents=%d", col.options.maxTransactionPages, col.options.MaxRetiredExtents)

		const (
			totalGroups  = 180
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
			batchGroups  = 20
		)
		for startGroup := 0; startGroup < totalGroups; startGroup += batchGroups {
			count := min(batchGroups, totalGroups-startGroup)
			keys, b := buildMacroColumnarBatch(startGroup, count, rowsPerGroup, payloadBytes)
			err := col.PutColumnarBatch(keys, b)
			columnbatch.PutBatch(b)
			if err != nil {
				t.Fatalf("PutColumnarBatch groups [%d,%d): %v", startGroup, startGroup+count, err)
			}
		}
		if col.Len() != totalRows {
			t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
		}
		if col.Stats().PrimaryMacroSplits == 0 {
			t.Fatalf("expected PrimaryMacroSplits > 0")
		}
	})

	t.Run("SingleMassiveBatchExceedingOneTabletAndTxLimit", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "single_massive_batch.vdb")
		f := openTestColumnarFile(t, path)
		col, err := Create(f, tightOpts)
		if err != nil {
			f.Close()
			t.Fatalf("Create: %v", err)
		}
		defer func() {
			_ = col.Close()
			_ = f.Close()
		}()

		const (
			totalGroups  = 180
			rowsPerGroup = 3
			totalRows    = totalGroups * rowsPerGroup
			payloadBytes = 36 << 10
		)
		keys, b := buildMacroColumnarBatch(0, totalGroups, rowsPerGroup, payloadBytes)
		err = col.PutColumnarBatch(keys, b)
		columnbatch.PutBatch(b)
		if err != nil {
			t.Fatalf("single massive PutColumnarBatch (%d rows): %v", totalRows, err)
		}
		if col.Len() != totalRows {
			t.Fatalf("Len()=%d want %d", col.Len(), totalRows)
		}
		if col.Stats().PrimaryMacroSplits == 0 {
			t.Fatalf("expected PrimaryMacroSplits > 0")
		}
	})
}

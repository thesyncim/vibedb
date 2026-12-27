package durable

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// SalvageReport summarises one catalog-loss recovery. It is the salvage
// counterpart of VerifyReport: every counter is populated so a recovery can be
// audited even when it completed without error.
type SalvageReport struct {
	LeavesScanned    int
	BucketsKept      int
	Documents        int
	OverflowSkipped  int
	DuplicateSkipped int
	OutputFileEnd    int64
}

// salvageSelectingGeneration caps the leaf selecting-generation used while
// scanning by identity alone. It is the largest legal page generation, so every
// structurally valid leaf of any real generation opens against it.
const salvageSelectingGeneration = uint64(1)<<48 - 1

type salvageLeafHit struct {
	logicalID  uint64
	generation uint64
	offset     uint64
	length     uint64
	class      storeio.CommonPrimaryLeafClass
}

// Salvage realises the catalog-loss recovery property: it finds every valid
// PagePrimaryLeaf extent by checksum and self-describing identity alone —
// ignoring the routing graph entirely — extracts every live inline (key, value)
// across those leaves in lexical order, and writes a fresh valid store through
// the ordinary bulk primary path (CreateFromPrimary) to out. Because leaves are
// self-describing (BucketID plus complete keys), a store whose catalog and
// tablet roots are destroyed is fully recoverable from its surviving leaves.
//
// src is read-only. out must be an empty file. When several generations of one
// leaf bucket survive, the highest generation wins, which is the live version in
// a store without in-flight splits. Overflow (non-inline) values are counted and
// skipped: CreateFromPrimary is inline-only, so a salvage of an inline store is
// exact and a salvage of an overflow-bearing store is reported as partial.
func Salvage(src, out *os.File, options Options) (SalvageReport, error) {
	var report SalvageReport
	if src == nil || out == nil {
		return report, fmt.Errorf(
			"vibedb: salvage requires non-nil source and output files",
		)
	}
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(src)
	if err != nil {
		return report, fmt.Errorf("vibedb: salvage cannot read geometry: %w", err)
	}
	pageSize := bootstrap.PageSize
	info, err := src.Stat()
	if err != nil {
		return report, err
	}
	if info.Size() < 0 {
		return report, fmt.Errorf("vibedb: salvage source has no content")
	}
	fileSize := uint64(info.Size())
	// Bounds are physical: floor the file to the page quantum so a torn tail
	// cannot make an otherwise valid leaf appear to run past the end.
	fileEnd := fileSize - fileSize%uint64(pageSize)
	layout, err := storeio.MutableStoreLayout(pageSize)
	if err != nil {
		return report, err
	}

	// The overflow-reference bound needs a NextLogicalID ceiling. Leaf identities
	// live below PrimaryFirstDynamicLogicalID, so that floor is always sufficient;
	// a recoverable root only widens it.
	nextLogical := storeio.PrimaryFirstDynamicLogicalID
	scratch := make([]byte, bootstrap.MaxPageSize)
	if _, rootRec, _, _, rerr := storeio.RecoverInlineStateRootWithFallback(
		src, pageSize, scratch,
	); rerr == nil && rootRec.NextLogicalID > nextLogical {
		nextLogical = rootRec.NextLogicalID
	}
	leafBounds := storeio.CommonPrimaryLeafBounds{
		FileEnd:           fileEnd,
		NextLogicalID:     nextLogical,
		AllocationQuantum: pageSize,
	}

	best := map[uint64]salvageLeafHit{}
	scanBatch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanBatch)
	var (
		scanKeys     [][]byte
		scanKeyArena []byte
	)
	scanBuf := make([]byte, bootstrap.MaxPageSize)
	for offset := layout.DataStart; offset+uint64(pageSize) <= fileEnd; {
		readLen := uint64(bootstrap.MaxPageSize)
		if remaining := fileEnd - offset; remaining < readLen {
			readLen = remaining
		}
		buf := scanBuf[:readLen]
		n, rerr := src.ReadAt(buf, int64(offset))
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return report, rerr
		}
		header, _, err := storeio.OpenPage(buf[:n])
		if err != nil {
			// No valid page begins here; step one quantum and keep scanning.
			offset += uint64(pageSize)
			continue
		}
		extent := uint64(header.PageSize)
		if header.Kind != storeio.PagePrimaryLeaf ||
			header.LogicalID < storeio.PrimaryLeafLogicalIDBase ||
			header.LogicalID >= storeio.PrimaryLeafLogicalIDLimit {
			offset += extent
			continue
		}
		bucket := storeio.BucketID(header.LogicalID - storeio.PrimaryLeafLogicalIDBase)
		expected := storeio.PageRef{
			Offset: offset, LogicalID: header.LogicalID,
			Generation: header.Generation, Length: header.PageSize,
			Kind: storeio.PagePrimaryLeaf,
		}
		cls := storeio.PrimaryLeafClass(buf[:extent])
		leafValid := false
		switch cls {
		case storeio.CommonPrimaryLeafCompact:
			_, leafErr := storeio.OpenCompactPrimaryStripe(
				buf[:extent], bootstrap.StoreID, bucket, expected,
				salvageSelectingGeneration, leafBounds,
			)
			leafValid = leafErr == nil
		case storeio.CommonPrimaryLeafColumnar:
			view, leafErr := storeio.OpenColumnarPrimaryLeaf(
				buf[:extent], bootstrap.StoreID, bucket, expected,
				salvageSelectingGeneration, leafBounds,
			)
			if leafErr == nil && view.Len() > 0 {
				var kOK bool
				scanKeys, scanKeyArena, kOK = view.DecodeKeysInto(scanKeys[:0], scanKeyArena[:0])
				if !kOK {
					leafErr = storeio.ErrCommonPrimaryLeafCorrupt
				} else if err := view.DecodeInto(scanBatch); err != nil {
					leafErr = err
				}
			}
			leafValid = leafErr == nil
		}
		if !leafValid {
			// Checksum-valid page in the leaf identity band but not a valid leaf.
			offset += extent
			continue
		}
		report.LeavesScanned++
		prev, seen := best[header.LogicalID]
		if !seen || header.Generation > prev.generation ||
			(header.Generation == prev.generation && offset > prev.offset) {
			best[header.LogicalID] = salvageLeafHit{
				logicalID:  header.LogicalID,
				generation: header.Generation,
				offset:     offset,
				length:     extent,
				class:      cls,
			}
		}
		offset += extent
	}

	var compactHits []salvageLeafHit
	var columnarHits []salvageLeafHit
	for _, hit := range best {
		switch hit.class {
		case storeio.CommonPrimaryLeafCompact:
			compactHits = append(compactHits, hit)
		case storeio.CommonPrimaryLeafColumnar:
			columnarHits = append(columnarHits, hit)
		}
	}
	if len(columnarHits) > 0 {
		return salvageColumnarLeaves(
			src, out, options, bootstrap.StoreID, leafBounds,
			compactHits, columnarHits, report,
		)
	}

	type salvagedRecord struct{ key, value []byte }
	var records []salvagedRecord
	for _, hit := range compactHits {
		var stripe storeio.CompactPrimaryStripeView
		var err error
		stripe, scanBuf, err = salvageOpenCompactLeaf(
			src, scanBuf, bootstrap.StoreID, leafBounds, hit,
		)
		if err != nil {
			return report, err
		}
		report.BucketsKept++
		var keyScratch [storeio.CommonPrimaryLeafMaxKeyBytes]byte
		for rank := 0; rank < stripe.Len(); rank++ {
			key, keyOK := stripe.AppendKey(keyScratch[:0], rank)
			if _, overflow := stripe.OverflowRef(rank); overflow {
				if !keyOK {
					return report, fmt.Errorf(
						"vibedb: salvage compact overflow row %d", rank,
					)
				}
				report.OverflowSkipped++
				continue
			}
			value, valueOK := stripe.AppendValue(nil, rank)
			if !keyOK || !valueOK {
				return report, fmt.Errorf(
					"vibedb: salvage compact row %d", rank,
				)
			}
			records = append(records, salvagedRecord{
				key: append([]byte(nil), key...), value: value,
			})
		}
	}
	slices.SortFunc(records, func(a, b salvagedRecord) int {
		return bytes.Compare(a.key, b.key)
	})

	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		return report, err
	}
	for _, r := range records {
		if err := builder.Append(string(r.key), r.value); err != nil {
			if errors.Is(err, store.ErrDuplicateKey) {
				report.DuplicateSkipped++
				continue
			}
			return report, err
		}
		report.Documents++
	}
	built, err := builder.Build()
	if err != nil {
		return report, err
	}
	fileEndOut, err := CreateFromPrimary(built, out, options)
	if err != nil {
		return report, err
	}
	report.OutputFileEnd = fileEndOut
	return report, nil
}

func salvageReadLeaf(
	src *os.File, buf []byte, hit salvageLeafHit,
) ([]byte, storeio.BucketID, storeio.PageRef, error) {
	if uint64(cap(buf)) < hit.length {
		buf = make([]byte, hit.length)
	} else {
		buf = buf[:hit.length]
	}
	if _, err := src.ReadAt(buf, int64(hit.offset)); err != nil {
		return buf, 0, storeio.PageRef{}, err
	}
	bucket := storeio.BucketID(hit.logicalID - storeio.PrimaryLeafLogicalIDBase)
	expected := storeio.PageRef{
		Offset: hit.offset, LogicalID: hit.logicalID,
		Generation: hit.generation, Length: uint32(hit.length),
		Kind: storeio.PagePrimaryLeaf,
	}
	return buf, bucket, expected, nil
}

func salvageOpenCompactLeaf(
	src *os.File, buf []byte, storeID [16]byte,
	leafBounds storeio.CommonPrimaryLeafBounds, hit salvageLeafHit,
) (storeio.CompactPrimaryStripeView, []byte, error) {
	buf, bucket, expected, err := salvageReadLeaf(src, buf, hit)
	if err != nil {
		return storeio.CompactPrimaryStripeView{}, buf, err
	}
	stripe, err := storeio.OpenCompactPrimaryStripe(
		buf, storeID, bucket, expected, salvageSelectingGeneration, leafBounds,
	)
	if err != nil {
		return storeio.CompactPrimaryStripeView{}, buf, fmt.Errorf(
			"vibedb: salvage re-open compact leaf: %w", err,
		)
	}
	return stripe, buf, nil
}

// salvageColumnarLeaves rebuilds a clean "VCSB" columnar store from surviving
// validated columnar leaves in ascending (generation, offset) order so newer
// generations supersede older duplicates across overlapping split history.
func salvageColumnarLeaves(
	src, out *os.File,
	options Options,
	storeID [16]byte,
	leafBounds storeio.CommonPrimaryLeafBounds,
	compactHits []salvageLeafHit,
	columnarHits []salvageLeafHit,
	report SalvageReport,
) (SalvageReport, error) {
	var buf []byte
	// Reject mixed stores containing non-empty compact ("VCS1") leaves alongside
	// columnar ("VCSB") leaves; empty compact leaves from initial Create are ignored.
	for _, hit := range compactHits {
		var stripe storeio.CompactPrimaryStripeView
		var err error
		stripe, buf, err = salvageOpenCompactLeaf(src, buf, storeID, leafBounds, hit)
		if err != nil {
			return report, err
		}
		if stripe.Len() != 0 {
			return report, ErrColumnarLeafMismatch
		}
	}

	// Apply surviving columnar leaves in ascending (generation, offset) order so
	// last-write-wins overwrites older generations on duplicate keys.
	slices.SortFunc(columnarHits, func(a, b salvageLeafHit) int {
		return cmp.Or(cmp.Compare(a.generation, b.generation), cmp.Compare(a.offset, b.offset))
	})

	salvageOpts := options
	salvageOpts.Durability = DurabilityAsyncVisible
	col, err := Create(out, salvageOpts)
	if err != nil {
		return report, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = col.Close()
		}
	}()

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var (
		keys     [][]byte
		keyArena []byte
	)
	for _, hit := range columnarHits {
		var bucket storeio.BucketID
		var expected storeio.PageRef
		buf, bucket, expected, err = salvageReadLeaf(src, buf, hit)
		if err != nil {
			return report, err
		}
		view, err := storeio.OpenColumnarPrimaryLeaf(
			buf, storeID, bucket, expected,
			salvageSelectingGeneration, leafBounds,
		)
		if err != nil {
			return report, fmt.Errorf("vibedb: salvage re-open columnar leaf: %w", err)
		}
		report.BucketsKept++
		if view.Len() == 0 {
			continue
		}
		var ok bool
		keys, keyArena, ok = view.DecodeKeysInto(keys[:0], keyArena[:0])
		if !ok {
			return report, fmt.Errorf("vibedb: salvage columnar keys")
		}
		if err := view.DecodeInto(batch); err != nil {
			return report, fmt.Errorf("vibedb: salvage columnar batch: %w", err)
		}
		before := col.Len()
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			return report, fmt.Errorf("vibedb: salvage put columnar batch: %w", err)
		}
		inserted := int(col.Len() - before)
		if inserted < len(keys) {
			report.DuplicateSkipped += len(keys) - inserted
		}
	}

	report.Documents = int(col.Len())
	if err := col.Flush(); err != nil {
		return report, err
	}
	closed = true
	if err := col.Close(); err != nil {
		return report, err
	}
	outInfo, err := out.Stat()
	if err != nil {
		return report, err
	}
	report.OutputFileEnd = outInfo.Size()
	return report, nil
}

package sparsevec

import (
	"fmt"
	"math"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/idxutil/sealed"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openConfig(opts []OpenV2Option) openV2Config {
	var oc openV2Config
	for _, opt := range opts {
		if opt != nil {
			opt(&oc)
		}
	}
	return oc
}

// OpenSealedV2 opens, memory-maps, and strictly validates a VSPV002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2(path, VSPV002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}

func openSealedV2Container(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	var out *SealedIndexV2
	err := storeio.WithPanicOnFaultRegion(container.Region(), func() error {
		parsed, parseErr := parseSealedSparseContainer(container, oc)
		if parseErr != nil {
			return parseErr
		}
		out = parsed
		return nil
	})
	if err != nil {
		_ = container.Close()
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	if size := container.Region().Size(); size > 0 {
		out.trackedBytes = uint64(size)
		out.trackID = memlife.RecordAlloc(memlife.TagVGraph, out.trackedBytes)
	}
	return out, nil
}

func parseSealedSparseContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vspvV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVSPVMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved0 != 0 || meta.Reserved1 != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.HasNegative > 1 {
		return nil, fmt.Errorf("%w: invalid HasNegative %d", ErrCorruptFile, meta.HasNegative)
	}
	if meta.Dim == 0 || meta.Dim > MaxDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	if int(meta.BlockSize) != BlockSize {
		return nil, fmt.Errorf("%w: blockSize %d != %d", ErrCorruptFile, meta.BlockSize, BlockSize)
	}
	if meta.NumDocs != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: numDocs %d != ordinalCount %d", ErrCorruptFile, meta.NumDocs, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NumDocs || meta.NumTerms > meta.Dim {
		return nil, fmt.Errorf("%w: inconsistent counts in metadata", ErrCorruptFile)
	}
	sumPostings, ok := storeio.CheckedAddUint64(meta.QuantPostings, meta.SignedPostings, ^uint64(0))
	if !ok || sumPostings != meta.TotalPostings {
		return nil, fmt.Errorf("%w: quantPostings + signedPostings != totalPostings", ErrCorruptFile)
	}
	if meta.SignedPostings > 0 && meta.HasNegative == 0 {
		return nil, fmt.Errorf("%w: signed postings present without HasNegative flag", ErrCorruptFile)
	}
	// Physical file-size and structural upper bounds (prevents 64-bit wraparound
	// on forged headers before any section lookup or term loop).
	if meta.TotalPostings > hdr.FileSize/4 {
		return nil, fmt.Errorf("%w: totalPostings %d exceeds physical file capacity", ErrCorruptFile, meta.TotalPostings)
	}
	if meta.TotalBlocks > meta.TotalPostings {
		return nil, fmt.Errorf("%w: totalBlocks %d > totalPostings %d", ErrCorruptFile, meta.TotalBlocks, meta.TotalPostings)
	}
	if uint64(meta.NumTerms) > meta.TotalPostings || uint64(meta.NumTerms) > hdr.FileSize/vspvTermEntrySize {
		return nil, fmt.Errorf("%w: numTerms %d exceeds postings/file capacity", ErrCorruptFile, meta.NumTerms)
	}
	if meta.NumTerms == 0 && (meta.TotalPostings != 0 || meta.TotalBlocks != 0) {
		return nil, fmt.Errorf("%w: non-zero postings/blocks with zero terms", ErrCorruptFile)
	}
	if meta.NumTerms > 0 && (meta.TotalPostings == 0 || meta.TotalBlocks == 0) {
		return nil, fmt.Errorf("%w: zero postings/blocks with %d active terms", ErrCorruptFile, meta.NumTerms)
	}

	// Bounds checks against platform int address space.
	if _, err := storeio.CheckMmapSize(uint64(meta.NumDocs)); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(uint64(meta.NumTerms)); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(meta.TotalPostings); err != nil {
		return nil, err
	}
	if _, err := storeio.CheckMmapSize(meta.TotalBlocks); err != nil {
		return nil, err
	}

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vspvSecExtIDs || d.ID > vspvSecPostWF32 {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	numDocs := int(meta.NumDocs)

	// 1. Dense Ordinal External IDs.
	var extRaw []byte
	extDesc, rawExt, hasExt := container.Section(vspvSecExtIDs)
	if numDocs == 0 {
		if hasExt {
			return nil, fmt.Errorf("%w: unexpected external IDs section when numDocs=0", ErrCorruptFile)
		}
	} else {
		if !hasExt || extDesc.ElemSize != 8 || !storeio.SectionLenMatches(rawExt, uint64(numDocs), 8) {
			return nil, fmt.Errorf("%w: invalid external IDs section", ErrCorruptFile)
		}
		extRaw = rawExt
	}
	ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), extRaw)
	if err != nil {
		return nil, err
	}
	ordinalFP := ordinals.Fingerprint()
	if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
		return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
	}

	// 2. Tombstones.
	var deleted []uint64
	delDesc, delRaw, hasDel := container.Section(vspvSecDeleted)
	if meta.DeletedCount == 0 {
		if hasDel {
			return nil, fmt.Errorf("%w: unexpected tombstone section when deletedCount=0", ErrCorruptFile)
		}
	} else {
		words := (uint64(numDocs) + 63) / 64
		if !hasDel || delDesc.ElemSize != 8 || !storeio.SectionLenMatches(delRaw, words, 8) {
			return nil, fmt.Errorf("%w: invalid tombstone section", ErrCorruptFile)
		}
		deleted, err = storeio.ViewUint64(delRaw)
		if err != nil {
			return nil, err
		}
		var actualDeleted uint64
		for i, w := range deleted {
			if uint64(i) == words-1 && numDocs%64 != 0 {
				validMask := (uint64(1) << uint(numDocs%64)) - 1
				if w&^validMask != 0 {
					return nil, fmt.Errorf("%w: out-of-range tombstone bits set", ErrCorruptFile)
				}
			}
			actualDeleted += uint64(bits.OnesCount64(w))
		}
		if actualDeleted != uint64(meta.DeletedCount) {
			return nil, fmt.Errorf("%w: tombstone count %d != header %d", ErrCorruptFile, actualDeleted, meta.DeletedCount)
		}
	}

	// 3-7. Term dictionary, block-max slabs, and postings docIDs.
	var (
		terms        []vspvTermEntry
		blkMaxDoc    []uint32
		blkMaxW      []float32
		blkScale     []float32
		postDocIDs   []uint32
		blkDocDesc   storeio.SealedSectionDesc
		blkWDesc     storeio.SealedSectionDesc
		blkScaleDesc storeio.SealedSectionDesc
		postDocsDesc storeio.SealedSectionDesc
	)
	if meta.NumTerms == 0 {
		for _, id := range []uint32{vspvSecTermDict, vspvSecBlkMaxDoc, vspvSecBlkMaxW, vspvSecBlkScale, vspvSecPostDocs} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected section %d when numTerms=0", ErrCorruptFile, id)
			}
		}
	} else {
		termDesc, termRaw, ok := container.Section(vspvSecTermDict)
		if !ok || termDesc.ElemSize != vspvTermEntrySize || !storeio.SectionLenMatches(termRaw, uint64(meta.NumTerms), vspvTermEntrySize) {
			return nil, fmt.Errorf("%w: invalid term dictionary section", ErrCorruptFile)
		}
		terms, err = storeio.ViewRecords[vspvTermEntry](termRaw)
		if err != nil {
			return nil, err
		}

		var blkDocRaw, blkWRaw, blkScaleRaw, postDocsRaw []byte
		blkDocDesc, blkDocRaw, ok = container.Section(vspvSecBlkMaxDoc)
		if !ok || blkDocDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkDocRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockMaxDoc section", ErrCorruptFile)
		}
		blkMaxDoc, err = storeio.ViewUint32(blkDocRaw)
		if err != nil {
			return nil, err
		}

		blkWDesc, blkWRaw, ok = container.Section(vspvSecBlkMaxW)
		if !ok || blkWDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkWRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockMaxW section", ErrCorruptFile)
		}
		blkMaxW, err = storeio.ViewFloat32(blkWRaw)
		if err != nil {
			return nil, err
		}

		blkScaleDesc, blkScaleRaw, ok = container.Section(vspvSecBlkScale)
		if !ok || blkScaleDesc.ElemSize != 4 || !storeio.SectionLenMatches(blkScaleRaw, meta.TotalBlocks, 4) {
			return nil, fmt.Errorf("%w: invalid blockScale section", ErrCorruptFile)
		}
		blkScale, err = storeio.ViewFloat32(blkScaleRaw)
		if err != nil {
			return nil, err
		}

		postDocsDesc, postDocsRaw, ok = container.Section(vspvSecPostDocs)
		if !ok || postDocsDesc.ElemSize != 4 || !storeio.SectionLenMatches(postDocsRaw, meta.TotalPostings, 4) {
			return nil, fmt.Errorf("%w: invalid postings docIDs section", ErrCorruptFile)
		}
		postDocIDs, err = storeio.ViewUint32(postDocsRaw)
		if err != nil {
			return nil, err
		}
	}

	// 8-10. Weight slabs.
	var (
		postW16  []uint16
		postW8   []uint8
		postWF32 []float32
		w16Desc  storeio.SealedSectionDesc
		w8Desc   storeio.SealedSectionDesc
		wf32Desc storeio.SealedSectionDesc
	)
	if meta.QuantPostings > 0 {
		if quant == QuantU8 {
			var raw []byte
			w8Desc, raw, ok = container.Section(vspvSecPostW8)
			if !ok || w8Desc.ElemSize != 1 || !storeio.SectionLenMatches(raw, meta.QuantPostings, 1) {
				return nil, fmt.Errorf("%w: invalid u8 postings weight section", ErrCorruptFile)
			}
			postW8 = storeio.SliceBytes3(raw)
			if _, _, present := container.Section(vspvSecPostW16); present {
				return nil, fmt.Errorf("%w: unexpected u16 weight section for QuantU8", ErrCorruptFile)
			}
		} else {
			var raw []byte
			w16Desc, raw, ok = container.Section(vspvSecPostW16)
			if !ok || w16Desc.ElemSize != 2 || !storeio.SectionLenMatches(raw, meta.QuantPostings, 2) {
				return nil, fmt.Errorf("%w: invalid u16 postings weight section", ErrCorruptFile)
			}
			postW16, err = storeio.ViewUint16(raw)
			if err != nil {
				return nil, err
			}
			if _, _, present := container.Section(vspvSecPostW8); present {
				return nil, fmt.Errorf("%w: unexpected u8 weight section for QuantU16", ErrCorruptFile)
			}
		}
	} else {
		for _, id := range []uint32{vspvSecPostW16, vspvSecPostW8} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected quantized weight section %d", ErrCorruptFile, id)
			}
		}
	}

	if meta.SignedPostings > 0 {
		var raw []byte
		wf32Desc, raw, ok = container.Section(vspvSecPostWF32)
		if !ok || wf32Desc.ElemSize != 4 || !storeio.SectionLenMatches(raw, meta.SignedPostings, 4) {
			return nil, fmt.Errorf("%w: invalid f32 postings weight section", ErrCorruptFile)
		}
		postWF32, err = storeio.ViewFloat32(raw)
		if err != nil {
			return nil, err
		}
		for i, v := range postWF32 {
			if !isFiniteF32(v) {
				return nil, fmt.Errorf("%w: non-finite signed weight at index %d", ErrCorruptFile, i)
			}
		}
	} else {
		if _, _, present := container.Section(vspvSecPostWF32); present {
			return nil, fmt.Errorf("%w: unexpected f32 weight section", ErrCorruptFile)
		}
	}

	// Strictly validate sorted term dictionary, exact offset packing, block-max
	// invariants, and strictly ascending posting docIDs < NumDocs.
	var expPostOff, expQuantOff, expSignedOff, expBlkOff uint64
	for i, te := range terms {
		if te.Pad0 != 0 || te.Flags&^vspvTermFlagSigned != 0 {
			return nil, fmt.Errorf("%w: invalid term entry flags/pad at %d", ErrCorruptFile, i)
		}
		if te.TermID >= meta.Dim {
			return nil, fmt.Errorf("%w: termID %d >= dim %d", ErrCorruptFile, te.TermID, meta.Dim)
		}
		if i > 0 && te.TermID <= terms[i-1].TermID {
			return nil, fmt.Errorf("%w: term dictionary not strictly sorted at %d", ErrCorruptFile, i)
		}
		if te.PostingCount == 0 || te.PostingCount > meta.NumDocs {
			return nil, fmt.Errorf("%w: invalid postingCount %d for term %d", ErrCorruptFile, te.PostingCount, te.TermID)
		}
		wantBlocks := (uint64(te.PostingCount) + BlockSize - 1) / BlockSize
		if uint64(te.BlockCount) != wantBlocks {
			return nil, fmt.Errorf("%w: term %d blockCount %d != expected %d", ErrCorruptFile, te.TermID, te.BlockCount, wantBlocks)
		}
		if !isFiniteF32(te.MaxWeight) || te.MaxWeight < 0 {
			return nil, fmt.Errorf("%w: invalid maxWeight for term %d", ErrCorruptFile, te.TermID)
		}
		if te.PostingOffset != expPostOff || te.BlockOffset != expBlkOff {
			return nil, fmt.Errorf("%w: non-contiguous posting/block offset for term %d", ErrCorruptFile, te.TermID)
		}
		isSigned := (te.Flags & vspvTermFlagSigned) != 0
		if isSigned {
			if meta.HasNegative == 0 {
				return nil, fmt.Errorf("%w: signed term without HasNegative", ErrCorruptFile)
			}
			if te.WeightOffset != expSignedOff {
				return nil, fmt.Errorf("%w: non-contiguous signed weight offset for term %d", ErrCorruptFile, te.TermID)
			}
			expSignedOff += uint64(te.PostingCount)
		} else {
			if te.WeightOffset != expQuantOff {
				return nil, fmt.Errorf("%w: non-contiguous quant weight offset for term %d", ErrCorruptFile, te.TermID)
			}
			expQuantOff += uint64(te.PostingCount)
		}
		expPostOff += uint64(te.PostingCount)
		expBlkOff += uint64(te.BlockCount)
		if expPostOff > meta.TotalPostings || expBlkOff > meta.TotalBlocks || expQuantOff > meta.QuantPostings || expSignedOff > meta.SignedPostings {
			return nil, fmt.Errorf("%w: term %d ranges exceed totals", ErrCorruptFile, te.TermID)
		}

		pStart := int(te.PostingOffset)
		pEnd := pStart + int(te.PostingCount)
		listDocs := postDocIDs[pStart:pEnd]
		var prevDoc uint32
		for p, d := range listDocs {
			if d >= meta.NumDocs {
				return nil, fmt.Errorf("%w: posting docID %d >= numDocs %d", ErrCorruptFile, d, meta.NumDocs)
			}
			if p > 0 && d <= prevDoc {
				return nil, fmt.Errorf("%w: non-monotonic posting docID for term %d", ErrCorruptFile, te.TermID)
			}
			prevDoc = d
		}

		bStart := int(te.BlockOffset)
		wStart := int(te.WeightOffset)
		for b := 0; b < int(te.BlockCount); b++ {
			blkStart := b * BlockSize
			blkEnd := blkStart + BlockSize
			if blkEnd > len(listDocs) {
				blkEnd = len(listDocs)
			}
			if blkMaxDoc[bStart+b] != listDocs[blkEnd-1] {
				return nil, fmt.Errorf("%w: blockMaxDoc mismatch for term %d block %d", ErrCorruptFile, te.TermID, b)
			}
			mw := blkMaxW[bStart+b]
			sc := blkScale[bStart+b]
			if !isFiniteF32(mw) || mw < 0 || mw > te.MaxWeight || !isFiniteF32(sc) || sc < 0 {
				return nil, fmt.Errorf("%w: invalid block-max metadata for term %d block %d", ErrCorruptFile, te.TermID, b)
			}
			if isSigned {
				if sc != 1 {
					return nil, fmt.Errorf("%w: signed term %d block %d scale %v != 1", ErrCorruptFile, te.TermID, b, sc)
				}
				for p := blkStart; p < blkEnd; p++ {
					if absW := float32(math.Abs(float64(postWF32[wStart+p]))); absW > mw {
						return nil, fmt.Errorf("%w: signed weight |%v| exceeds blockMaxW %v for term %d block %d", ErrCorruptFile, postWF32[wStart+p], mw, te.TermID, b)
					}
				}
			}
		}
	}
	if expPostOff != meta.TotalPostings || expBlkOff != meta.TotalBlocks || expQuantOff != meta.QuantPostings || expSignedOff != meta.SignedPostings {
		return nil, fmt.Errorf("%w: term dictionary totals do not match metadata", ErrCorruptFile)
	}

	// Issue MADV_SEQUENTIAL hints on block-max and postings slabs.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{blkDocDesc, blkWDesc, blkScaleDesc, postDocsDesc, w16Desc, w8Desc, wf32Desc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseSequentialRange(off, al)
		}
	}

	return &SealedIndexV2{
		container:    container,
		cfg:          Config{Dim: meta.Dim, Quantization: quant},
		quant:        quant,
		hasNegative:  meta.HasNegative == 1,
		ordinals:     ordinals,
		ordinalFP:    ordinalFP,
		deleted:      deleted,
		deletedCount: int(meta.DeletedCount),
		terms:        terms,
		blkMaxDoc:    blkMaxDoc,
		blkMaxW:      blkMaxW,
		blkScale:     blkScale,
		postDocIDs:   postDocIDs,
		postW16:      postW16,
		postW8:       postW8,
		postWF32:     postWF32,
	}, nil
}

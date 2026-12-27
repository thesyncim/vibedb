package colbert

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

// OpenSealedV2 opens, memory-maps, and strictly validates a VCOLB002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2(path, VCOLB002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}

func openSealedV2Container(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	var out *SealedIndexV2
	err := storeio.WithPanicOnFaultRegion(container.Region(), func() error {
		parsed, parseErr := parseSealedColBERTContainer(container, oc)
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

func parseSealedColBERTContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vcolbV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVCOLBMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved0 != 0 || meta.Reserved1 != 0 || meta.Reserved2 != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.AsymmetricQuery > 1 {
		return nil, fmt.Errorf("%w: invalid AsymmetricQuery %d", ErrCorruptFile, meta.AsymmetricQuery)
	}
	if meta.Dim == 0 || meta.Dim > maxAllowedDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	dim := int(meta.Dim)
	wantStride := expectedTokenStride(dim, quant)
	if int(meta.TokenStride) != wantStride {
		return nil, fmt.Errorf("%w: tokenStride %d != expected %d", ErrCorruptFile, meta.TokenStride, wantStride)
	}
	if meta.NumDocs != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: numDocs %d != ordinalCount %d", ErrCorruptFile, meta.NumDocs, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NumDocs {
		return nil, fmt.Errorf("%w: deletedCount %d > numDocs %d", ErrCorruptFile, meta.DeletedCount, meta.NumDocs)
	}
	if uint64(meta.NumDocs) >= uint64(math.MaxInt) {
		return nil, storeio.ErrTooLarge
	}
	numDocs := int(meta.NumDocs)

	// Guard TotalTokens * per-token byte/element width against platform int overflow.
	perTokMaxScale := uint64(wantStride)
	if quant == QuantF32 {
		perTokMaxScale = uint64(wantStride) * 4
	} else if quant == Quant2Bit {
		perTokMaxScale = uint64(wantStride) * 2
	}
	if _, ok := storeio.CheckedMulUint64(meta.TotalTokens, perTokMaxScale, uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: totalTokens %d overflows platform int", ErrCorruptFile, meta.TotalTokens)
	}
	if _, err := storeio.CheckMmapSize(meta.TotalTokens); err != nil {
		return nil, err
	}
	nTok := int(meta.TotalTokens)

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vcolbSecExtIDs || d.ID > vcolbSecTokenMeta {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	// 1. Dense Ordinal External IDs.
	var extRaw []byte
	extDesc, rawExt, hasExt := container.Section(vcolbSecExtIDs)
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

	// 2. Doc token offsets (length NumDocs + 1).
	offDesc, offRaw, ok := container.Section(vcolbSecDocOffsets)
	if !ok || offDesc.ElemSize != 8 || !storeio.SectionLenMatches(offRaw, uint64(numDocs)+1, 8) {
		return nil, fmt.Errorf("%w: invalid docOffsets section", ErrCorruptFile)
	}
	docOffsets, err := storeio.ViewUint64(offRaw)
	if err != nil {
		return nil, err
	}
	if docOffsets[0] != 0 || docOffsets[numDocs] != meta.TotalTokens {
		return nil, fmt.Errorf("%w: invalid docOffsets endpoints [%d..%d], want [0..%d]", ErrCorruptFile, docOffsets[0], docOffsets[numDocs], meta.TotalTokens)
	}
	for i := 0; i < numDocs; i++ {
		if docOffsets[i+1] < docOffsets[i] {
			return nil, fmt.Errorf("%w: non-monotonic docOffsets at ordinal %d", ErrCorruptFile, i)
		}
	}

	// 3. Tombstones.
	var deleted []uint64
	delDesc, delRaw, hasDel := container.Section(vcolbSecDeleted)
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

	// 4 & 5. Packed token payload & metadata.
	f32Stride := align8(dim)
	sq8Stride := align16(dim)
	planeBytes := bitplaneBytesForDim(dim)
	rawPlaneBytes := (dim + 7) / 8

	var (
		f32Tokens    []float32
		sq8Codes     []byte
		sq8MetaSlice []SQ8Meta
		q2Planes     []byte
		q2MetaSlice  []Q2Meta
		binPlanes    []byte
		binScale     []float32
		tokDataDesc  storeio.SealedSectionDesc
		tokMetaDesc  storeio.SealedSectionDesc
	)

	if nTok == 0 {
		if _, _, present := container.Section(vcolbSecTokenData); present {
			return nil, fmt.Errorf("%w: unexpected token data section when totalTokens=0", ErrCorruptFile)
		}
		if _, _, present := container.Section(vcolbSecTokenMeta); present {
			return nil, fmt.Errorf("%w: unexpected token meta section when totalTokens=0", ErrCorruptFile)
		}
	} else {
		switch quant {
		case QuantF32:
			var rawData []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(f32Stride), 4) {
				return nil, fmt.Errorf("%w: invalid F32 token data section", ErrCorruptFile)
			}
			if _, _, present := container.Section(vcolbSecTokenMeta); present {
				return nil, fmt.Errorf("%w: unexpected token meta section for QuantF32", ErrCorruptFile)
			}
			f32Tokens, err = storeio.ViewFloat32(rawData)
			if err != nil {
				return nil, err
			}
			for t := 0; t < nTok; t++ {
				row := f32Tokens[t*f32Stride : (t+1)*f32Stride]
				for k := 0; k < dim; k++ {
					if !isFiniteF32(row[k]) {
						return nil, fmt.Errorf("%w: non-finite F32 token value", ErrCorruptFile)
					}
				}
				for k := dim; k < f32Stride; k++ {
					if math.Float32bits(row[k]) != 0 {
						return nil, fmt.Errorf("%w: non-zero padding in F32 token %d", ErrCorruptFile, t)
					}
				}
			}

		case QuantSQ8:
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(sq8Stride), 1) {
				return nil, fmt.Errorf("%w: invalid SQ8 token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 12 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 12) {
				return nil, fmt.Errorf("%w: invalid SQ8 token meta section", ErrCorruptFile)
			}
			sq8Codes = storeio.SliceBytes3(rawData)
			sq8MetaSlice, err = storeio.ViewRecords[SQ8Meta](rawMetaSec)
			if err != nil {
				return nil, err
			}
			for t := 0; t < nTok; t++ {
				m := sq8MetaSlice[t]
				if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumR) || m.Scale < 0 {
					return nil, fmt.Errorf("%w: invalid SQ8 metadata for token %d", ErrCorruptFile, t)
				}
				row := sq8Codes[t*sq8Stride : (t+1)*sq8Stride]
				for k := 0; k < dim; k++ {
					if int8(row[k]) == -128 {
						return nil, fmt.Errorf("%w: out-of-range SQ8 code -128 at token %d", ErrCorruptFile, t)
					}
				}
				for k := dim; k < sq8Stride; k++ {
					if row[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding byte in SQ8 token %d", ErrCorruptFile, t)
					}
				}
			}

		case Quant2Bit:
			tokBytes := 2 * planeBytes
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(tokBytes), 1) {
				return nil, fmt.Errorf("%w: invalid 2-bit token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 12 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 12) {
				return nil, fmt.Errorf("%w: invalid 2-bit token meta section", ErrCorruptFile)
			}
			q2Planes = storeio.SliceBytes3(rawData)
			q2MetaSlice, err = storeio.ViewRecords[Q2Meta](rawMetaSec)
			if err != nil {
				return nil, err
			}
			tailMask := byte(0)
			if rem := dim & 7; rem != 0 {
				tailMask = ^((byte(1) << uint(rem)) - 1)
			}
			for t := 0; t < nTok; t++ {
				m := q2MetaSlice[t]
				if !isFiniteF32(m.Offset) || !isFiniteF32(m.Scale) || !isFiniteF32(m.SumCode) || m.Scale < 0 {
					return nil, fmt.Errorf("%w: invalid 2-bit metadata for token %d", ErrCorruptFile, t)
				}
				off := t * tokBytes
				hi := q2Planes[off : off+planeBytes]
				lo := q2Planes[off+planeBytes : off+tokBytes]
				if tailMask != 0 && ((hi[rawPlaneBytes-1]&tailMask) != 0 || (lo[rawPlaneBytes-1]&tailMask) != 0) {
					return nil, fmt.Errorf("%w: non-zero trailing bits in 2-bit token %d", ErrCorruptFile, t)
				}
				for k := rawPlaneBytes; k < planeBytes; k++ {
					if hi[k] != 0 || lo[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding bytes in 2-bit token %d", ErrCorruptFile, t)
					}
				}
			}

		case QuantBinary:
			var rawData, rawMetaSec []byte
			tokDataDesc, rawData, ok = container.Section(vcolbSecTokenData)
			if !ok || tokDataDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawData, meta.TotalTokens*uint64(planeBytes), 1) {
				return nil, fmt.Errorf("%w: invalid binary token data section", ErrCorruptFile)
			}
			tokMetaDesc, rawMetaSec, ok = container.Section(vcolbSecTokenMeta)
			if !ok || tokMetaDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawMetaSec, meta.TotalTokens, 4) {
				return nil, fmt.Errorf("%w: invalid binary scale section", ErrCorruptFile)
			}
			binPlanes = storeio.SliceBytes3(rawData)
			binScale, err = storeio.ViewFloat32(rawMetaSec)
			if err != nil {
				return nil, err
			}
			tailMask := byte(0)
			if rem := dim & 7; rem != 0 {
				tailMask = ^((byte(1) << uint(rem)) - 1)
			}
			for t := 0; t < nTok; t++ {
				sc := binScale[t]
				if !isFiniteF32(sc) || sc < 0 {
					return nil, fmt.Errorf("%w: invalid binary scale for token %d", ErrCorruptFile, t)
				}
				plane := binPlanes[t*planeBytes : (t+1)*planeBytes]
				if tailMask != 0 && (plane[rawPlaneBytes-1]&tailMask) != 0 {
					return nil, fmt.Errorf("%w: non-zero trailing bits in binary token %d", ErrCorruptFile, t)
				}
				for k := rawPlaneBytes; k < planeBytes; k++ {
					if plane[k] != 0 {
						return nil, fmt.Errorf("%w: non-zero padding bytes in binary token %d", ErrCorruptFile, t)
					}
				}
			}
		}
	}

	// Issue MADV_RANDOM hints on token payload and metadata slabs because rerank
	// jumps randomly across candidate ordinals.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{tokDataDesc, tokMetaDesc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseRandomRange(off, al)
		}
	}

	cfg := Config{
		Dim:             dim,
		Quantization:    quant,
		AsymmetricQuery: meta.AsymmetricQuery == 1,
	}

	return &SealedIndexV2{
		tokenStore: tokenStore{
			cfg:        cfg,
			dim:        dim,
			quant:      quant,
			f32Stride:  f32Stride,
			sq8Stride:  sq8Stride,
			planeBytes: planeBytes,
			f32Tokens:  f32Tokens,
			sq8Codes:   sq8Codes,
			sq8Meta:    sq8MetaSlice,
			q2Planes:   q2Planes,
			q2Meta:     q2MetaSlice,
			binPlanes:  binPlanes,
			binScale:   binScale,
		},
		container:    container,
		ordinals:     ordinals,
		ordinalFP:    ordinalFP,
		docOffsets:   docOffsets,
		deleted:      deleted,
		deletedCount: int(meta.DeletedCount),
		totalTokens:  int64(meta.TotalTokens),
	}, nil
}

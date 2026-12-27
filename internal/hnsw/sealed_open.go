package hnsw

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

// OpenSealedV2 opens, memory-maps, and strictly validates a VHNSW002 sidecar.
func OpenSealedV2(path string, opts ...OpenV2Option) (*SealedIndexV2, error) {
	oc := openConfig(opts)
	container, err := storeio.OpenSealedV2(path, VHNSW002Magic, oc.SealedOpenOptions)
	if err != nil {
		return nil, sealed.MapStoreIOErr(err, ErrBadMagic, ErrBadVersion, ErrChecksumMismatch, ErrCorruptFile)
	}
	return openSealedV2Container(container, oc)
}

func openSealedV2Container(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	var out *SealedIndexV2
	err := storeio.WithPanicOnFaultRegion(container.Region(), func() error {
		parsed, parseErr := parseSealedHNSWContainer(container, oc)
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

func parseSealedHNSWContainer(container *storeio.SealedContainerV2, oc openV2Config) (*SealedIndexV2, error) {
	hdr := container.Header()
	if hdr.Flags != 0 {
		return nil, fmt.Errorf("%w: unknown container flags 0x%x", ErrUnsupportedFlags, hdr.Flags)
	}

	rawMeta := container.SidecarMeta()
	if len(rawMeta) != vhnswV2MetaSize {
		return nil, fmt.Errorf("%w: invalid sidecar metadata size %d", ErrCorruptFile, len(rawMeta))
	}
	meta := decodeVHNSWMetaV2(rawMeta)
	if meta.Pad0 != 0 || meta.Reserved != 0 {
		return nil, fmt.Errorf("%w: non-zero reserved metadata fields", ErrCorruptFile)
	}
	if meta.KeepFloat32 > 1 {
		return nil, fmt.Errorf("%w: invalid KeepFloat32 %d", ErrCorruptFile, meta.KeepFloat32)
	}
	if meta.Dim == 0 || meta.Dim > maxAllowedDim {
		return nil, fmt.Errorf("%w: dim %d out of range", ErrCorruptFile, meta.Dim)
	}
	metric := Metric(meta.Metric)
	if !metric.Valid() {
		return nil, fmt.Errorf("%w: invalid metric %d", ErrCorruptFile, metric)
	}
	quant := Quantization(meta.Quantization)
	if !quant.Valid() {
		return nil, fmt.Errorf("%w: invalid quantization %d", ErrCorruptFile, quant)
	}
	keepF32 := meta.KeepFloat32 == 1
	if quant == QuantNone && !keepF32 {
		return nil, fmt.Errorf("%w: QuantNone requires float32 vectors", ErrCorruptFile)
	}
	if meta.MaxM < minM || meta.MaxM > maxM || meta.MaxM0 != meta.MaxM*2 {
		return nil, fmt.Errorf("%w: invalid M=%d MaxM0=%d", ErrCorruptFile, meta.MaxM, meta.MaxM0)
	}
	if meta.EfConstruction < meta.MaxM || meta.EfConstruction > maxAllowedEf ||
		meta.EfSearch < 1 || meta.EfSearch > maxAllowedEf ||
		meta.RerankFactor > maxAllowedRerankFactor {
		return nil, fmt.Errorf("%w: invalid efConstruction=%d efSearch=%d rerankFactor=%d", ErrCorruptFile, meta.EfConstruction, meta.EfSearch, meta.RerankFactor)
	}
	if meta.NodeCount != hdr.OrdinalCount {
		return nil, fmt.Errorf("%w: nodeCount %d != ordinalCount %d", ErrCorruptFile, meta.NodeCount, hdr.OrdinalCount)
	}
	if meta.DeletedCount > meta.NodeCount {
		return nil, fmt.Errorf("%w: deletedCount %d > nodeCount %d", ErrCorruptFile, meta.DeletedCount, meta.NodeCount)
	}

	dim := int(meta.Dim)
	maxMVal := int(meta.MaxM)
	maxM0Val := int(meta.MaxM0)
	sq4Stride := sq4PackedLen(dim)

	// Reject unknown section IDs fail-closed.
	for _, d := range container.Sections() {
		if d.ID < vhnswSecExtIDs || d.ID > vhnswSecF32Vectors {
			return nil, fmt.Errorf("%w: unknown section ID %d", ErrCorruptFile, d.ID)
		}
	}

	cfg, err := (Config{
		Dim:            dim,
		Metric:         metric,
		Quantization:   quant,
		KeepFloat32:    keepF32,
		RerankFactor:   int(meta.RerankFactor),
		M:              maxMVal,
		EfConstruction: int(meta.EfConstruction),
		EfSearch:       int(meta.EfSearch),
		Seed:           meta.Seed,
	}).normalize()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptFile, err)
	}

	// Empty index: must have zero sections and entryPoint == maxLevel == -1.
	if meta.NodeCount == 0 {
		if meta.EntryPoint != -1 || meta.MaxLevel != -1 || meta.UpperSlotCount != 0 {
			return nil, fmt.Errorf("%w: empty index has entryPoint=%d maxLevel=%d upperSlots=%d", ErrCorruptFile, meta.EntryPoint, meta.MaxLevel, meta.UpperSlotCount)
		}
		if len(container.Sections()) != 0 {
			return nil, fmt.Errorf("%w: empty index must have no sections", ErrCorruptFile)
		}
		ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), nil)
		if err != nil {
			return nil, err
		}
		ordinalFP := ordinals.Fingerprint()
		if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
			return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
		}
		return &SealedIndexV2{
			searchGraph: searchGraph{
				cfg:   cfg,
				dim:   dim,
				maxM:  maxMVal,
				maxM0: maxM0Val,
				store: vectorStore{
					dim:       dim,
					dimF:      float32(dim),
					sq4Stride: sq4Stride,
					metric:    metric,
					quant:     quant,
					keepF32:   keepF32,
				},
				entryPoint: -1,
				maxLevel:   -1,
			},
			container: container,
			ordinals:  ordinals,
			ordinalFP: ordinalFP,
		}, nil
	}

	if meta.NodeCount > math.MaxInt32 {
		return nil, fmt.Errorf("%w: nodeCount %d exceeds limit", ErrCorruptFile, meta.NodeCount)
	}
	if meta.EntryPoint < 0 || uint32(meta.EntryPoint) >= meta.NodeCount {
		return nil, fmt.Errorf("%w: entryPoint %d out of range [0, %d)", ErrCorruptFile, meta.EntryPoint, meta.NodeCount)
	}
	if meta.MaxLevel < 0 || meta.MaxLevel > maxAllowedLevel {
		return nil, fmt.Errorf("%w: maxLevel %d out of range", ErrCorruptFile, meta.MaxLevel)
	}

	nodeCount := int(meta.NodeCount)
	if _, ok := storeio.CheckedMulUint64(uint64(nodeCount), uint64(dim), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: vector slab dimensions overflow int", ErrCorruptFile)
	}
	if _, ok := storeio.CheckedMulUint64(uint64(nodeCount), uint64(maxM0Val), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: layer-0 slab dimensions overflow int", ErrCorruptFile)
	}
	if _, ok := storeio.CheckedMulUint64(uint64(meta.UpperSlotCount), uint64(maxMVal), uint64(math.MaxInt)); !ok {
		return nil, fmt.Errorf("%w: upper slab dimensions overflow int", ErrCorruptFile)
	}

	// 1. Dense Ordinal External IDs.
	extDesc, extRaw, ok := container.Section(vhnswSecExtIDs)
	if !ok || extDesc.ElemSize != 8 || !storeio.SectionLenMatches(extRaw, uint64(nodeCount), 8) {
		return nil, fmt.Errorf("%w: invalid external IDs section", ErrCorruptFile)
	}
	ordinals, err := storeio.NewOrdinalTableFromBytes(container.OrdinalMeta(), extRaw)
	if err != nil {
		return nil, err
	}
	ordinalFP := ordinals.Fingerprint()
	if oc.hasExpectedFingerprint && ordinalFP != oc.expectedFingerprint {
		return nil, fmt.Errorf("%w: ordinal fingerprint mismatch", storeio.ErrOrdinalSpaceMismatch)
	}

	// 2. Tombstone bitmap.
	var deleted []uint64
	delDesc, delRaw, hasDelSec := container.Section(vhnswSecDeleted)
	if meta.DeletedCount == 0 {
		if hasDelSec {
			return nil, fmt.Errorf("%w: unexpected tombstone section when deletedCount=0", ErrCorruptFile)
		}
	} else {
		words := (uint64(nodeCount) + 63) / 64
		if !hasDelSec || delDesc.ElemSize != 8 || !storeio.SectionLenMatches(delRaw, words, 8) {
			return nil, fmt.Errorf("%w: invalid tombstone section", ErrCorruptFile)
		}
		deleted, err = storeio.ViewUint64(delRaw)
		if err != nil {
			return nil, err
		}
		var actualDeleted uint64
		for i, w := range deleted {
			if uint64(i) == words-1 && nodeCount%64 != 0 {
				validMask := (uint64(1) << uint(nodeCount%64)) - 1
				if w&^validMask != 0 {
					return nil, fmt.Errorf("%w: non-zero padding bits in tombstone bitmap", ErrCorruptFile)
				}
			}
			actualDeleted += uint64(bits.OnesCount64(w))
		}
		if actualDeleted != uint64(meta.DeletedCount) {
			return nil, fmt.Errorf("%w: tombstone bit count %d != deletedCount %d", ErrCorruptFile, actualDeleted, meta.DeletedCount)
		}
	}

	// 3. Node levels.
	lvlDesc, lvlRaw, ok := container.Section(vhnswSecNodeLevels)
	if !ok || lvlDesc.ElemSize != 1 || !storeio.SectionLenMatches(lvlRaw, uint64(nodeCount), 1) {
		return nil, fmt.Errorf("%w: invalid nodeLevels section", ErrCorruptFile)
	}
	var totalUpper uint64
	var observedMax int32 = -1
	for u := 0; u < nodeCount; u++ {
		lv := int32(lvlRaw[u])
		if lv > maxAllowedLevel {
			return nil, fmt.Errorf("%w: node %d level %d exceeds max %d", ErrCorruptFile, u, lv, maxAllowedLevel)
		}
		if lv > observedMax {
			observedMax = lv
		}
		totalUpper += uint64(lv)
	}
	if observedMax != meta.MaxLevel {
		return nil, fmt.Errorf("%w: maxLevel %d != observed %d", ErrCorruptFile, meta.MaxLevel, observedMax)
	}
	if int32(lvlRaw[meta.EntryPoint]) != meta.MaxLevel {
		return nil, fmt.Errorf("%w: entryPoint %d level %d != maxLevel %d", ErrCorruptFile, meta.EntryPoint, lvlRaw[meta.EntryPoint], meta.MaxLevel)
	}
	if totalUpper != uint64(meta.UpperSlotCount) {
		return nil, fmt.Errorf("%w: upper slot count %d != sum(nodeLevels) %d", ErrCorruptFile, meta.UpperSlotCount, totalUpper)
	}

	// 4 & 5. Layer-0 counts and neighbors.
	l0CntDesc, l0CntRaw, ok := container.Section(vhnswSecL0Count)
	if !ok || l0CntDesc.ElemSize != 2 || !storeio.SectionLenMatches(l0CntRaw, uint64(nodeCount), 2) {
		return nil, fmt.Errorf("%w: invalid l0Count section", ErrCorruptFile)
	}
	l0Count, err := storeio.ViewUint16(l0CntRaw)
	if err != nil {
		return nil, err
	}

	l0NbrDesc, l0NbrRaw, ok := container.Section(vhnswSecL0Neighbors)
	if !ok || l0NbrDesc.ElemSize != 4 || !storeio.SectionLenMatches(l0NbrRaw, uint64(nodeCount)*uint64(maxM0Val), 4) {
		return nil, fmt.Errorf("%w: invalid l0Neighbors section", ErrCorruptFile)
	}
	l0Neighbors, err := storeio.ViewUint32(l0NbrRaw)
	if err != nil {
		return nil, err
	}
	for u := 0; u < nodeCount; u++ {
		deg := int(l0Count[u])
		if deg > maxM0Val {
			return nil, fmt.Errorf("%w: node %d l0 degree %d > maxM0 %d", ErrCorruptFile, u, deg, maxM0Val)
		}
		base := u * maxM0Val
		for j := 0; j < deg; j++ {
			nb := l0Neighbors[base+j]
			if nb >= meta.NodeCount || int(nb) == u {
				return nil, fmt.Errorf("%w: invalid l0 neighbor %d for node %d", ErrCorruptFile, nb, u)
			}
		}
		// Canonical check: trailing unused neighbor slots must be zero.
		for j := deg; j < maxM0Val; j++ {
			if l0Neighbors[base+j] != 0 {
				return nil, fmt.Errorf("%w: non-zero unused l0 neighbor slot for node %d", ErrCorruptFile, u)
			}
		}
	}

	// 6-8. Upper-layer adjacency.
	var upperOffset []uint32
	var upperCounts []uint16
	var upperNeighbors []uint32
	if meta.UpperSlotCount > 0 {
		uOffDesc, uOffRaw, ok := container.Section(vhnswSecUpperOffset)
		if !ok || uOffDesc.ElemSize != 4 || !storeio.SectionLenMatches(uOffRaw, uint64(nodeCount), 4) {
			return nil, fmt.Errorf("%w: invalid upperOffset section", ErrCorruptFile)
		}
		upperOffset, err = storeio.ViewUint32(uOffRaw)
		if err != nil {
			return nil, err
		}
		uCntDesc, uCntRaw, ok := container.Section(vhnswSecUpperCounts)
		if !ok || uCntDesc.ElemSize != 2 || !storeio.SectionLenMatches(uCntRaw, uint64(meta.UpperSlotCount), 2) {
			return nil, fmt.Errorf("%w: invalid upperCounts section", ErrCorruptFile)
		}
		upperCounts, err = storeio.ViewUint16(uCntRaw)
		if err != nil {
			return nil, err
		}
		uNbrDesc, uNbrRaw, ok := container.Section(vhnswSecUpperNeighbors)
		if !ok || uNbrDesc.ElemSize != 4 || !storeio.SectionLenMatches(uNbrRaw, uint64(meta.UpperSlotCount)*uint64(maxMVal), 4) {
			return nil, fmt.Errorf("%w: invalid upperNeighbors section", ErrCorruptFile)
		}
		upperNeighbors, err = storeio.ViewUint32(uNbrRaw)
		if err != nil {
			return nil, err
		}

		// Track every upper slot in [0, UpperSlotCount) to verify zero overlaps
		// and zero unreferenced slots.
		usedSlots := make([]uint64, (uint64(meta.UpperSlotCount)+63)/64)
		for u := 0; u < nodeCount; u++ {
			lv := int(lvlRaw[u])
			if lv == 0 {
				if upperOffset[u] != 0 {
					return nil, fmt.Errorf("%w: level-0 node %d has non-zero upperOffset %d", ErrCorruptFile, u, upperOffset[u])
				}
				continue
			}
			slotStart := uint64(upperOffset[u])
			if _, ok := storeio.CheckedAddUint64(slotStart, uint64(lv), uint64(meta.UpperSlotCount)); !ok {
				return nil, fmt.Errorf("%w: node %d upperOffset %d + level %d out of range", ErrCorruptFile, u, slotStart, lv)
			}
			for l := 1; l <= lv; l++ {
				slot := int(slotStart) + (l - 1)
				wIdx := slot >> 6
				mask := uint64(1) << (uint(slot) & 63)
				if usedSlots[wIdx]&mask != 0 {
					return nil, fmt.Errorf("%w: overlapping upper slot %d for node %d", ErrCorruptFile, slot, u)
				}
				usedSlots[wIdx] |= mask

				deg := int(upperCounts[slot])
				if deg > maxMVal {
					return nil, fmt.Errorf("%w: node %d layer %d degree %d > M %d", ErrCorruptFile, u, l, deg, maxMVal)
				}
				base := slot * maxMVal
				for j := 0; j < deg; j++ {
					nb := upperNeighbors[base+j]
					if nb >= meta.NodeCount || int(nb) == u || int(lvlRaw[nb]) < l {
						return nil, fmt.Errorf("%w: invalid layer-%d neighbor %d for node %d", ErrCorruptFile, l, nb, u)
					}
				}
				for j := deg; j < maxMVal; j++ {
					if upperNeighbors[base+j] != 0 {
						return nil, fmt.Errorf("%w: non-zero unused layer-%d neighbor slot for node %d", ErrCorruptFile, l, u)
					}
				}
			}
		}
		var usedTotal uint64
		for _, w := range usedSlots {
			usedTotal += uint64(bits.OnesCount64(w))
		}
		if usedTotal != uint64(meta.UpperSlotCount) {
			return nil, fmt.Errorf("%w: unreferenced upper slots (%d used != %d total)", ErrCorruptFile, usedTotal, meta.UpperSlotCount)
		}
	} else {
		for _, id := range []uint32{vhnswSecUpperOffset, vhnswSecUpperCounts, vhnswSecUpperNeighbors} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected upper section %d when upperSlotCount=0", ErrCorruptFile, id)
			}
		}
	}

	// 9-13. Vector slabs and metadata slabs.
	var sq8 []byte
	var sq8MetaSlice []sq8Meta
	var sq8VecDesc, sq8MetaDesc storeio.SealedSectionDesc
	if quant == QuantSQ8 {
		var rawVec, rawMetaSec []byte
		sq8VecDesc, rawVec, ok = container.Section(vhnswSecSQ8Vectors)
		if !ok || sq8VecDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawVec, uint64(nodeCount)*uint64(dim), 1) {
			return nil, fmt.Errorf("%w: invalid SQ8 vector section", ErrCorruptFile)
		}
		sq8 = storeio.SliceBytes3(rawVec)
		for i, b := range sq8 {
			if int8(b) == -128 {
				return nil, fmt.Errorf("%w: out-of-range SQ8 code -128 at byte %d", ErrCorruptFile, i)
			}
		}
		sq8MetaDesc, rawMetaSec, ok = container.Section(vhnswSecSQ8Meta)
		if !ok || sq8MetaDesc.ElemSize != sq8MetaBytes || !storeio.SectionLenMatches(rawMetaSec, uint64(nodeCount), sq8MetaBytes) {
			return nil, fmt.Errorf("%w: invalid SQ8 metadata section", ErrCorruptFile)
		}
		sq8MetaSlice, err = storeio.ViewRecords[sq8Meta](rawMetaSec)
		if err != nil {
			return nil, err
		}
		for i, m := range sq8MetaSlice {
			if !isFiniteF32(m.offset) || !isFiniteF32(m.scale) || !isFiniteF32(m.sumR) || !isFiniteF32(m.normSqR) ||
				m.scale < 0 || m.normSqR < 0 {
				return nil, fmt.Errorf("%w: invalid SQ8 metadata at ordinal %d", ErrCorruptFile, i)
			}
		}
	} else {
		for _, id := range []uint32{vhnswSecSQ8Vectors, vhnswSecSQ8Meta} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected SQ8 section %d for quant %v", ErrCorruptFile, id, quant)
			}
		}
	}

	var sq4 []byte
	var sq4MetaSlice []sq4Meta
	var sq4VecDesc, sq4MetaDesc storeio.SealedSectionDesc
	if quant == QuantSQ4 {
		var rawVec, rawMetaSec []byte
		sq4VecDesc, rawVec, ok = container.Section(vhnswSecSQ4Vectors)
		if !ok || sq4VecDesc.ElemSize != 1 || !storeio.SectionLenMatches(rawVec, uint64(nodeCount)*uint64(sq4Stride), 1) {
			return nil, fmt.Errorf("%w: invalid SQ4 vector section", ErrCorruptFile)
		}
		sq4 = storeio.SliceBytes3(rawVec)
		if dim%2 == 1 {
			for u := 0; u < nodeCount; u++ {
				if sq4[u*sq4Stride+sq4Stride-1]&0xF0 != 0 {
					return nil, fmt.Errorf("%w: non-zero padding nibble in SQ4 ordinal %d", ErrCorruptFile, u)
				}
			}
		}
		sq4MetaDesc, rawMetaSec, ok = container.Section(vhnswSecSQ4Meta)
		if !ok || sq4MetaDesc.ElemSize != sq4MetaBytes || !storeio.SectionLenMatches(rawMetaSec, uint64(nodeCount), sq4MetaBytes) {
			return nil, fmt.Errorf("%w: invalid SQ4 metadata section", ErrCorruptFile)
		}
		sq4MetaSlice, err = storeio.ViewRecords[sq4Meta](rawMetaSec)
		if err != nil {
			return nil, err
		}
		for i, m := range sq4MetaSlice {
			if !isFiniteF32(m.minVal) || !isFiniteF32(m.scale) || m.scale < 0 {
				return nil, fmt.Errorf("%w: invalid SQ4 metadata at ordinal %d", ErrCorruptFile, i)
			}
		}
	} else {
		for _, id := range []uint32{vhnswSecSQ4Vectors, vhnswSecSQ4Meta} {
			if _, _, present := container.Section(id); present {
				return nil, fmt.Errorf("%w: unexpected SQ4 section %d for quant %v", ErrCorruptFile, id, quant)
			}
		}
	}

	var f32 []float32
	var f32VecDesc storeio.SealedSectionDesc
	if keepF32 {
		var rawF32 []byte
		f32VecDesc, rawF32, ok = container.Section(vhnswSecF32Vectors)
		if !ok || f32VecDesc.ElemSize != 4 || !storeio.SectionLenMatches(rawF32, uint64(nodeCount)*uint64(dim), 4) {
			return nil, fmt.Errorf("%w: invalid float32 vector section", ErrCorruptFile)
		}
		f32, err = storeio.ViewFloat32(rawF32)
		if err != nil {
			return nil, err
		}
		for i, v := range f32 {
			if !isFiniteF32(v) {
				return nil, fmt.Errorf("%w: non-finite float32 at element %d", ErrCorruptFile, i)
			}
		}
	} else {
		if _, _, present := container.Section(vhnswSecF32Vectors); present {
			return nil, fmt.Errorf("%w: unexpected float32 section when KeepFloat32=false", ErrCorruptFile)
		}
	}

	// Issue MADV_RANDOM hints on hot random-access graph and vector slabs.
	region := container.Region()
	for _, desc := range []storeio.SealedSectionDesc{l0NbrDesc, sq8VecDesc, sq8MetaDesc, sq4VecDesc, sq4MetaDesc, f32VecDesc} {
		if desc.Length > 0 {
			off, al := storeio.SectionAlignedExtent(desc)
			_ = region.MadviseRandomRange(off, al)
		}
	}

	return &SealedIndexV2{
		searchGraph: searchGraph{
			cfg:   cfg,
			dim:   dim,
			maxM:  maxMVal,
			maxM0: maxM0Val,
			store: vectorStore{
				dim:       dim,
				dimF:      float32(dim),
				sq4Stride: sq4Stride,
				metric:    metric,
				quant:     quant,
				keepF32:   keepF32,
				count:     nodeCount,
				f32:       f32,
				sq8:       sq8,
				meta:      sq8MetaSlice,
				sq4:       sq4,
				sq4Meta:   sq4MetaSlice,
			},
			l0Neighbors:    l0Neighbors,
			l0Count:        l0Count,
			nodeLevels:     storeio.SliceBytes3(lvlRaw),
			upperOffset:    upperOffset,
			upperNeighbors: upperNeighbors,
			upperCounts:    upperCounts,
			entryPoint:     meta.EntryPoint,
			maxLevel:       meta.MaxLevel,
			deleted:        deleted,
			deletedCount:   int(meta.DeletedCount),
		},
		container: container,
		ordinals:  ordinals,
		ordinalFP: ordinalFP,
	}, nil
}

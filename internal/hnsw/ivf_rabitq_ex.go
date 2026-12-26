package hnsw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
)

// IVFRaBitQEx wraps per-cluster RaBitQExStore (2-bit or 4-bit SIGMOD-2025
// 16-vector FastScan blocks) with coarse k-means++ routing, optional exact
// residual-centroid cross terms (dotRC) for Cosine/InnerProduct, dense external
// docID mapping, tombstone deletion, and fail-closed Castagnoli CRC32C IRX1
// persistence embedding each list's RBQ2 payload.
const (
	irxMagic0  = 'I'
	irxMagic1  = 'R'
	irxMagic2  = 'X'
	irxMagic3  = '1'
	irxVersion = 1
	irxHdrLen  = 36 // magic(4)+ver(1)+metric(1)+bits(1)+flags(1)+dim(4)+kLists(4)+count(4)+seed(8)+rsv(4)+crc(4)

	irxFlagHasDotRC = 1 << 0
)

// ErrIVFRaBitQExCorrupt reports a truncated, invalid, or corrupt IRX1 buffer.
var ErrIVFRaBitQExCorrupt = errors.New("hnsw: corrupt IVFRaBitQEx index")

// IVFRaBitQEx is a compact, cluster-centered RaBitQ-ex index optimized for
// zero-allocation warm FastScan candidate generation.
type IVFRaBitQEx struct {
	dim    int
	bits   int
	kLists int
	count  int
	metric Metric
	seed   uint64

	centroids   []float32 // kLists * dim
	listOffsets []uint32  // kLists + 1 (prefix sum of list sizes)
	extDocIDs   []uint64  // count (slot -> external docID)
	deleted     []uint64  // (count + 63) / 64 tombstone bitset
	dotRC       []float32 // count: <r_x, c_k> for MetricCosine / MetricInnerProduct
	lists       []*RaBitQExStore

	// Lazily populated only when MarkDeleted is called so read-only indexes
	// carry zero lookup table memory or GC pointer overhead.
	slotByDoc u64ToU32Table
}

// IVFRaBitQExScratch holds reusable query buffers so SearchInto allocates zero
// heap bytes warm.
type IVFRaBitQExScratch struct {
	q        RaBitQExQuery
	probeIDs []int
	probeD   []float32
}

// Dim returns the vector dimensionality.
func (idx *IVFRaBitQEx) Dim() int { return idx.dim }

// Bits returns the RaBitQ-ex quantization bit width (2 or 4).
func (idx *IVFRaBitQEx) Bits() int { return idx.bits }

// Len returns the total number of stored slots (including any tombstones).
func (idx *IVFRaBitQEx) Len() int { return idx.count }

// Lists returns the number of coarse clusters.
func (idx *IVFRaBitQEx) Lists() int { return idx.kLists }

// Metric returns the configured distance metric.
func (idx *IVFRaBitQEx) Metric() Metric { return idx.metric }

// ApproxBytes returns the approximate payload footprint in bytes.
func (idx *IVFRaBitQEx) ApproxBytes() int64 {
	if idx == nil {
		return 0
	}
	var total int64
	total += int64(len(idx.centroids)) * 4
	total += int64(len(idx.listOffsets)) * 4
	total += int64(len(idx.extDocIDs)) * 8
	total += int64(len(idx.deleted)) * 8
	total += int64(len(idx.dotRC)) * 4
	for _, list := range idx.lists {
		if list == nil {
			continue
		}
		total += int64(len(list.blocks))
		total += int64(len(list.meta)) * 4
		total += int64(len(list.centroid)) * 4
	}
	return total
}

// BuildIVFRaBitQEx constructs a deterministic cluster-centered IVFRaBitQEx
// index over len(docIDs) vectors stored row-major in vecs (len == n*dim).
func BuildIVFRaBitQEx(
	vecs []float32,
	docIDs []uint64,
	dim, bitsPerDim, kLists, iters int,
	metric Metric,
	seed uint64,
) (*IVFRaBitQEx, error) {
	n := len(docIDs)
	if n <= 0 || dim <= 0 || dim > maxAllowedDim || kLists <= 0 || !metric.Valid() || len(vecs) != n*dim {
		return nil, ErrIVFRaBitQExCorrupt
	}
	if _, _, ok := rabitqExGeometry(dim, bitsPerDim); !ok {
		return nil, ErrIVFRaBitQExCorrupt
	}
	if kLists > n {
		kLists = n
	}
	if iters <= 0 {
		iters = 8
	}
	if seed == 0 {
		seed = DefaultSeed
	}

	var centroids []float32
	var assign []int
	if kLists == 1 {
		centroids = make([]float32, dim)
		assign = make([]int, n)
		for i := range n {
			v := vecs[i*dim : (i+1)*dim]
			for d := range dim {
				centroids[d] += v[d]
			}
		}
		invN := float32(1.0 / float64(n))
		for d := range dim {
			centroids[d] *= invN
		}
	} else {
		centroids, assign = kmeansPlusPlus(vecs, n, dim, kLists, iters, seed)
	}

	listOffsets := make([]uint32, kLists+1)
	for _, cid := range assign {
		listOffsets[cid+1]++
	}
	for c := range kLists {
		listOffsets[c+1] += listOffsets[c]
	}

	lists := make([]*RaBitQExStore, kLists)
	for c := range kLists {
		cent := centroids[c*dim : (c+1)*dim]
		store, err := NewRaBitQExStore(dim, bitsPerDim, metric, seed, cent)
		if err != nil {
			return nil, err
		}
		listLen := int(listOffsets[c+1] - listOffsets[c])
		store.Reserve(listLen)
		lists[c] = store
	}

	extDocIDs := make([]uint64, n)
	hasDotRC := metric != MetricL2
	var dotRC []float32
	if hasDotRC {
		dotRC = make([]float32, n)
	}
	cursor := make([]uint32, kLists)
	copy(cursor, listOffsets[:kLists])
	var addScratch RaBitQExScratch

	for i := range n {
		cid := assign[i]
		slot := int(cursor[cid])
		cursor[cid]++
		extDocIDs[slot] = docIDs[i]

		v := vecs[i*dim : (i+1)*dim]
		if _, err := lists[cid].Add(v, &addScratch); err != nil {
			return nil, err
		}
		if hasDotRC {
			cent := centroids[cid*dim : (cid+1)*dim]
			var s float64
			for d := range dim {
				cd := float64(cent[d])
				s += (float64(v[d]) - cd) * cd
			}
			dotRC[slot] = float32(s)
		}
	}

	return &IVFRaBitQEx{
		dim:         dim,
		bits:        bitsPerDim,
		kLists:      kLists,
		count:       n,
		metric:      metric,
		seed:        seed,
		centroids:   centroids,
		listOffsets: listOffsets,
		extDocIDs:   extDocIDs,
		deleted:     make([]uint64, (n+63)/64),
		dotRC:       dotRC,
		lists:       lists,
	}, nil
}

// MarkDeleted tombstones docID so subsequent SearchInto calls skip it.
// Returns true if docID was found and newly marked deleted.
func (idx *IVFRaBitQEx) MarkDeleted(docID uint64) bool {
	if idx == nil || idx.count == 0 {
		return false
	}
	if len(idx.slotByDoc.slots) == 0 {
		idx.slotByDoc.init(idx.count)
		for i, id := range idx.extDocIDs {
			idx.slotByDoc.set(id, uint32(i))
		}
	}
	slot, ok := idx.slotByDoc.get(docID)
	if !ok {
		return false
	}
	word := slot >> 6
	bit := uint64(1) << uint(slot&63)
	if idx.deleted[word]&bit != 0 {
		return false
	}
	idx.deleted[word] |= bit
	return true
}

func (idx *IVFRaBitQEx) selectProbes(query []float32, qRawNorm float32, nprobe int, scratch *IVFRaBitQExScratch) ([]int, []float32) {
	if cap(scratch.probeIDs) < nprobe {
		scratch.probeIDs = make([]int, 0, nprobe)
	} else {
		scratch.probeIDs = scratch.probeIDs[:0]
	}
	if cap(scratch.probeD) < nprobe {
		scratch.probeD = make([]float32, 0, nprobe)
	} else {
		scratch.probeD = scratch.probeD[:0]
	}
	probeIDs := scratch.probeIDs
	probeD := scratch.probeD
	dim := idx.dim
	worst := float32(math.Inf(1))

	for c := range idx.kLists {
		if idx.listOffsets[c+1] == idx.listOffsets[c] {
			continue
		}
		cent := idx.centroids[c*dim : (c+1)*dim]
		var d float32
		switch idx.metric {
		case MetricL2:
			d = L2SqF32(query, cent)
		case MetricCosine:
			var dot, cNormSq float64
			for i := range dim {
				qv := float64(query[i])
				cv := float64(cent[i])
				dot += qv * cv
				cNormSq += cv * cv
			}
			denom := float64(qRawNorm) * math.Sqrt(cNormSq)
			if denom <= 0 {
				d = 1
			} else {
				d = float32(1.0 - dot/denom)
			}
		default:
			var dot float64
			for i := range dim {
				dot += float64(query[i]) * float64(cent[i])
			}
			d = float32(-dot)
		}
		if len(probeD) == nprobe && d >= worst {
			continue
		}
		pos := len(probeD)
		for pos > 0 && d < probeD[pos-1] {
			pos--
		}
		if len(probeD) < nprobe {
			probeD = append(probeD, 0)
			probeIDs = append(probeIDs, 0)
		}
		copy(probeD[pos+1:], probeD[pos:])
		copy(probeIDs[pos+1:], probeIDs[pos:])
		probeD[pos] = d
		probeIDs[pos] = c
		if len(probeD) == nprobe {
			worst = probeD[nprobe-1]
		}
	}
	scratch.probeIDs = probeIDs
	scratch.probeD = probeD
	return probeIDs, probeD
}

// SearchInto returns up to k smallest-distance live candidates (ascending
// distance) by probing the nprobe nearest clusters via 16-vector RaBitQ-ex
// FastScan. Allocates zero heap bytes once scratch and dst are warmed.
func (idx *IVFRaBitQEx) SearchInto(
	query []float32,
	nprobe, k int,
	filter func(docID uint64) bool,
	scratch *IVFRaBitQExScratch,
	dst []SearchResult,
) ([]SearchResult, error) {
	if idx == nil || len(query) != idx.dim {
		return dst[:0], ErrIVFRaBitQExCorrupt
	}
	if k <= 0 || idx.count == 0 {
		return dst[:0], nil
	}
	if nprobe <= 0 || nprobe > idx.kLists {
		nprobe = idx.kLists
	}
	if k > idx.count {
		k = idx.count
	}
	if scratch == nil {
		var local IVFRaBitQExScratch
		scratch = &local
	}
	if cap(dst) < k {
		dst = make([]SearchResult, 0, k)
	} else {
		dst = dst[:0]
	}

	var qRawNorm float32
	if idx.metric == MetricCosine {
		var rawNormSq float64
		for _, v := range query {
			fv := float64(v)
			rawNormSq += fv * fv
		}
		qRawNorm = float32(math.Sqrt(rawNormSq))
	}

	probeIDs, _ := idx.selectProbes(query, qRawNorm, nprobe, scratch)
	q := &scratch.q
	worst := float32(math.Inf(1))
	deleted := idx.deleted
	extDocIDs := idx.extDocIDs
	dotRC := idx.dotRC
	metric := idx.metric
	dim := idx.dim
	out := &q.scanOut

	for _, cid := range probeIDs {
		list := idx.lists[cid]
		if list == nil || list.count == 0 {
			continue
		}
		if err := list.PrepareQueryInto(q, query); err != nil {
			return dst[:0], err
		}
		var dotCQ float32
		if metric != MetricL2 {
			cent := idx.centroids[cid*dim : (cid+1)*dim]
			var s float64
			for i := range dim {
				s += float64(cent[i]) * float64(query[i])
			}
			dotCQ = float32(s)
		}

		listStart := int(idx.listOffsets[cid])
		byteGroups := list.byteGroups
		blkSize := byteGroups * rabitqExBlockVecs
		numBlocks := (list.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
		lut := q.lut
		lutDelta := q.lutDelta
		lutBias := q.lutBias
		qNormSq := q.normSq
		qRaw := q.rawNorm
		meta := list.meta
		blocks := list.blocks

		for bi := range numBlocks {
			blk := blocks[bi*blkSize : (bi+1)*blkSize]
			rabitqLUTScan16Impl(blk, lut, byteGroups, out)
			baseID := bi * rabitqExBlockVecs
			limit := min(rabitqExBlockVecs, list.count-baseID)
			for lane := range limit {
				localID := baseID + lane
				slot := listStart + localID
				if (deleted[slot>>6] & (uint64(1) << uint(slot&63))) != 0 {
					continue
				}
				mOff := localID * rabitqExMetaFloats
				estDot := meta[mOff] * (lutDelta*float32(out[lane]) + lutBias)
				var d float32
				switch metric {
				case MetricL2:
					d = meta[mOff+1] + qNormSq - 2.0*estDot
					if d < 0 {
						d = 0
					}
				case MetricCosine:
					denom := meta[mOff+2] * qRaw
					if denom <= 0 {
						d = 1
					} else {
						d = 1.0 - (estDot+dotRC[slot]+dotCQ)/denom
					}
				default:
					d = -(estDot + dotRC[slot] + dotCQ)
				}
				if len(dst) == k && d >= worst {
					continue
				}
				docID := extDocIDs[slot]
				if filter != nil && !filter(docID) {
					continue
				}
				pos := len(dst)
				for pos > 0 && d < dst[pos-1].Distance {
					pos--
				}
				if len(dst) < k {
					dst = append(dst, SearchResult{})
				}
				copy(dst[pos+1:], dst[pos:])
				dst[pos] = SearchResult{ID: docID, Distance: d}
				if len(dst) == k {
					worst = dst[k-1].Distance
				}
			}
		}
	}
	return dst, nil
}

// MarshalAppend serializes idx into a fail-closed, Castagnoli CRC32C-checked
// IRX1 buffer embedding every cluster's RBQ2 payload.
func (idx *IVFRaBitQEx) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if len(idx.dotRC) > 0 {
		flags = irxFlagHasDotRC
	}
	start := len(dst)
	dst = slices.Grow(dst, irxHdrLen)[:start+irxHdrLen]
	payloadStart := len(dst)

	for _, v := range idx.centroids {
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(v))
	}
	for _, off := range idx.listOffsets {
		dst = binary.LittleEndian.AppendUint32(dst, off)
	}
	for _, id := range idx.extDocIDs {
		dst = binary.LittleEndian.AppendUint64(dst, id)
	}
	for _, w := range idx.deleted {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}
	for _, v := range idx.dotRC {
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(v))
	}
	for _, list := range idx.lists {
		lenPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		blobStart := len(dst)
		dst = list.MarshalAppend(dst)
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-blobStart))
	}

	hdr := dst[start : start+irxHdrLen]
	hdr[0] = irxMagic0
	hdr[1] = irxMagic1
	hdr[2] = irxMagic2
	hdr[3] = irxMagic3
	hdr[4] = irxVersion
	hdr[5] = byte(idx.metric)
	hdr[6] = byte(idx.bits)
	hdr[7] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(idx.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(idx.kLists))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(idx.count))
	binary.LittleEndian.PutUint64(hdr[20:28], idx.seed)
	binary.LittleEndian.PutUint32(hdr[28:32], 0)
	binary.LittleEndian.PutUint32(hdr[32:36], rabitqCRC32(dst[payloadStart:]))
	return dst
}

// UnmarshalIVFRaBitQEx strictly validates and decodes an IRX1 binary buffer.
func UnmarshalIVFRaBitQEx(src []byte) (*IVFRaBitQEx, error) {
	if len(src) < irxHdrLen ||
		src[0] != irxMagic0 || src[1] != irxMagic1 || src[2] != irxMagic2 || src[3] != irxMagic3 ||
		src[4] != irxVersion || binary.LittleEndian.Uint32(src[28:32]) != 0 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	metric := Metric(src[5])
	bitsPerDim := int(src[6])
	flags := src[7]
	if !metric.Valid() || flags&^irxFlagHasDotRC != 0 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	hasDotRC := flags&irxFlagHasDotRC != 0
	if (metric != MetricL2) != hasDotRC {
		return nil, ErrIVFRaBitQExCorrupt
	}
	dim := int(binary.LittleEndian.Uint32(src[8:12]))
	kLists := int(binary.LittleEndian.Uint32(src[12:16]))
	count := int(binary.LittleEndian.Uint32(src[16:20]))
	seed := binary.LittleEndian.Uint64(src[20:28])
	wantSum := binary.LittleEndian.Uint32(src[32:36])
	if _, _, ok := rabitqExGeometry(dim, bitsPerDim); !ok || kLists <= 0 || count <= 0 || seed == 0 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	if kLists > count {
		return nil, ErrIVFRaBitQExCorrupt
	}
	if rabitqCRC32(src[irxHdrLen:]) != wantSum {
		return nil, ErrIVFRaBitQExCorrupt
	}

	pos := irxHdrLen
	rem := func() int { return len(src) - pos }

	centCount := uint64(kLists) * uint64(dim)
	if centCount > uint64(rem())/4 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	centroids := make([]float32, centCount)
	for i := range centroids {
		centroids[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
		pos += 4
	}

	offCount := uint64(kLists) + 1
	if offCount > uint64(rem())/4 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	listOffsets := make([]uint32, offCount)
	for i := range listOffsets {
		listOffsets[i] = binary.LittleEndian.Uint32(src[pos:])
		pos += 4
		if i > 0 && listOffsets[i] < listOffsets[i-1] {
			return nil, ErrIVFRaBitQExCorrupt
		}
	}
	if listOffsets[0] != 0 || int(listOffsets[kLists]) != count {
		return nil, ErrIVFRaBitQExCorrupt
	}

	if uint64(count) > uint64(rem())/8 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	extDocIDs := make([]uint64, count)
	for i := range extDocIDs {
		extDocIDs[i] = binary.LittleEndian.Uint64(src[pos:])
		pos += 8
	}

	delWords := (uint64(count) + 63) / 64
	if delWords > uint64(rem())/8 {
		return nil, ErrIVFRaBitQExCorrupt
	}
	deleted := make([]uint64, delWords)
	for i := range deleted {
		deleted[i] = binary.LittleEndian.Uint64(src[pos:])
		pos += 8
	}

	var dotRC []float32
	if hasDotRC {
		if uint64(count) > uint64(rem())/4 {
			return nil, ErrIVFRaBitQExCorrupt
		}
		dotRC = make([]float32, count)
		for i := range dotRC {
			dotRC[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[pos:]))
			pos += 4
		}
	}

	lists := make([]*RaBitQExStore, kLists)
	for c := range kLists {
		if rem() < 4 {
			return nil, ErrIVFRaBitQExCorrupt
		}
		blobLen := int(binary.LittleEndian.Uint32(src[pos : pos+4]))
		pos += 4
		if blobLen < 0 || blobLen > rem() {
			return nil, ErrIVFRaBitQExCorrupt
		}
		store, err := UnmarshalRaBitQEx(src[pos : pos+blobLen])
		if err != nil {
			return nil, err
		}
		wantLen := int(listOffsets[c+1] - listOffsets[c])
		if store.dim != dim || store.bits != bitsPerDim || store.metric != metric || store.count != wantLen {
			return nil, ErrIVFRaBitQExCorrupt
		}
		lists[c] = store
		pos += blobLen
	}
	if pos != len(src) {
		return nil, ErrIVFRaBitQExCorrupt
	}

	return &IVFRaBitQEx{
		dim:         dim,
		bits:        bitsPerDim,
		kLists:      kLists,
		count:       count,
		metric:      metric,
		seed:        seed,
		centroids:   centroids,
		listOffsets: listOffsets,
		extDocIDs:   extDocIDs,
		deleted:     deleted,
		dotRC:       dotRC,
		lists:       lists,
	}, nil
}

// SaveToFile atomically persists idx in the fail-closed IRX1/RBQ2 format.
func (idx *IVFRaBitQEx) SaveToFile(path string) error {
	if idx == nil {
		return ErrIVFRaBitQExCorrupt
	}
	data := idx.MarshalAppend(nil)
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".rbq2-*.tmp")
	if err != nil {
		return fmt.Errorf("hnsw: create temp RBQ2 file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if dirFile, err := os.Open(dir); err == nil {
		_ = dirFile.Sync()
		_ = dirFile.Close()
	}
	return nil
}

// LoadIVFRaBitQExFromFile reads and strictly validates an IRX1/RBQ2 sidecar.
func LoadIVFRaBitQExFromFile(path string) (*IVFRaBitQEx, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return UnmarshalIVFRaBitQEx(raw)
}

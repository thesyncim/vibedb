package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

const (
	surfMagic0 = 'S'
	surfMagic1 = 'R'
	surfMagic2 = 'F'
	surfMagic3 = '1'
	surfVer    = 1

	surfHeaderLen = 48
	surfCRCLen    = 4

	surfRankBlockBits   = 512
	surfSelectSampleSet = 64

	// surfDefaultSparseDenseRatio keeps upper levels in LOUDS-Dense while
	// denseBits <= sparseBits * ratio, following SIGMOD 2018 SuRF guidance.
	surfDefaultSparseDenseRatio = 16

	surfMaxSuffixBits = 16
	surfMaxDepth      = 128
	surfMaxFileBytes  = 256 << 20
)

// SuRFSuffixType selects the optional suffix bits stored per leaf key.
type SuRFSuffixType uint8

const (
	// SuRFSuffixNone builds SuRF-Base (minimum bits/key, pure FST prefixes).
	SuRFSuffixNone SuRFSuffixType = 0
	// SuRFSuffixHash builds SuRF-Hash (reduces point FPR by ~2^SuffixBits).
	SuRFSuffixHash SuRFSuffixType = 1
	// SuRFSuffixReal builds SuRF-Real (reduces both point and range FPR by ~2^SuffixBits).
	SuRFSuffixReal SuRFSuffixType = 2
)

// SuRFOptions configures SuRF succinct trie construction.
type SuRFOptions struct {
	SuffixType SuRFSuffixType
	SuffixBits uint8 // 1..16 when SuffixType != SuRFSuffixNone
	// SparseDenseRatio controls the LOUDS-Dense / LOUDS-Sparse level cutoff.
	// Zero selects surfDefaultSparseDenseRatio (16).
	SparseDenseRatio int
}

var (
	// ErrSuRFCorrupt is returned when an encoded SRF1 filter fails framing,
	// CRC32C, bounds, or structural consistency checks.
	ErrSuRFCorrupt = errors.New("storeio: corrupt SuRF filter")
	// ErrSuRFOptions is returned for invalid SuRFOptions.
	ErrSuRFOptions = errors.New("storeio: invalid SuRF options")
	// ErrSuRFUnsorted is returned when keys passed to BuildSuRFFilterInto are
	// not sorted in ascending lexicographical order.
	ErrSuRFUnsorted = errors.New("storeio: SuRF input keys must be sorted")
)

// SuRFFilterView is a zero-copy, pointer-free validated view over an SRF1
// succinct range filter. All queries are safe for concurrent reads and perform
// zero heap allocations once warmed.
type SuRFFilterView struct {
	raw        []byte
	suffixType SuRFSuffixType
	suffixBits uint8

	keyCount          uint32
	denseLevels       uint32
	denseNodes        uint32
	sparseNodes       uint32
	sparseEdges       uint32
	densePrefixLeaves uint32
	denseLeaves       uint32
	sparsePrefixLeave uint32
	totalLeaves       uint32
	sparseChildBase   uint32

	dLabels     []byte
	dLabelsRank []byte
	dChild      []byte
	dChildRank  []byte
	dPrefix     []byte
	dPrefixRank []byte

	sLabels     []byte
	sLOUDS      []byte
	sLOUDSRank  []byte
	sLOUDSStart []byte
	sChild      []byte
	sChildRank  []byte
	sPrefix     []byte
	sPrefixRank []byte

	suffixes []byte
	verified bool
}

// KeyCount returns the number of unique keys encoded in the filter.
func (v *SuRFFilterView) KeyCount() int {
	if v == nil || !v.verified {
		return 0
	}
	return int(v.keyCount)
}

// SizeBytes returns the encoded byte length including header and CRC32C.
func (v *SuRFFilterView) SizeBytes() int {
	if v == nil || !v.verified {
		return 0
	}
	return len(v.raw)
}

// BitsPerKey returns total encoded bits per unique key.
func (v *SuRFFilterView) BitsPerKey() float64 {
	if v == nil || !v.verified || v.keyCount == 0 {
		return 0
	}
	return float64(len(v.raw)*8) / float64(v.keyCount)
}

// SuffixType returns the suffix mode stored in this filter.
func (v *SuRFFilterView) SuffixType() SuRFSuffixType { return v.suffixType }

// SuffixBits returns the number of suffix bits per leaf key.
func (v *SuRFFilterView) SuffixBits() uint8 { return v.suffixBits }

func normalizeSuRFOptions(opt SuRFOptions) (SuRFOptions, error) {
	switch opt.SuffixType {
	case SuRFSuffixNone:
		if opt.SuffixBits != 0 {
			return opt, fmt.Errorf("%w: SuRFSuffixNone requires SuffixBits=0", ErrSuRFOptions)
		}
	case SuRFSuffixHash, SuRFSuffixReal:
		if opt.SuffixBits == 0 || opt.SuffixBits > surfMaxSuffixBits {
			return opt, fmt.Errorf("%w: SuffixBits=%d out of [1,%d]", ErrSuRFOptions, opt.SuffixBits, surfMaxSuffixBits)
		}
	default:
		return opt, fmt.Errorf("%w: unknown SuffixType %d", ErrSuRFOptions, opt.SuffixType)
	}
	if opt.SparseDenseRatio == 0 {
		opt.SparseDenseRatio = surfDefaultSparseDenseRatio
	} else if opt.SparseDenseRatio < 1 {
		return opt, fmt.Errorf("%w: SparseDenseRatio=%d", ErrSuRFOptions, opt.SparseDenseRatio)
	}
	return opt, nil
}

func surfRankWords(bitCount uint32) int {
	if bitCount == 0 {
		return 0
	}
	return int((uint64(bitCount) + surfRankBlockBits - 1) / surfRankBlockBits)
}

func surfBitmapBytes(bitCount uint32) int {
	if bitCount == 0 {
		return 0
	}
	return int((uint64(bitCount) + 7) / 8)
}

func surfSelectSamples(setBits uint32) int {
	if setBits == 0 {
		return 0
	}
	return int((uint64(setBits) + surfSelectSampleSet - 1) / surfSelectSampleSet)
}

func surfSuffixBytes(totalLeaves uint32, suffixBits uint8) int {
	if totalLeaves == 0 || suffixBits == 0 {
		return 0
	}
	return int((uint64(totalLeaves)*uint64(suffixBits) + 7) / 8)
}

// surfHashSuffix computes a deterministic hash suffix for a full key.
func surfHashSuffix(key []byte, nbits uint8) uint16 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, b := range key {
		h ^= uint64(b)
		h *= prime64
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return uint16(h & ((uint64(1) << nbits) - 1))
}

// surfRealSuffix extracts the next nbits (1..16) of key starting at byte
// offset level, MSB-first, zero-padded past len(key) to preserve byte order.
func surfRealSuffix(key []byte, level int, nbits uint8) uint16 {
	var hi, lo uint8
	if level < len(key) {
		hi = key[level]
	}
	if level+1 < len(key) {
		lo = key[level+1]
	}
	word := (uint16(hi) << 8) | uint16(lo)
	return word >> (16 - nbits)
}

func surfComputeSuffix(key []byte, level int, opt SuRFOptions) uint16 {
	switch opt.SuffixType {
	case SuRFSuffixHash:
		return surfHashSuffix(key, opt.SuffixBits)
	case SuRFSuffixReal:
		return surfRealSuffix(key, level, opt.SuffixBits)
	default:
		return 0
	}
}

type surfBuildEdge struct {
	label    byte
	hasChild bool
	lo, hi   int // key range for internal edges, or leaf key index in lo
	suffix   uint16
}

type surfBuildNode struct {
	isPrefixKey bool
	prefixSuf   uint16
	edges       []surfBuildEdge
}

// BuildSuRFFilterInto encodes sorted keys (deduplicating equal adjacent keys)
// into a canonical, CRC32C-verified SRF1 succinct range filter appended to dst.
func BuildSuRFFilterInto(dst []byte, keys [][]byte, opt SuRFOptions) ([]byte, error) {
	opt, err := normalizeSuRFOptions(opt)
	if err != nil {
		return dst, err
	}
	// Validate ordering and deduplicate adjacent identical keys.
	unique := make([][]byte, 0, len(keys))
	for i, k := range keys {
		if i > 0 {
			cmp := bytes.Compare(keys[i-1], k)
			if cmp > 0 {
				return dst, ErrSuRFUnsorted
			}
			if cmp == 0 {
				continue
			}
		}
		unique = append(unique, k)
	}

	type workItem struct {
		lo, hi int
	}
	var levels [][]surfBuildNode
	var curLevel []workItem
	if len(unique) > 0 {
		curLevel = []workItem{{lo: 0, hi: len(unique)}}
	}

	// Build BFS levels stopping branches as soon as a single key remains.
	for depth := 0; len(curLevel) > 0; depth++ {
		if depth >= surfMaxDepth {
			break
		}
		var nodes []surfBuildNode
		var nextLevel []workItem
		for _, w := range curLevel {
			var node surfBuildNode
			i := w.lo
			if len(unique[i]) == depth {
				node.isPrefixKey = true
				node.prefixSuf = surfComputeSuffix(unique[i], depth, opt)
				i++
			}
			for i < w.hi {
				lbl := unique[i][depth]
				j := i + 1
				for j < w.hi && unique[j][depth] == lbl {
					j++
				}
				if j-i == 1 {
					node.edges = append(node.edges, surfBuildEdge{
						label:    lbl,
						hasChild: false,
						lo:       i,
						hi:       j,
						suffix:   surfComputeSuffix(unique[i], depth+1, opt),
					})
				} else {
					node.edges = append(node.edges, surfBuildEdge{
						label:    lbl,
						hasChild: true,
						lo:       i,
						hi:       j,
					})
					nextLevel = append(nextLevel, workItem{lo: i, hi: j})
				}
				i = j
			}
			nodes = append(nodes, node)
		}
		levels = append(levels, nodes)
		curLevel = nextLevel
	}

	// Pick LOUDS-Dense / LOUDS-Sparse level cutoff using SIGMOD 2018 ratio rule.
	denseLevels := 0
	var denseNodes uint32
	for _, lv := range levels {
		edgeCount := 0
		for _, n := range lv {
			edgeCount += len(n.edges)
		}
		denseBits := uint64(len(lv)) * 513
		sparseBits := uint64(edgeCount) * 10
		if denseBits <= sparseBits*uint64(opt.SparseDenseRatio) {
			denseLevels++
			denseNodes += uint32(len(lv))
		} else {
			break
		}
	}

	var sparseNodes, sparseEdges uint32
	for li := denseLevels; li < len(levels); li++ {
		sparseNodes += uint32(len(levels[li]))
		for _, n := range levels[li] {
			sparseEdges += uint32(len(n.edges))
		}
	}

	// Encode LOUDS-Dense bitvectors.
	dLabelBits := denseNodes * 256
	dLabels := make([]byte, surfBitmapBytes(dLabelBits))
	dChild := make([]byte, surfBitmapBytes(dLabelBits))
	dPrefix := make([]byte, surfBitmapBytes(denseNodes))
	var dPrefixSufs, dEdgeSufs []uint16
	var denseInternal uint32
	nodeIdx := uint32(0)
	for li := 0; li < denseLevels; li++ {
		for _, n := range levels[li] {
			if n.isPrefixKey {
				setBit(dPrefix, int(nodeIdx))
				dPrefixSufs = append(dPrefixSufs, n.prefixSuf)
			}
			base := int(nodeIdx) * 256
			for _, e := range n.edges {
				pos := base + int(e.label)
				setBit(dLabels, pos)
				if e.hasChild {
					setBit(dChild, pos)
					denseInternal++
				} else {
					dEdgeSufs = append(dEdgeSufs, e.suffix)
				}
			}
			nodeIdx++
		}
	}
	densePrefixLeaves := uint32(len(dPrefixSufs))
	denseLeaves := densePrefixLeaves + uint32(len(dEdgeSufs))

	// Encode LOUDS-Sparse arrays.
	sLabels := make([]byte, 0, sparseEdges)
	sLOUDS := make([]byte, surfBitmapBytes(sparseEdges))
	sChild := make([]byte, surfBitmapBytes(sparseEdges))
	sPrefix := make([]byte, surfBitmapBytes(sparseNodes))
	var sPrefixSufs, sEdgeSufs []uint16
	var sNodeIdx uint32
	var edgePos uint32
	for li := denseLevels; li < len(levels); li++ {
		for _, n := range levels[li] {
			if n.isPrefixKey {
				setBit(sPrefix, int(sNodeIdx))
				sPrefixSufs = append(sPrefixSufs, n.prefixSuf)
			}
			for ei, e := range n.edges {
				sLabels = append(sLabels, e.label)
				if ei == 0 {
					setBit(sLOUDS, int(edgePos))
				}
				if e.hasChild {
					setBit(sChild, int(edgePos))
				} else {
					sEdgeSufs = append(sEdgeSufs, e.suffix)
				}
				edgePos++
			}
			sNodeIdx++
		}
	}
	sparsePrefixLeaves := uint32(len(sPrefixSufs))
	totalLeaves := denseLeaves + sparsePrefixLeaves + uint32(len(sEdgeSufs))

	// Sparse internal child base: root is sparse node 0 if denseLevels==0,
	// otherwise dense-to-sparse internal edges populate sparse nodes 0..k-1.
	sparseChildBase := uint32(0)
	if denseLevels == 0 {
		if sparseNodes > 0 {
			sparseChildBase = 1
		}
	} else {
		sparseChildBase = denseInternal - (denseNodes - 1)
	}

	// Build rank1 superblock directories (prefix sum every 512 bits).
	dLabelsRank := buildRankDir(dLabels, dLabelBits)
	dChildRank := buildRankDir(dChild, dLabelBits)
	dPrefixRank := buildRankDir(dPrefix, denseNodes)
	sLOUDSRank := buildRankDir(sLOUDS, sparseEdges)
	sChildRank := buildRankDir(sChild, sparseEdges)
	sPrefixRank := buildRankDir(sPrefix, sparseNodes)
	sLOUDSStart := buildSelectDir(sLOUDS, sparseEdges, sparseNodes)

	// Pack suffixes in canonical leaf order.
	sufBytes := make([]byte, surfSuffixBytes(totalLeaves, opt.SuffixBits))
	if opt.SuffixBits > 0 {
		li := 0
		for _, s := range dPrefixSufs {
			packSuRFSuffix(sufBytes, li, opt.SuffixBits, s)
			li++
		}
		for _, s := range dEdgeSufs {
			packSuRFSuffix(sufBytes, li, opt.SuffixBits, s)
			li++
		}
		for _, s := range sPrefixSufs {
			packSuRFSuffix(sufBytes, li, opt.SuffixBits, s)
			li++
		}
		for _, s := range sEdgeSufs {
			packSuRFSuffix(sufBytes, li, opt.SuffixBits, s)
			li++
		}
	}

	payloadLen := len(dLabels) + len(dLabelsRank) + len(dChild) + len(dChildRank) +
		len(dPrefix) + len(dPrefixRank) +
		len(sLabels) + len(sLOUDS) + len(sLOUDSRank) + len(sLOUDSStart) +
		len(sChild) + len(sChildRank) + len(sPrefix) + len(sPrefixRank) +
		len(sufBytes)

	total := surfHeaderLen + payloadLen + surfCRCLen
	if total > surfMaxFileBytes {
		return dst, fmt.Errorf("%w: encoded size %d exceeds limit", ErrSuRFCorrupt, total)
	}

	start := len(dst)
	var hdr [surfHeaderLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = surfMagic0, surfMagic1, surfMagic2, surfMagic3
	hdr[4] = surfVer
	hdr[5] = byte(opt.SuffixType)
	hdr[6] = opt.SuffixBits
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(unique)))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(denseLevels))
	binary.LittleEndian.PutUint32(hdr[16:20], denseNodes)
	binary.LittleEndian.PutUint32(hdr[20:24], sparseNodes)
	binary.LittleEndian.PutUint32(hdr[24:28], sparseEdges)
	binary.LittleEndian.PutUint32(hdr[28:32], densePrefixLeaves)
	binary.LittleEndian.PutUint32(hdr[32:36], denseLeaves)
	binary.LittleEndian.PutUint32(hdr[36:40], sparsePrefixLeaves)
	binary.LittleEndian.PutUint32(hdr[40:44], totalLeaves)
	binary.LittleEndian.PutUint32(hdr[44:48], sparseChildBase)

	dst = append(dst, hdr[:]...)
	dst = append(dst, dLabels...)
	dst = append(dst, dLabelsRank...)
	dst = append(dst, dChild...)
	dst = append(dst, dChildRank...)
	dst = append(dst, dPrefix...)
	dst = append(dst, dPrefixRank...)
	dst = append(dst, sLabels...)
	dst = append(dst, sLOUDS...)
	dst = append(dst, sLOUDSRank...)
	dst = append(dst, sLOUDSStart...)
	dst = append(dst, sChild...)
	dst = append(dst, sChildRank...)
	dst = append(dst, sPrefix...)
	dst = append(dst, sPrefixRank...)
	dst = append(dst, sufBytes...)

	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenSuRFFilterInto validates raw fail-closed (magic, version, suffix config,
// exact byte length, Castagnoli CRC32C, and structural invariants) and populates
// a zero-copy view in dst with zero heap allocations.
func OpenSuRFFilterInto(raw []byte, dst *SuRFFilterView) error {
	if dst == nil || len(raw) < surfHeaderLen+surfCRCLen || len(raw) > surfMaxFileBytes {
		return ErrSuRFCorrupt
	}
	if raw[0] != surfMagic0 || raw[1] != surfMagic1 || raw[2] != surfMagic2 || raw[3] != surfMagic3 {
		return ErrSuRFCorrupt
	}
	if raw[4] != surfVer || raw[7] != 0 {
		return ErrSuRFCorrupt
	}
	st := SuRFSuffixType(raw[5])
	sb := raw[6]
	if _, err := normalizeSuRFOptions(SuRFOptions{SuffixType: st, SuffixBits: sb}); err != nil {
		return ErrSuRFCorrupt
	}
	keyCount := binary.LittleEndian.Uint32(raw[8:12])
	denseLevels := binary.LittleEndian.Uint32(raw[12:16])
	denseNodes := binary.LittleEndian.Uint32(raw[16:20])
	sparseNodes := binary.LittleEndian.Uint32(raw[20:24])
	sparseEdges := binary.LittleEndian.Uint32(raw[24:28])
	densePrefixLeaves := binary.LittleEndian.Uint32(raw[28:32])
	denseLeaves := binary.LittleEndian.Uint32(raw[32:36])
	sparsePrefixLeaves := binary.LittleEndian.Uint32(raw[36:40])
	totalLeaves := binary.LittleEndian.Uint32(raw[40:44])
	sparseChildBase := binary.LittleEndian.Uint32(raw[44:48])

	if densePrefixLeaves > denseLeaves || denseLeaves > totalLeaves ||
		sparsePrefixLeaves > totalLeaves-denseLeaves ||
		(denseNodes > 0 && denseLevels == 0) ||
		(denseLevels > 0 && denseNodes == 0) {
		return ErrSuRFCorrupt
	}
	if sparseChildBase > sparseNodes {
		return ErrSuRFCorrupt
	}
	if uint64(denseNodes) > uint64(^uint32(0))/256 {
		return ErrSuRFCorrupt
	}

	dLabelBits := denseNodes * 256
	dLabelsLen := surfBitmapBytes(dLabelBits)
	dLabelsRankLen := surfRankWords(dLabelBits) * 4
	dChildLen := surfBitmapBytes(dLabelBits)
	dChildRankLen := surfRankWords(dLabelBits) * 4
	dPrefixLen := surfBitmapBytes(denseNodes)
	dPrefixRankLen := surfRankWords(denseNodes) * 4

	sLabelsLen := int(sparseEdges)
	sLOUDSLen := surfBitmapBytes(sparseEdges)
	sLOUDSRankLen := surfRankWords(sparseEdges) * 4
	sLOUDSStartLen := surfSelectSamples(sparseNodes) * 4
	sChildLen := surfBitmapBytes(sparseEdges)
	sChildRankLen := surfRankWords(sparseEdges) * 4
	sPrefixLen := surfBitmapBytes(sparseNodes)
	sPrefixRankLen := surfRankWords(sparseNodes) * 4
	sufLen := surfSuffixBytes(totalLeaves, sb)

	expected := uint64(surfHeaderLen) +
		uint64(dLabelsLen+dLabelsRankLen+dChildLen+dChildRankLen+dPrefixLen+dPrefixRankLen) +
		uint64(sLabelsLen+sLOUDSLen+sLOUDSRankLen+sLOUDSStartLen+sChildLen+sChildRankLen+sPrefixLen+sPrefixRankLen) +
		uint64(sufLen) + uint64(surfCRCLen)
	if expected != uint64(len(raw)) {
		return ErrSuRFCorrupt
	}

	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-surfCRCLen:])
	if PageChecksum(raw[:len(raw)-surfCRCLen]) != wantCRC {
		return ErrSuRFCorrupt
	}

	pos := surfHeaderLen
	take := func(n int) []byte {
		s := raw[pos : pos+n]
		pos += n
		return s
	}

	v := SuRFFilterView{
		raw:               raw,
		suffixType:        st,
		suffixBits:        sb,
		keyCount:          keyCount,
		denseLevels:       denseLevels,
		denseNodes:        denseNodes,
		sparseNodes:       sparseNodes,
		sparseEdges:       sparseEdges,
		densePrefixLeaves: densePrefixLeaves,
		denseLeaves:       denseLeaves,
		sparsePrefixLeave: sparsePrefixLeaves,
		totalLeaves:       totalLeaves,
		sparseChildBase:   sparseChildBase,
		dLabels:           take(dLabelsLen),
		dLabelsRank:       take(dLabelsRankLen),
		dChild:            take(dChildLen),
		dChildRank:        take(dChildRankLen),
		dPrefix:           take(dPrefixLen),
		dPrefixRank:       take(dPrefixRankLen),
		sLabels:           take(sLabelsLen),
		sLOUDS:            take(sLOUDSLen),
		sLOUDSRank:        take(sLOUDSRankLen),
		sLOUDSStart:       take(sLOUDSStartLen),
		sChild:            take(sChildLen),
		sChildRank:        take(sChildRankLen),
		sPrefix:           take(sPrefixLen),
		sPrefixRank:       take(sPrefixRankLen),
		suffixes:          take(sufLen),
		verified:          true,
	}
	if sparseEdges > 0 && countAllBits(v.sLOUDS, sparseEdges) != sparseNodes {
		return ErrSuRFCorrupt
	}
	if countAllBits(v.dPrefix, denseNodes) != densePrefixLeaves {
		return ErrSuRFCorrupt
	}
	if countAllBits(v.sPrefix, sparseNodes) != sparsePrefixLeaves {
		return ErrSuRFCorrupt
	}
	*dst = v
	return nil
}

func setBit(bm []byte, pos int) {
	bm[pos>>3] |= 1 << (uint(pos) & 7)
}

func getBit(bm []byte, pos int) bool {
	return (bm[pos>>3] & (1 << (uint(pos) & 7))) != 0
}

func countAllBits(bm []byte, bitCount uint32) uint32 {
	if bitCount == 0 {
		return 0
	}
	return rank1Before(bm, nil, int(bitCount))
}

func buildRankDir(bm []byte, bitCount uint32) []byte {
	words := surfRankWords(bitCount)
	if words == 0 {
		return nil
	}
	dir := make([]byte, words*4)
	var total uint32
	for blk := 0; blk < words; blk++ {
		binary.LittleEndian.PutUint32(dir[blk*4:], total)
		bitStart := blk * surfRankBlockBits
		byteStart := bitStart >> 3
		byteEnd := byteStart + surfRankBlockBits/8
		if byteEnd > len(bm) {
			byteEnd = len(bm)
		}
		for i := byteStart; i < byteEnd; {
			if i+8 <= byteEnd {
				total += uint32(bits.OnesCount64(binary.LittleEndian.Uint64(bm[i:])))
				i += 8
			} else {
				total += uint32(bits.OnesCount8(bm[i]))
				i++
			}
		}
	}
	return dir
}

func buildSelectDir(bm []byte, bitCount, setBits uint32) []byte {
	samples := surfSelectSamples(setBits)
	if samples == 0 {
		return nil
	}
	dir := make([]byte, samples*4)
	var seen uint32
	nextSample := uint32(0)
	for byteIdx := 0; byteIdx < len(bm); byteIdx++ {
		b := bm[byteIdx]
		if b == 0 {
			continue
		}
		for b != 0 {
			tz := bits.TrailingZeros8(b)
			bitPos := uint32(byteIdx*8 + tz)
			if bitPos >= bitCount {
				return dir
			}
			if seen%surfSelectSampleSet == 0 && int(nextSample) < samples {
				binary.LittleEndian.PutUint32(dir[nextSample*4:], bitPos)
				nextSample++
			}
			seen++
			b &= b - 1
		}
	}
	return dir
}

func packSuRFSuffix(dst []byte, leafIdx int, nbits uint8, val uint16) {
	bitOff := uint64(leafIdx) * uint64(nbits)
	mask := (uint16(1) << nbits) - 1
	val &= mask
	for b := uint8(0); b < nbits; b++ {
		if (val>>b)&1 != 0 {
			pos := int(bitOff + uint64(b))
			dst[pos>>3] |= 1 << (uint(pos) & 7)
		}
	}
}

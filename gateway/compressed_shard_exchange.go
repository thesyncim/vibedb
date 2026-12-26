package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	// CompressedShardFrameHeaderSize is the fixed byte size of a VCSE wire header.
	CompressedShardFrameHeaderSize = 32
	// CompressedShardFrameVersion is the current VCSE wire framing version.
	CompressedShardFrameVersion uint8 = 1
	// MaxCompressedShardFrameBytes is the fail-closed upper bound on a single
	// compressed shard payload carried inside a VCSE frame (64 MiB).
	MaxCompressedShardFrameBytes = 64 << 20
)

var (
	// CompressedShardFrameMagic identifies a VCSE compressed shard exchange frame.
	CompressedShardFrameMagic = [4]byte{'V', 'C', 'S', 'E'}

	// ErrCompressedShardFrameCorrupt reports a truncated frame, non-zero reserved/flag
	// field, length mismatch, or row-count mismatch.
	ErrCompressedShardFrameCorrupt = errors.New("gateway: corrupt compressed shard frame")
	// ErrCompressedShardFrameBadMagic reports an unexpected frame magic prefix.
	ErrCompressedShardFrameBadMagic = errors.New("gateway: invalid compressed shard frame magic")
	// ErrCompressedShardFrameBadVersion reports an unsupported VCSE frame version.
	ErrCompressedShardFrameBadVersion = errors.New("gateway: unsupported compressed shard frame version")
	// ErrCompressedShardFrameBadCRC reports a Castagnoli CRC-32C checksum mismatch.
	ErrCompressedShardFrameBadCRC = errors.New("gateway: compressed shard frame CRC32C mismatch")
	// ErrCompressedShardFrameTooLarge reports a payload exceeding MaxCompressedShardFrameBytes.
	ErrCompressedShardFrameTooLarge = errors.New("gateway: compressed shard frame exceeds max size")
	// ErrCompressedShardExchangeFallback reports that a stripe encoding is not eligible
	// for zero-decompression execution and must fall back to the row path.
	ErrCompressedShardExchangeFallback = errors.New("gateway: compressed shard exchange requires fallback")
)

// CompressedShardFrame is a validated, zero-copy view over a framed VCSB stripe
// received from a remote shard or node. Stripe aliases the caller's frame buffer.
type CompressedShardFrame struct {
	ShardID uint32
	Epoch   uint64
	NumCols int
	NumRows int
	Stripe  []byte
}

// ShardJoinPair records a single matching row pair across two compressed shards.
// Flat scalar struct with zero Go pointers (GC-invisible).
type ShardJoinPair struct {
	BuildShardID uint32
	ProbeShardID uint32
	BuildRow     uint32
	ProbeRow     uint32
}

// ShardJoinStats summarizes a cross-shard zero-decompression equi-JOIN execution.
type ShardJoinStats struct {
	MatchedDictCodes int
	TotalPairs       int
	ShardsJoined     int
	ShardsSkipped    int
	WireBytes        int64
}

// CompressedShardExchangeScratch holds reusable, caller-owned buffers so warm
// cross-shard join and partial-aggregate merges allocate 0 B/op, 0 allocs/op.
// Not safe for concurrent use by multiple goroutines.
type CompressedShardExchangeScratch struct {
	opScratch    columnbatch.CompressedOpScratch
	codeMap      columnbatch.EncodedDictCodeMap
	pairs        []columnbatch.JoinPair
	seenProbe    []uint64
	antiAlive    []uint64
	antiRows     []uint32
	tbPart       columnbatch.TimeBucketDictResult
	mergeTab     []uint32
	groupTab     []uint32
	groupMap     []uint32
	groupHash    []uint64
	shardResults []columnbatch.TimeBucketDictResult
}

func computeVCSECRC(headerNoCRC, payload []byte) uint32 {
	h := crc32.Update(0, crc32c.Table, headerNoCRC[:28])
	return crc32.Update(h, crc32c.Table, payload)
}

// EncodeCompressedShardFrame wraps a validated VCSB stripe in a 32-byte VCSE
// wire envelope protected by Castagnoli CRC-32C. Zero JSON, zero row decoding,
// and zero allocations when cap(dst) >= CompressedShardFrameHeaderSize + len(stripe).
func EncodeCompressedShardFrame(dst []byte, shardID uint32, epoch uint64, stripe []byte) ([]byte, error) {
	if len(stripe) > MaxCompressedShardFrameBytes {
		return dst[:0], ErrCompressedShardFrameTooLarge
	}
	_, numRows, err := columnbatch.ValidateWideStripe(stripe)
	if err != nil {
		return dst[:0], err
	}
	total := CompressedShardFrameHeaderSize + len(stripe)
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}
	copy(dst[0:4], CompressedShardFrameMagic[:])
	dst[4] = CompressedShardFrameVersion
	dst[5] = 0
	binary.LittleEndian.PutUint16(dst[6:8], 0)
	binary.LittleEndian.PutUint32(dst[8:12], shardID)
	binary.LittleEndian.PutUint64(dst[12:20], epoch)
	binary.LittleEndian.PutUint32(dst[20:24], uint32(numRows))
	binary.LittleEndian.PutUint32(dst[24:28], uint32(len(stripe)))
	copy(dst[CompressedShardFrameHeaderSize:], stripe)
	crc := computeVCSECRC(dst[:28], dst[CompressedShardFrameHeaderSize:])
	binary.LittleEndian.PutUint32(dst[28:32], crc)
	return dst, nil
}

// DecodeCompressedShardFrame validates the VCSE envelope, verifies Castagnoli
// CRC-32C, validates the inner VCSB stripe fail-closed, and returns a zero-copy
// CompressedShardFrame aliasing frame.
func DecodeCompressedShardFrame(frame []byte) (CompressedShardFrame, error) {
	if len(frame) < CompressedShardFrameHeaderSize {
		return CompressedShardFrame{}, ErrCompressedShardFrameCorrupt
	}
	if frame[0] != CompressedShardFrameMagic[0] ||
		frame[1] != CompressedShardFrameMagic[1] ||
		frame[2] != CompressedShardFrameMagic[2] ||
		frame[3] != CompressedShardFrameMagic[3] {
		return CompressedShardFrame{}, ErrCompressedShardFrameBadMagic
	}
	if frame[4] != CompressedShardFrameVersion {
		return CompressedShardFrame{}, ErrCompressedShardFrameBadVersion
	}
	if frame[5] != 0 || binary.LittleEndian.Uint16(frame[6:8]) != 0 {
		return CompressedShardFrame{}, ErrCompressedShardFrameCorrupt
	}
	shardID := binary.LittleEndian.Uint32(frame[8:12])
	epoch := binary.LittleEndian.Uint64(frame[12:20])
	rowCount := binary.LittleEndian.Uint32(frame[20:24])
	payloadLen := binary.LittleEndian.Uint32(frame[24:28])
	wantCRC := binary.LittleEndian.Uint32(frame[28:32])

	if payloadLen > MaxCompressedShardFrameBytes {
		return CompressedShardFrame{}, ErrCompressedShardFrameTooLarge
	}
	if uint64(len(frame)) != uint64(CompressedShardFrameHeaderSize)+uint64(payloadLen) {
		return CompressedShardFrame{}, ErrCompressedShardFrameCorrupt
	}
	payload := frame[CompressedShardFrameHeaderSize:]
	if gotCRC := computeVCSECRC(frame[:28], payload); gotCRC != wantCRC {
		return CompressedShardFrame{}, ErrCompressedShardFrameBadCRC
	}
	numCols, numRows, err := columnbatch.ValidateWideStripe(payload)
	if err != nil {
		return CompressedShardFrame{}, err
	}
	if uint32(numRows) != rowCount {
		return CompressedShardFrame{}, ErrCompressedShardFrameCorrupt
	}
	return CompressedShardFrame{
		ShardID: shardID,
		Epoch:   epoch,
		NumCols: numCols,
		NumRows: numRows,
		Stripe:  payload,
	}, nil
}

// MergeShardDictEquiJoin joins compressed VCSB build and probe stripes from
// different shards/nodes directly via CanonicalHash64-anchored EncDict / EncRLE /
// EncConst code maps — zero string decoding and zero row-level hashing.
//
// When cap(dst) holds the output pairs and sc is reused across calls, warm
// execution performs 0 B/op, 0 allocs/op.
func MergeShardDictEquiJoin(
	buildFrames []CompressedShardFrame, buildCol int,
	probeFrames []CompressedShardFrame, probeCol int,
	mode columnbatch.JoinMode,
	dst []ShardJoinPair,
	sc *CompressedShardExchangeScratch,
) ([]ShardJoinPair, ShardJoinStats, error) {
	dst = dst[:0]
	var stats ShardJoinStats
	if sc == nil {
		sc = &CompressedShardExchangeScratch{}
	}
	for i := range buildFrames {
		stats.WireBytes += int64(CompressedShardFrameHeaderSize + len(buildFrames[i].Stripe))
	}
	for i := range probeFrames {
		stats.WireBytes += int64(CompressedShardFrameHeaderSize + len(probeFrames[i].Stripe))
	}
	if len(buildFrames) == 0 || len(probeFrames) == 0 {
		if mode == columnbatch.JoinAnti {
			return dst, stats, ErrCompressedShardExchangeFallback
		}
		return dst, stats, nil
	}

	switch mode {
	case columnbatch.JoinInner:
		for bi := range buildFrames {
			bf := &buildFrames[bi]
			for pi := range probeFrames {
				pf := &probeFrames[pi]
				ok, err := columnbatch.BuildEncodedDictCodeMap(
					bf.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.MatchedDictCodes += sc.codeMap.MatchedCount
				if sc.codeMap.MatchedCount == 0 {
					stats.ShardsSkipped++
					continue
				}
				sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
					bf.Stripe, buildCol, pf.Stripe, probeCol,
					columnbatch.JoinInner, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.ShardsJoined++
				for _, p := range sc.pairs {
					dst = append(dst, ShardJoinPair{
						BuildShardID: bf.ShardID,
						ProbeShardID: pf.ShardID,
						BuildRow:     p.BuildRow,
						ProbeRow:     p.ProbeRow,
					})
				}
			}
		}

	case columnbatch.JoinSemi:
		for pi := range probeFrames {
			pf := &probeFrames[pi]
			if len(buildFrames) == 1 {
				bf := &buildFrames[0]
				ok, err := columnbatch.BuildEncodedDictCodeMap(
					bf.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.MatchedDictCodes += sc.codeMap.MatchedCount
				if sc.codeMap.MatchedCount == 0 {
					stats.ShardsSkipped++
					continue
				}
				sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
					bf.Stripe, buildCol, pf.Stripe, probeCol,
					columnbatch.JoinSemi, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.ShardsJoined++
				for _, p := range sc.pairs {
					dst = append(dst, ShardJoinPair{
						BuildShardID: bf.ShardID,
						ProbeShardID: pf.ShardID,
						ProbeRow:     p.ProbeRow,
					})
				}
				continue
			}

			words := columnbatch.NullWords(pf.NumRows)
			sc.seenProbe = ensureClearedU64(sc.seenProbe, words)
			joinedAny := false
			for bi := range buildFrames {
				bf := &buildFrames[bi]
				ok, err := columnbatch.BuildEncodedDictCodeMap(
					bf.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.MatchedDictCodes += sc.codeMap.MatchedCount
				if sc.codeMap.MatchedCount == 0 {
					stats.ShardsSkipped++
					continue
				}
				sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
					bf.Stripe, buildCol, pf.Stripe, probeCol,
					columnbatch.JoinSemi, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				joinedAny = true
				for _, p := range sc.pairs {
					w := p.ProbeRow >> 6
					bit := uint64(1) << (p.ProbeRow & 63)
					if sc.seenProbe[w]&bit == 0 {
						sc.seenProbe[w] |= bit
						dst = append(dst, ShardJoinPair{
							BuildShardID: bf.ShardID,
							ProbeShardID: pf.ShardID,
							ProbeRow:     p.ProbeRow,
						})
					}
				}
			}
			if joinedAny {
				stats.ShardsJoined++
			}
		}

	case columnbatch.JoinAnti:
		for pi := range probeFrames {
			pf := &probeFrames[pi]
			if len(buildFrames) == 1 {
				bf := &buildFrames[0]
				ok, err := columnbatch.BuildEncodedDictCodeMap(
					bf.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.MatchedDictCodes += sc.codeMap.MatchedCount
				sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
					bf.Stripe, buildCol, pf.Stripe, probeCol,
					columnbatch.JoinAnti, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.ShardsJoined++
				for _, p := range sc.pairs {
					dst = append(dst, ShardJoinPair{
						ProbeShardID: pf.ShardID,
						ProbeRow:     p.ProbeRow,
					})
				}
				continue
			}

			// Multi-build Anti: start with non-NULL unmatched rows from buildFrames[0],
			// then subtract Semi hits from subsequent build shards. Exact NULL semantics.
			words := columnbatch.NullWords(pf.NumRows)
			sc.antiAlive = ensureClearedU64(sc.antiAlive, words)
			sc.antiRows = sc.antiRows[:0]
			bf0 := &buildFrames[0]
			ok, err := columnbatch.BuildEncodedDictCodeMap(
				bf0.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
			)
			if err != nil {
				return dst, stats, err
			}
			if !ok {
				return dst, stats, ErrCompressedShardExchangeFallback
			}
			stats.MatchedDictCodes += sc.codeMap.MatchedCount
			sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
				bf0.Stripe, buildCol, pf.Stripe, probeCol,
				columnbatch.JoinAnti, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
			)
			if err != nil {
				return dst, stats, err
			}
			if !ok {
				return dst, stats, ErrCompressedShardExchangeFallback
			}
			for _, p := range sc.pairs {
				sc.antiRows = append(sc.antiRows, p.ProbeRow)
				sc.antiAlive[p.ProbeRow>>6] |= uint64(1) << (p.ProbeRow & 63)
			}
			for bi := 1; bi < len(buildFrames); bi++ {
				bf := &buildFrames[bi]
				ok, err := columnbatch.BuildEncodedDictCodeMap(
					bf.Stripe, buildCol, pf.Stripe, probeCol, &sc.codeMap, &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				stats.MatchedDictCodes += sc.codeMap.MatchedCount
				if sc.codeMap.MatchedCount == 0 {
					stats.ShardsSkipped++
					continue
				}
				sc.pairs, ok, err = columnbatch.JoinEncodedDictStripes(
					bf.Stripe, buildCol, pf.Stripe, probeCol,
					columnbatch.JoinSemi, &sc.codeMap, sc.pairs[:0], &sc.opScratch,
				)
				if err != nil {
					return dst, stats, err
				}
				if !ok {
					return dst, stats, ErrCompressedShardExchangeFallback
				}
				for _, p := range sc.pairs {
					sc.antiAlive[p.ProbeRow>>6] &^= uint64(1) << (p.ProbeRow & 63)
				}
			}
			stats.ShardsJoined++
			for _, pr := range sc.antiRows {
				if sc.antiAlive[pr>>6]&(uint64(1)<<(pr&63)) != 0 {
					dst = append(dst, ShardJoinPair{
						ProbeShardID: pf.ShardID,
						ProbeRow:     pr,
					})
				}
			}
		}

	default:
		return dst, stats, ErrCompressedShardExchangeFallback
	}

	stats.TotalPairs = len(dst)
	return dst, stats, nil
}

// MergeShardTimeBucketAgg merges partial TimeBucketDictResult outputs produced
// by AggregateEncodedTimeBucketDict across N shards into dst. Group dictionary
// keys are canonicalized via CanonicalHash64 / CanonicalHash64Int64 with exact
// equality verification (zero false positives) and zero heap allocations warm.
func MergeShardTimeBucketAgg(
	partials []columnbatch.TimeBucketDictResult,
	aggSpecs []columnbatch.TimeBucketAggSpec,
	dst *columnbatch.TimeBucketDictResult,
	sc *CompressedShardExchangeScratch,
) error {
	if dst == nil {
		return columnbatch.ErrInvalidBatch
	}
	if sc == nil {
		sc = &CompressedShardExchangeScratch{}
	}
	nSpecs := len(aggSpecs)
	resetTimeBucketDictResult(dst)
	if len(sc.mergeTab) > 0 {
		clear(sc.mergeTab)
	}
	if len(sc.groupTab) > 0 {
		clear(sc.groupTab)
	}

	hasGroupSet := false
	for pi := range partials {
		part := &partials[pi]
		if len(part.Keys) == 0 {
			continue
		}
		if len(part.Aggs) != len(part.Keys)*nSpecs {
			return columnbatch.ErrInvalidBatch
		}
		if !hasGroupSet {
			dst.HasGroupCol = part.HasGroupCol
			dst.GroupType = part.GroupType
			dst.GroupScale = part.GroupScale
			hasGroupSet = true
		} else if dst.HasGroupCol != part.HasGroupCol || (dst.HasGroupCol && (dst.GroupType != part.GroupType || dst.GroupScale != part.GroupScale)) {
			return ErrCompressedShardExchangeFallback
		}

		var nGroups int
		if part.HasGroupCol {
			if part.GroupType == columnbatch.TypeBytes {
				nGroups = len(part.GroupBytesOff)
				if len(part.GroupBytesLen) != nGroups {
					return columnbatch.ErrInvalidBatch
				}
			} else {
				nGroups = len(part.GroupI64)
			}
			sc.groupMap = ensureU32(sc.groupMap, nGroups)
			for g := 0; g < nGroups; g++ {
				if part.GroupType == columnbatch.TypeBytes {
					off := part.GroupBytesOff[g]
					ln := part.GroupBytesLen[g]
					if uint64(off)+uint64(ln) > uint64(len(part.GroupArena)) {
						return columnbatch.ErrInvalidBatch
					}
					val := part.GroupArena[off : off+ln]
					sc.groupMap[g] = internMergedBytesGroup(dst, sc, val)
				} else {
					sc.groupMap[g] = internMergedI64Group(dst, sc, part.GroupI64[g])
				}
			}
		}

		for ki := range part.Keys {
			k := part.Keys[ki]
			var mergedGCode uint32
			if part.HasGroupCol && !k.GroupNull {
				if int(k.GroupCode) >= nGroups {
					return columnbatch.ErrInvalidBatch
				}
				mergedGCode = sc.groupMap[k.GroupCode]
			}
			slot := findOrInsertMergedTBKey(dst, sc, k.Bucket, k.BucketNull, mergedGCode, k.GroupNull, nSpecs)
			dstAggs := dst.Aggs[slot*nSpecs : (slot+1)*nSpecs]
			srcAggs := part.Aggs[ki*nSpecs : (ki+1)*nSpecs]
			for ai := 0; ai < nSpecs; ai++ {
				if err := mergeTimeBucketAggState(&dstAggs[ai], &srcAggs[ai], aggSpecs[ai].Op); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// AggregateAndMergeShardTimeBucketFrames runs AggregateEncodedTimeBucketDict on
// every compressed VCSB shard frame and merges all partial outputs directly into
// dst with 0 B/op, 0 allocs/op warm when sc and dst are reused.
func AggregateAndMergeShardTimeBucketFrames(
	frames []CompressedShardFrame,
	tsCol int,
	bucketWidth int64,
	multiplyBack bool,
	groupCol int,
	aggSpecs []columnbatch.TimeBucketAggSpec,
	dst *columnbatch.TimeBucketDictResult,
	sc *CompressedShardExchangeScratch,
) error {
	if dst == nil {
		return columnbatch.ErrInvalidBatch
	}
	if sc == nil {
		sc = &CompressedShardExchangeScratch{}
	}
	if cap(sc.shardResults) < len(frames) {
		grown := make([]columnbatch.TimeBucketDictResult, len(frames))
		copy(grown, sc.shardResults)
		sc.shardResults = grown
	} else {
		sc.shardResults = sc.shardResults[:len(frames)]
	}
	for i := range frames {
		ok, err := columnbatch.AggregateEncodedTimeBucketDict(
			frames[i].Stripe, tsCol, bucketWidth, multiplyBack, groupCol,
			aggSpecs, nil, false, &sc.shardResults[i], &sc.opScratch,
		)
		if err != nil {
			return err
		}
		if !ok {
			return ErrCompressedShardExchangeFallback
		}
	}
	return MergeShardTimeBucketAgg(sc.shardResults, aggSpecs, dst, sc)
}

func resetTimeBucketDictResult(r *columnbatch.TimeBucketDictResult) {
	r.HasGroupCol = false
	r.GroupType = columnbatch.TypeDynamic
	r.GroupScale = 0
	r.Keys = r.Keys[:0]
	r.Aggs = r.Aggs[:0]
	r.GroupBytesOff = r.GroupBytesOff[:0]
	r.GroupBytesLen = r.GroupBytesLen[:0]
	r.GroupArena = r.GroupArena[:0]
	r.GroupI64 = r.GroupI64[:0]
}

func internMergedBytesGroup(
	dst *columnbatch.TimeBucketDictResult,
	sc *CompressedShardExchangeScratch,
	val []byte,
) uint32 {
	n := len(dst.GroupBytesOff)
	if len(sc.groupTab) == 0 {
		sc.groupTab = make([]uint32, 64)
	} else if (n+1)*2 > len(sc.groupTab) {
		newCap := len(sc.groupTab) * 2
		tab := make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := 0; i < n; i++ {
			pos := sc.groupHash[i] & mask
			for tab[pos] != 0 {
				pos = (pos + 1) & mask
			}
			tab[pos] = uint32(i + 1)
		}
		sc.groupTab = tab
	}
	h := columnbatch.CanonicalHash64(val)
	mask := uint64(len(sc.groupTab) - 1)
	pos := h & mask
	for {
		entry := sc.groupTab[pos]
		if entry == 0 {
			code := uint32(n)
			off := uint32(len(dst.GroupArena))
			dst.GroupArena = append(dst.GroupArena, val...)
			dst.GroupBytesOff = append(dst.GroupBytesOff, off)
			dst.GroupBytesLen = append(dst.GroupBytesLen, uint32(len(val)))
			sc.groupHash = appendU64(sc.groupHash, h, n)
			sc.groupTab[pos] = code + 1
			return code
		}
		cand := int(entry - 1)
		if sc.groupHash[cand] == h {
			off := dst.GroupBytesOff[cand]
			ln := dst.GroupBytesLen[cand]
			if bytes.Equal(dst.GroupArena[off:off+ln], val) {
				return uint32(cand)
			}
		}
		pos = (pos + 1) & mask
	}
}

func internMergedI64Group(
	dst *columnbatch.TimeBucketDictResult,
	sc *CompressedShardExchangeScratch,
	val int64,
) uint32 {
	n := len(dst.GroupI64)
	if len(sc.groupTab) == 0 {
		sc.groupTab = make([]uint32, 64)
	} else if (n+1)*2 > len(sc.groupTab) {
		newCap := len(sc.groupTab) * 2
		tab := make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := 0; i < n; i++ {
			pos := sc.groupHash[i] & mask
			for tab[pos] != 0 {
				pos = (pos + 1) & mask
			}
			tab[pos] = uint32(i + 1)
		}
		sc.groupTab = tab
	}
	h := columnbatch.CanonicalHash64Int64(val)
	mask := uint64(len(sc.groupTab) - 1)
	pos := h & mask
	for {
		entry := sc.groupTab[pos]
		if entry == 0 {
			code := uint32(n)
			dst.GroupI64 = append(dst.GroupI64, val)
			sc.groupHash = appendU64(sc.groupHash, h, n)
			sc.groupTab[pos] = code + 1
			return code
		}
		cand := int(entry - 1)
		if sc.groupHash[cand] == h && dst.GroupI64[cand] == val {
			return uint32(cand)
		}
		pos = (pos + 1) & mask
	}
}

func findOrInsertMergedTBKey(
	dst *columnbatch.TimeBucketDictResult,
	sc *CompressedShardExchangeScratch,
	bucket int64, bucketNull bool,
	gCode uint32, gNull bool,
	nSpecs int,
) int {
	n := len(dst.Keys)
	if len(sc.mergeTab) == 0 {
		sc.mergeTab = make([]uint32, 64)
	} else if (n+1)*2 > len(sc.mergeTab) {
		newCap := len(sc.mergeTab) * 2
		tab := make([]uint32, newCap)
		mask := uint64(newCap - 1)
		for i := range dst.Keys {
			k := &dst.Keys[i]
			pos := hashMergedTBKey(k.Bucket, k.BucketNull, k.GroupCode, k.GroupNull) & mask
			for tab[pos] != 0 {
				pos = (pos + 1) & mask
			}
			tab[pos] = uint32(i + 1)
		}
		sc.mergeTab = tab
	}
	mask := uint64(len(sc.mergeTab) - 1)
	pos := hashMergedTBKey(bucket, bucketNull, gCode, gNull) & mask
	for {
		entry := sc.mergeTab[pos]
		if entry == 0 {
			idx := len(dst.Keys)
			dst.Keys = append(dst.Keys, columnbatch.TimeBucketDictKey{
				Bucket:     bucket,
				GroupCode:  gCode,
				BucketNull: bucketNull,
				GroupNull:  gNull,
			})
			base := len(dst.Aggs)
			need := base + nSpecs
			if cap(dst.Aggs) >= need {
				dst.Aggs = dst.Aggs[:need]
				clear(dst.Aggs[base:need])
			} else {
				newCap := max(cap(dst.Aggs)*2, need, 64)
				grown := make([]columnbatch.TimeBucketAggState, need, newCap)
				copy(grown, dst.Aggs)
				dst.Aggs = grown
			}
			sc.mergeTab[pos] = uint32(idx + 1)
			return idx
		}
		cand := int(entry - 1)
		k := &dst.Keys[cand]
		if k.Bucket == bucket && k.BucketNull == bucketNull && k.GroupCode == gCode && k.GroupNull == gNull {
			return cand
		}
		pos = (pos + 1) & mask
	}
}

func hashMergedTBKey(bucket int64, bucketNull bool, gCode uint32, gNull bool) uint64 {
	var h uint64
	if bucketNull {
		h = 0x9e3779b97f4a7c15
	} else {
		h = uint64(bucket) * 0x9e3779b97f4a7c15
	}
	var g uint64
	if gNull {
		g = 0xbf58476d1ce4e5b9
	} else {
		g = (uint64(gCode) + 1) * 0x517cc1b727220a95
	}
	h ^= g
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func mergeTimeBucketAggState(
	dst, src *columnbatch.TimeBucketAggState,
	op columnbatch.TimeBucketAggOp,
) error {
	if src.Overflow {
		dst.Overflow = true
		return ErrCompressedShardExchangeFallback
	}
	if op == columnbatch.TimeBucketAggCountStar || op == columnbatch.TimeBucketAggCountCol {
		dst.Count += src.Count
		return nil
	}
	if src.Count == 0 && !src.HasExtreme {
		return nil
	}
	if dst.Count == 0 && !dst.HasExtreme {
		dst.ColType = src.ColType
		dst.Scale = src.Scale
	} else if src.ColType == columnbatch.TypeDecimal && dst.ColType == columnbatch.TypeDecimal && dst.Scale != src.Scale {
		return ErrCompressedShardExchangeFallback
	}
	switch src.ColType {
	case columnbatch.TypeFloat64:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			dst.SumF64 += src.SumF64
			dst.Count += src.Count
		case columnbatch.TimeBucketAggMin:
			if src.HasExtreme {
				if !dst.HasExtreme || src.MinF64 < dst.MinF64 {
					dst.MinF64 = src.MinF64
				}
				dst.HasExtreme = true
			}
			dst.Count += src.Count
		case columnbatch.TimeBucketAggMax:
			if src.HasExtreme {
				if !dst.HasExtreme || src.MaxF64 > dst.MaxF64 {
					dst.MaxF64 = src.MaxF64
				}
				dst.HasExtreme = true
			}
			dst.Count += src.Count
		}
	default:
		switch op {
		case columnbatch.TimeBucketAggSum, columnbatch.TimeBucketAggAvg:
			sum := dst.SumI64 + src.SumI64
			if (src.SumI64 > 0 && sum < dst.SumI64) || (src.SumI64 < 0 && sum > dst.SumI64) {
				dst.Overflow = true
				return ErrCompressedShardExchangeFallback
			}
			dst.SumI64 = sum
			dst.Count += src.Count
		case columnbatch.TimeBucketAggMin:
			if src.HasExtreme {
				if !dst.HasExtreme || src.MinI64 < dst.MinI64 {
					dst.MinI64 = src.MinI64
				}
				dst.HasExtreme = true
			}
			dst.Count += src.Count
		case columnbatch.TimeBucketAggMax:
			if src.HasExtreme {
				if !dst.HasExtreme || src.MaxI64 > dst.MaxI64 {
					dst.MaxI64 = src.MaxI64
				}
				dst.HasExtreme = true
			}
			dst.Count += src.Count
		}
	}
	return nil
}

func ensureClearedU64(buf []uint64, n int) []uint64 {
	if cap(buf) < n {
		return make([]uint64, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

func ensureU32(buf []uint32, n int) []uint32 {
	if cap(buf) < n {
		return make([]uint32, n)
	}
	return buf[:n]
}

func appendU64(buf []uint64, v uint64, idx int) []uint64 {
	if idx < len(buf) {
		buf[idx] = v
		return buf
	}
	return append(buf, v)
}

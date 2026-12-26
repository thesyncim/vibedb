package shardservice

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/exprjit"
)

const (
	// PartialAggMagic identifies a PJA1 shard pushdown partial aggregate frame.
	PartialAggMagic = "PJA1"
	// PartialAggVersion is the canonical PJA1 format version.
	PartialAggVersion uint8 = 1

	pjaHeaderLen = 20
	pjaCRCLen    = 4

	pjaFlagUCT1 uint8 = 1 << 0
)

var (
	// ErrPartialAggCorrupt reports a magic, version, flag, CRC32C, or bounds error.
	ErrPartialAggCorrupt = errors.New("shardservice: corrupt PJA1 partial aggregate frame")
	// ErrPartialAggSinkMismatch reports merging frames produced by different sinks.
	ErrPartialAggSinkMismatch = errors.New("shardservice: PJA1 sink mismatch")
	// ErrPartialAggUnsupported reports an unsupported exprjit sink for pushdown.
	ErrPartialAggUnsupported = errors.New("shardservice: unsupported exprjit pushdown sink")
	// ErrPartialAggHashOverflow reports a hash group table overflow on a shard.
	ErrPartialAggHashOverflow = errors.New("shardservice: exprjit hash group overflow")
)

// ShardColumnView borrows shard-local columnar buffers for in-place execution.
type ShardColumnView struct {
	RowCount int
	Cols     [exprjit.MaxCols][]int64
	F64Cols  [exprjit.MaxCols][]float64
	ColNulls [exprjit.MaxCols][]uint64
	Bitset   []uint64
}

// PartialAggStats reports execution metadata for one shard pushdown call.
type PartialAggStats struct {
	Sink       exprjit.SinkKind
	UsedNative bool
	UsedUCT1   bool
	IRBytes    int
	OutBytes   int
	GroupCount int
}

// GroupAgg accumulates COUNT and SUM for a single hash-group key.
type GroupAgg struct {
	Sum   int64
	Count uint64
}

// MergedScalarAgg receives zero-alloc scalar aggregate merges across shards.
type MergedScalarAgg struct {
	Sink   exprjit.SinkKind
	Count  uint64
	SumI64 int64
	MinI64 int64
	MaxI64 int64
	HasMin bool
	init   bool
}

// MergedPartialAgg holds the deterministically merged result of 1..N PJA1 frames.
type MergedPartialAgg struct {
	Sink    exprjit.SinkKind
	Count   uint64
	SumI64  int64
	MinI64  int64
	MaxI64  int64
	HasMin  bool
	Groups  map[int64]GroupAgg
	Bitmask []uint64
}

// ShardExprJITExecutor executes verified portable EJI1 IR frames directly over
// shard columnar views using a bounded exprjit.CodeCache (native ARM64/AMD64
// JIT with portable fallback). Zero background goroutines, zero unsafe, zero
// heap allocations on warm ExecuteIRInto calls.
//
// Not safe for concurrent use without external synchronization.
type ShardExprJITExecutor struct {
	cache  *exprjit.CodeCache
	lastFP uint64
	lastCP *exprjit.CompiledProgram
	hasCP  bool

	irNodes [exprjit.MaxOps]exprjit.Node
	in      exprjit.EvalInput

	hashKeys   []int64
	hashSums   []int64
	hashCounts []uint64
	gKeys      []int64
	gSums      []int64
	gCountsU64 []uint64
	gCountsI64 []int64
	bitmaskBuf []uint64

	uctCols    [3]codec.UnifiedColumn
	uctBuf     []byte
	uctScratch codec.UnifiedTableScratch
	uctDec     codec.UnifiedDecoded
}

// NewShardExprJITExecutor constructs an executor with a bounded code cache and
// preallocated scratch slices (default hash table capacity 4,096 slots).
func NewShardExprJITExecutor(codeCacheBytes int) *ShardExprJITExecutor {
	if codeCacheBytes <= 0 {
		codeCacheBytes = exprjit.DefaultCodeCacheBytes
	}
	const initHashCap = 4096
	return &ShardExprJITExecutor{
		cache:      exprjit.NewCodeCache(codeCacheBytes),
		hashKeys:   make([]int64, initHashCap),
		hashSums:   make([]int64, initHashCap),
		hashCounts: make([]uint64, initHashCap),
		gKeys:      make([]int64, 0, initHashCap),
		gSums:      make([]int64, 0, initHashCap),
		gCountsU64: make([]uint64, 0, initHashCap),
		gCountsI64: make([]int64, 0, initHashCap),
	}
}

// Close releases cached native code handles and closes the CodeCache.
func (e *ShardExprJITExecutor) Close() error {
	if e == nil {
		return nil
	}
	if e.lastCP != nil {
		e.lastCP.Release()
		e.lastCP = nil
		e.hasCP = false
		e.lastFP = 0
	}
	if e.cache != nil {
		return e.cache.Close()
	}
	return nil
}

func growPJA(dst []byte, need int) []byte {
	if cap(dst) < need {
		nd := make([]byte, need, max(cap(dst)*2, need))
		copy(nd, dst)
		return nd
	}
	return dst[:need]
}

// ExecuteIRInto verifies and executes irFrame directly against view and writes
// a CRC32C-authenticated PJA1 partial aggregate frame into dst[:0].
//
// Warm calls allocate 0 B/op, 0 allocs/op when dst and view buffers are reused.
func (e *ShardExprJITExecutor) ExecuteIRInto(dst []byte, irFrame []byte, view *ShardColumnView) ([]byte, PartialAggStats, error) {
	if e == nil || view == nil || view.RowCount < 0 {
		return dst[:0], PartialAggStats{}, ErrPartialAggCorrupt
	}
	vp, err := exprjit.DecodeIRFrameInto(irFrame, e.irNodes[:])
	if err != nil {
		return dst[:0], PartialAggStats{}, err
	}

	sink := vp.Program.Sink
	switch sink {
	case exprjit.SinkCount, exprjit.SinkSumI64, exprjit.SinkMinMaxSumCount, exprjit.SinkHashGroupSum, exprjit.SinkFilterBitmask:
	default:
		return dst[:0], PartialAggStats{}, ErrPartialAggUnsupported
	}

	if !e.hasCP || e.lastFP != vp.FP {
		cp, err := e.cache.Compile(&vp.Program)
		if err != nil {
			return dst[:0], PartialAggStats{}, err
		}
		if e.lastCP != nil {
			e.lastCP.Release()
		}
		e.lastCP = cp
		e.lastFP = vp.FP
		e.hasCP = true
	}

	e.in.RowCount = view.RowCount
	e.in.RowBase = 0
	e.in.Cols = view.Cols
	e.in.F64Cols = view.F64Cols
	e.in.ColNulls = view.ColNulls
	e.in.Bitset = view.Bitset
	e.in.BitsetBits = uint64(len(view.Bitset)) * 64

	if sink == exprjit.SinkHashGroupSum {
		clear(e.hashCounts)
		e.in.HashKeys = e.hashKeys
		e.in.HashSums = e.hashSums
		e.in.HashCounts = e.hashCounts
	} else if sink == exprjit.SinkFilterBitmask {
		words := (view.RowCount + 63) >> 6
		e.bitmaskBuf = slices.Grow(e.bitmaskBuf[:0], words)[:words]
		clear(e.bitmaskBuf)
		e.in.OutBitmask = e.bitmaskBuf
	}

	var res exprjit.EvalResult
	if err := e.lastCP.Eval(&e.in, &res); err != nil {
		return dst[:0], PartialAggStats{}, err
	}
	if res.HashOverflow {
		return dst[:0], PartialAggStats{}, ErrPartialAggHashOverflow
	}

	stats := PartialAggStats{
		Sink:       sink,
		UsedNative: e.lastCP.IsNative(),
		IRBytes:    len(irFrame),
	}

	dst = growPJA(dst[:0], pjaHeaderLen)[:pjaHeaderLen]
	var flags uint8
	var hasMin uint8
	if res.HasMin {
		hasMin = 1
	}

	switch sink {
	case exprjit.SinkCount:
		dst = binary.LittleEndian.AppendUint64(dst, res.Count)
	case exprjit.SinkSumI64:
		dst = binary.LittleEndian.AppendUint64(dst, res.Count)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(res.Sum))
	case exprjit.SinkMinMaxSumCount:
		dst = binary.LittleEndian.AppendUint64(dst, res.Count)
		dst = binary.LittleEndian.AppendUint64(dst, uint64(res.Sum))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(res.Min))
		dst = binary.LittleEndian.AppendUint64(dst, uint64(res.Max))
	case exprjit.SinkHashGroupSum:
		e.gKeys = e.gKeys[:0]
		e.gSums = e.gSums[:0]
		e.gCountsI64 = e.gCountsI64[:0]
		for i, cnt := range e.hashCounts {
			if cnt == 0 {
				continue
			}
			e.gKeys = append(e.gKeys, e.hashKeys[i])
			e.gSums = append(e.gSums, e.hashSums[i])
			e.gCountsI64 = append(e.gCountsI64, int64(cnt))
		}
		gc := len(e.gKeys)
		stats.GroupCount = gc
		rawLen := 4 + gc*24
		// Attempt UCT1 compression when non-trivial group count is present.
		usedUCT1 := false
		if gc >= 16 {
			e.uctCols[0] = codec.UnifiedColumn{Kind: codec.UnifiedInt64, Ints: e.gKeys}
			e.uctCols[1] = codec.UnifiedColumn{Kind: codec.UnifiedInt64, Ints: e.gSums}
			e.uctCols[2] = codec.UnifiedColumn{Kind: codec.UnifiedInt64, Ints: e.gCountsI64}
			var uErr error
			e.uctBuf, _, uErr = codec.EncodeUnifiedTableInto(e.uctBuf[:0], e.uctCols[:], &e.uctScratch)
			if uErr == nil && len(e.uctBuf) < rawLen {
				flags |= pjaFlagUCT1
				usedUCT1 = true
				dst = append(dst, e.uctBuf...)
			}
		}
		stats.UsedUCT1 = usedUCT1
		if !usedUCT1 {
			dst = binary.LittleEndian.AppendUint32(dst, uint32(gc))
			for i := range gc {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(e.gKeys[i]))
				dst = binary.LittleEndian.AppendUint64(dst, uint64(e.gSums[i]))
				dst = binary.LittleEndian.AppendUint64(dst, uint64(e.gCountsI64[i]))
			}
		}
	case exprjit.SinkFilterBitmask:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(view.RowCount))
		for _, w := range e.bitmaskBuf {
			dst = binary.LittleEndian.AppendUint64(dst, w)
		}
	}

	bodyLen := len(dst) - pjaHeaderLen
	dst[0] = PartialAggMagic[0]
	dst[1] = PartialAggMagic[1]
	dst[2] = PartialAggMagic[2]
	dst[3] = PartialAggMagic[3]
	dst[4] = PartialAggVersion
	dst[5] = flags
	dst[6] = byte(sink)
	dst[7] = hasMin
	binary.LittleEndian.PutUint64(dst[8:16], uint64(view.RowCount))
	binary.LittleEndian.PutUint32(dst[16:20], uint32(bodyLen))

	sum := crc32c.Checksum(dst)
	dst = append(dst, byte(sum), byte(sum>>8), byte(sum>>16), byte(sum>>24))
	stats.OutBytes = len(dst)
	return dst, stats, nil
}

func validatePJAHeader(frame []byte) (flags uint8, sink exprjit.SinkKind, hasMin bool, rows uint64, body []byte, err error) {
	if len(frame) < pjaHeaderLen+pjaCRCLen {
		return 0, 0, false, 0, nil, ErrPartialAggCorrupt
	}
	if frame[0] != PartialAggMagic[0] || frame[1] != PartialAggMagic[1] || frame[2] != PartialAggMagic[2] || frame[3] != PartialAggMagic[3] {
		return 0, 0, false, 0, nil, ErrPartialAggCorrupt
	}
	if frame[4] != PartialAggVersion || frame[5]&^pjaFlagUCT1 != 0 || frame[7] > 1 {
		return 0, 0, false, 0, nil, ErrPartialAggCorrupt
	}
	crcOff := len(frame) - pjaCRCLen
	if crc32c.Checksum(frame[:crcOff]) != binary.LittleEndian.Uint32(frame[crcOff:]) {
		return 0, 0, false, 0, nil, ErrPartialAggCorrupt
	}
	flags = frame[5]
	sink = exprjit.SinkKind(frame[6])
	hasMin = frame[7] == 1
	rows = binary.LittleEndian.Uint64(frame[8:16])
	bodyLen := uint64(binary.LittleEndian.Uint32(frame[16:20]))
	if uint64(pjaHeaderLen)+bodyLen+uint64(pjaCRCLen) != uint64(len(frame)) {
		return 0, 0, false, 0, nil, ErrPartialAggCorrupt
	}
	return flags, sink, hasMin, rows, frame[pjaHeaderLen:crcOff], nil
}

// MergePartialAggInto folds a scalar PJA1 frame into dst with 0 B/op, 0 allocs/op warm.
func MergePartialAggInto(dst *MergedScalarAgg, frame []byte) error {
	if dst == nil {
		return ErrPartialAggCorrupt
	}
	flags, sink, hasMin, _, body, err := validatePJAHeader(frame)
	if err != nil {
		return err
	}
	return mergeScalarBody(dst, sink, flags, hasMin, body)
}

func mergeScalarBody(dst *MergedScalarAgg, sink exprjit.SinkKind, flags uint8, hasMin bool, body []byte) error {
	if flags != 0 {
		return ErrPartialAggCorrupt
	}
	if dst.init && dst.Sink != sink {
		return ErrPartialAggSinkMismatch
	}
	if !dst.init {
		dst.Sink = sink
		dst.MinI64 = math.MaxInt64
		dst.MaxI64 = math.MinInt64
		dst.init = true
	}
	switch sink {
	case exprjit.SinkCount:
		if len(body) != 8 {
			return ErrPartialAggCorrupt
		}
		dst.Count += binary.LittleEndian.Uint64(body[0:8])
	case exprjit.SinkSumI64:
		if len(body) != 16 {
			return ErrPartialAggCorrupt
		}
		dst.Count += binary.LittleEndian.Uint64(body[0:8])
		dst.SumI64 += int64(binary.LittleEndian.Uint64(body[8:16]))
	case exprjit.SinkMinMaxSumCount:
		if len(body) != 32 {
			return ErrPartialAggCorrupt
		}
		cnt := binary.LittleEndian.Uint64(body[0:8])
		sum := int64(binary.LittleEndian.Uint64(body[8:16]))
		mn := int64(binary.LittleEndian.Uint64(body[16:24]))
		mx := int64(binary.LittleEndian.Uint64(body[24:32]))
		dst.Count += cnt
		dst.SumI64 += sum
		if hasMin && cnt > 0 {
			if !dst.HasMin || mn < dst.MinI64 {
				dst.MinI64 = mn
			}
			if !dst.HasMin || mx > dst.MaxI64 {
				dst.MaxI64 = mx
			}
			dst.HasMin = true
		}
	default:
		return ErrPartialAggUnsupported
	}
	return nil
}

// MergePartialAggs strictly validates and deterministically merges 1..N PJA1
// frames from distributed shards into one exact coordinator aggregate result.
func MergePartialAggs(frames [][]byte) (MergedPartialAgg, error) {
	if len(frames) == 0 {
		return MergedPartialAgg{}, ErrPartialAggCorrupt
	}
	var out MergedPartialAgg
	out.MinI64 = math.MaxInt64
	out.MaxI64 = math.MinInt64
	var scalar MergedScalarAgg
	var sc codec.UnifiedTableScratch
	var dec codec.UnifiedDecoded

	for fi, frame := range frames {
		flags, sink, hasMin, rows, body, err := validatePJAHeader(frame)
		if err != nil {
			return MergedPartialAgg{}, err
		}
		if fi == 0 {
			out.Sink = sink
		} else if out.Sink != sink {
			return MergedPartialAgg{}, ErrPartialAggSinkMismatch
		}
		switch sink {
		case exprjit.SinkCount, exprjit.SinkSumI64, exprjit.SinkMinMaxSumCount:
			if err := mergeScalarBody(&scalar, sink, flags, hasMin, body); err != nil {
				return MergedPartialAgg{}, err
			}
			out.Count, out.SumI64, out.MinI64, out.MaxI64, out.HasMin = scalar.Count, scalar.SumI64, scalar.MinI64, scalar.MaxI64, scalar.HasMin
		case exprjit.SinkHashGroupSum:
			if out.Groups == nil {
				out.Groups = make(map[int64]GroupAgg, 64)
			}
			if flags&pjaFlagUCT1 != 0 {
				if err := codec.DecodeUnifiedTableInto(&dec, body, &sc); err != nil || dec.Cols != 3 ||
					dec.Kinds[0] != codec.UnifiedInt64 || dec.Kinds[1] != codec.UnifiedInt64 || dec.Kinds[2] != codec.UnifiedInt64 {
					return MergedPartialAgg{}, ErrPartialAggCorrupt
				}
				keys := dec.IntsData[0]
				sums := dec.IntsData[1]
				cnts := dec.IntsData[2]
				if len(keys) != len(sums) || len(keys) != len(cnts) {
					return MergedPartialAgg{}, ErrPartialAggCorrupt
				}
				for i := range keys {
					if cnts[i] < 0 {
						return MergedPartialAgg{}, ErrPartialAggCorrupt
					}
					prev := out.Groups[keys[i]]
					prev.Sum += sums[i]
					prev.Count += uint64(cnts[i])
					out.Groups[keys[i]] = prev
				}
			} else {
				if len(body) < 4 {
					return MergedPartialAgg{}, ErrPartialAggCorrupt
				}
				gc := int(binary.LittleEndian.Uint32(body[0:4]))
				if 4+uint64(gc)*24 != uint64(len(body)) {
					return MergedPartialAgg{}, ErrPartialAggCorrupt
				}
				pos := 4
				for range gc {
					k := int64(binary.LittleEndian.Uint64(body[pos : pos+8]))
					sum := int64(binary.LittleEndian.Uint64(body[pos+8 : pos+16]))
					cnt := binary.LittleEndian.Uint64(body[pos+16 : pos+24])
					pos += 24
					prev := out.Groups[k]
					prev.Sum += sum
					prev.Count += cnt
					out.Groups[k] = prev
				}
			}
		case exprjit.SinkFilterBitmask:
			if len(body) < 8 {
				return MergedPartialAgg{}, ErrPartialAggCorrupt
			}
			bitCount := binary.LittleEndian.Uint64(body[0:8])
			if bitCount != rows {
				return MergedPartialAgg{}, ErrPartialAggCorrupt
			}
			words := int((bitCount + 63) >> 6)
			if 8+uint64(words)*8 != uint64(len(body)) {
				return MergedPartialAgg{}, ErrPartialAggCorrupt
			}
			out.Bitmask = slices.Grow(out.Bitmask, words)
			pos := 8
			for range words {
				out.Bitmask = append(out.Bitmask, binary.LittleEndian.Uint64(body[pos:pos+8]))
				pos += 8
			}
		default:
			return MergedPartialAgg{}, ErrPartialAggUnsupported
		}
	}
	return out, nil
}

package codec

import (
	"github.com/thesyncim/vibedb/internal/spill"
)

// SpillUCT1Adapter implements spill.SpillBlockCodec backed by UCT1
// (EncodeUnifiedTableInto / DecodeUnifiedTableInto), letting
// spill.UCT1RadixSpiller race CTR1, XCR1, and Raw without introducing an
// import cycle.
//
// All scratch buffers are reused across calls so warm EncodeBlock and
// DecodeBlock execute with 0 B/op, 0 allocs/op. Not safe for concurrent use on
// the same instance.
type SpillUCT1Adapter struct {
	sc    UnifiedTableScratch
	dec   UnifiedDecoded
	cols  [3]UnifiedColumn
	stats UnifiedTableStats
}

var _ spill.SpillBlockCodec = (*SpillUCT1Adapter)(nil)

// LastStats returns the UCT1 backend selection and sizing stats from the most
// recent successful EncodeBlock call.
func (a *SpillUCT1Adapter) LastStats() UnifiedTableStats {
	if a == nil {
		return UnifiedTableStats{}
	}
	return a.stats
}

// EncodeBlock encodes (keys, vals[, payloads]) as a dual-CRC32C UCT1 frame
// appended to dst[:0], selecting the strictly smallest eligible backend among
// CTR1, XCR1, and Raw.
func (a *SpillUCT1Adapter) EncodeBlock(dst []byte, keys, vals []int64, payloads [][]byte) ([]byte, error) {
	if a == nil || len(keys) != len(vals) {
		return dst[:0], ErrUnifiedTableInput
	}
	if len(payloads) != 0 && len(payloads) != len(keys) {
		return dst[:0], ErrUnifiedTableInput
	}
	a.cols[0] = UnifiedColumn{Kind: UnifiedInt64, Ints: keys}
	a.cols[1] = UnifiedColumn{Kind: UnifiedInt64, Ints: vals}
	nCols := 2
	if len(payloads) > 0 {
		a.cols[2] = UnifiedColumn{Kind: UnifiedBytes, Bytes: payloads}
		nCols = 3
	}
	frame, st, err := EncodeUnifiedTableInto(dst[:0], a.cols[:nCols], &a.sc)
	if err != nil {
		return frame, err
	}
	a.stats = st
	return frame, nil
}

// DecodeBlock validates and decodes a UCT1 spill frame into caller-owned
// buffers (reusing backing capacities for 0 B/op, 0 allocs/op warm). Returned
// payload slices point exclusively into outArena so callers remain isolated
// from the adapter's internal scratch state.
func (a *SpillUCT1Adapter) DecodeBlock(
	frame []byte,
	dstKeys, dstVals []int64,
	dstPay [][]byte,
	arena []byte,
) (keys, vals []int64, pay [][]byte, outArena []byte, err error) {
	if a == nil {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], ErrUnifiedTableCorrupt
	}
	if err := DecodeUnifiedTableInto(&a.dec, frame, &a.sc); err != nil {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], err
	}
	if a.dec.Cols != 2 && a.dec.Cols != 3 {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], ErrUnifiedTableCorrupt
	}
	if a.dec.Kinds[0] != UnifiedInt64 || a.dec.Kinds[1] != UnifiedInt64 {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], ErrUnifiedTableCorrupt
	}
	if a.dec.HasNulls[0] || a.dec.HasNulls[1] {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], ErrUnifiedTableCorrupt
	}
	srcKeys := a.dec.IntsData[0]
	srcVals := a.dec.IntsData[1]
	n := a.dec.Rows
	if len(srcKeys) != n || len(srcVals) != n {
		return dstKeys[:0], dstVals[:0], dstPay[:0], arena[:0], ErrUnifiedTableCorrupt
	}
	keys = growInt64(dstKeys[:0], n)
	vals = growInt64(dstVals[:0], n)
	copy(keys, srcKeys)
	copy(vals, srcVals)

	outArena = arena[:0]
	if a.dec.Cols == 2 {
		return keys, vals, dstPay[:0], outArena, nil
	}
	if a.dec.Kinds[2] != UnifiedBytes || a.dec.HasNulls[2] {
		return keys[:0], vals[:0], dstPay[:0], outArena, ErrUnifiedTableCorrupt
	}
	srcPay := a.dec.BytesData[2]
	if len(srcPay) != n {
		return keys[:0], vals[:0], dstPay[:0], outArena, ErrUnifiedTableCorrupt
	}
	totalBytes := 0
	for _, b := range srcPay {
		totalBytes += len(b)
	}
	if cap(outArena) < totalBytes {
		outArena = make([]byte, 0, max(totalBytes, cap(outArena)*2))
	}
	if cap(dstPay) < n {
		pay = make([][]byte, n)
	} else {
		pay = dstPay[:n]
	}
	for i, b := range srcPay {
		if len(b) == 0 {
			pay[i] = nil
			continue
		}
		start := len(outArena)
		outArena = append(outArena, b...)
		pay[i] = outArena[start : start+len(b)]
	}
	return keys, vals, pay, outArena, nil
}

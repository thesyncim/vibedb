package driver

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/bits"
	"slices"
	"strconv"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

type analyzeColScratch struct {
	dictSeen []bool
	dictOK   []uint64
	dictHK   []uint64
	dictLen  []uint32
	decBuf   [32]byte
}

func (s *analyzeColScratch) resetDict(n int) {
	if cap(s.dictSeen) < n {
		s.dictSeen = make([]bool, n)
		s.dictOK = make([]uint64, n)
		s.dictHK = make([]uint64, n)
		s.dictLen = make([]uint32, n)
	} else {
		s.dictSeen = s.dictSeen[:n]
		s.dictOK = s.dictOK[:n]
		s.dictHK = s.dictHK[:n]
		s.dictLen = s.dictLen[:n]
		clear(s.dictSeen)
	}
}

// countNullBits returns the exact number of NULL rows in [0, n) with trailing
// bits in the partial final word masked off.
func countNullBits(col *columnbatch.Column, n int) uint64 {
	if !col.HasNulls() || n <= 0 {
		return 0
	}
	full := n >> 6
	var total uint64
	for w := range full {
		if w < len(col.Nulls) {
			total += uint64(bits.OnesCount64(col.Nulls[w]))
		}
	}
	if rem := n & 63; rem != 0 && full < len(col.Nulls) {
		mask := (uint64(1) << uint(rem)) - 1
		total += uint64(bits.OnesCount64(col.Nulls[full] & mask))
	}
	return total
}

func jsonQuotedLenExceeds(b []byte, limit int) bool {
	if len(b)+2 > limit {
		return true
	}
	if len(b)*6+2 <= limit {
		return false
	}
	total := 2
	for _, c := range b {
		switch c {
		case '"', '\\', '\b', '\f', '\n', '\r', '\t':
			total += 2
		default:
			if c < 0x20 {
				total += 6
			} else {
				total++
			}
		}
		if total > limit {
			return true
		}
	}
	return false
}

var analyzePow10 = [...]float64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
	1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

// analyzeColumnarSnapshot computes TableStats + VCS1 inputs directly over
// VCLF columnar batches without encoding or re-parsing JSON rows.
// Returns handled=false only when the snapshot is not VCLF (before any row is
// observed), so computeTableStats can fall back cleanly.
func analyzeColumnarSnapshot(
	ctx context.Context,
	meta *tableMeta,
	snapshot *durable.Snapshot,
	cols *[]colStatsAccumulator,
	colIndex *bytemap.Table[uint32],
	restrictCols bool,
	addCol func(name string, priorRows uint64) int,
) (uint64, bool, error) {
	if snapshot == nil || snapshot.Len() == 0 {
		return 0, true, nil
	}
	var projCols []int
	var projNames []string
	if restrictCols && meta != nil && meta.Schema != nil && len(*cols) > 0 {
		var stackProj [16]int
		proj := stackProj[:0]
		allFound := true
		for i := range *cols {
			target := "/" + (*cols)[i].name
			foundIdx := -1
			for fi := range meta.Schema.Fields {
				if meta.Schema.Fields[fi].Path == target {
					foundIdx = fi
					break
				}
			}
			if foundIdx < 0 {
				allFound = false
				break
			}
			if !slices.Contains(proj, foundIdx) {
				proj = append(proj, foundIdx)
			}
		}
		if allFound && len(proj) > 0 {
			slices.Sort(proj)
			projCols = make([]int, len(proj))
			copy(projCols, proj)
			projNames = make([]string, len(projCols))
			for i, fi := range projCols {
				projNames[i] = meta.Schema.Fields[fi].Path[1:]
			}
		}
	}

	batch := columnbatch.GetBatch()
	defer columnbatch.PutBatch(batch)
	var scratch analyzeColScratch
	var rowCount uint64
	var seen [2]uint64
	projMismatch := false

	err := snapshot.ScanColumnarInto(projCols, batch, func(b *columnbatch.Batch) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if b.Rows == 0 {
			return nil
		}
		if len(projNames) > 0 {
			if len(b.Cols) != len(projNames) {
				projMismatch = true
				return errAnalyzeProjMismatch
			}
			for j := range b.Cols {
				if b.Cols[j].Name != projNames[j] {
					projMismatch = true
					return errAnalyzeProjMismatch
				}
			}
		}
		n64 := uint64(b.Rows)
		seen[0], seen[1] = 0, 0
		for j := range b.Cols {
			col := &b.Cols[j]
			idxU, ok := colIndex.GetString(col.Name)
			var idx int
			if ok {
				idx = int(idxU)
			} else {
				if restrictCols {
					continue
				}
				idx = addCol(col.Name, rowCount)
				if idx < 0 {
					continue
				}
			}
			seen[idx>>6] |= 1 << (uint(idx) & 63)
			observeColumnarVector(&(*cols)[idx], col, rowCount, &scratch)
		}
		for i := range *cols {
			if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
				(*cols)[i].nullCount += n64
				if !(*cols)[i].vcs1Invalid {
					(*cols)[i].vcs1Spec.NullCount += n64
				}
			}
		}
		rowCount += n64
		return nil
	})
	if errors.Is(err, errAnalyzeProjMismatch) && projMismatch {
		return analyzeColumnarUnprojected(ctx, snapshot, cols, colIndex, restrictCols, addCol, batch, &scratch)
	}
	if errors.Is(err, durable.ErrColumnarLeafMismatch) && rowCount == 0 {
		return 0, false, nil
	}
	if err != nil {
		return rowCount, true, err
	}
	return rowCount, true, nil
}

var errAnalyzeProjMismatch = errors.New("analyze projection mismatch")

func analyzeColumnarUnprojected(
	ctx context.Context,
	snapshot *durable.Snapshot,
	cols *[]colStatsAccumulator,
	colIndex *bytemap.Table[uint32],
	restrictCols bool,
	addCol func(name string, priorRows uint64) int,
	batch *columnbatch.Batch,
	scratch *analyzeColScratch,
) (uint64, bool, error) {
	// Reset accumulators before retrying with projCols=nil.
	for i := range *cols {
		name := (*cols)[i].name
		(*cols)[i] = colStatsAccumulator{name: name}
	}
	var rowCount uint64
	var seen [2]uint64
	err := snapshot.ScanColumnarInto(nil, batch, func(b *columnbatch.Batch) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if b.Rows == 0 {
			return nil
		}
		n64 := uint64(b.Rows)
		seen[0], seen[1] = 0, 0
		for j := range b.Cols {
			col := &b.Cols[j]
			idxU, ok := colIndex.GetString(col.Name)
			var idx int
			if ok {
				idx = int(idxU)
			} else {
				if restrictCols {
					continue
				}
				idx = addCol(col.Name, rowCount)
				if idx < 0 {
					continue
				}
			}
			seen[idx>>6] |= 1 << (uint(idx) & 63)
			observeColumnarVector(&(*cols)[idx], col, rowCount, scratch)
		}
		for i := range *cols {
			if seen[i>>6]&(1<<(uint(i)&63)) == 0 {
				(*cols)[i].nullCount += n64
				if !(*cols)[i].vcs1Invalid {
					(*cols)[i].vcs1Spec.NullCount += n64
				}
			}
		}
		rowCount += n64
		return nil
	})
	if errors.Is(err, durable.ErrColumnarLeafMismatch) && rowCount == 0 {
		return 0, false, nil
	}
	if err != nil {
		return rowCount, true, err
	}
	return rowCount, true, nil
}

func observeColumnarVector(
	acc *colStatsAccumulator,
	col *columnbatch.Column,
	baseRow uint64,
	scratch *analyzeColScratch,
) {
	n := col.Rows
	if n == 0 {
		return
	}
	switch col.Type {
	case columnbatch.TypeInt64:
		observeColInt64(acc, col, n, baseRow)
	case columnbatch.TypeFloat64:
		observeColFloat64(acc, col, n, baseRow)
	case columnbatch.TypeBool:
		observeColBool(acc, col, n, baseRow)
	case columnbatch.TypeBytes:
		observeColBytes(acc, col, n, baseRow, scratch)
	case columnbatch.TypeDecimal:
		observeColDecimal(acc, col, n, baseRow, scratch)
	case columnbatch.TypeDynamic:
		observeColDynamic(acc, col, n, baseRow)
	default:
		n64 := uint64(n)
		acc.nullCount += n64
		if !acc.vcs1Invalid {
			acc.vcs1Spec.NullCount += n64
		}
	}
}

func (c *colStatsAccumulator) updateBoundFast(b scalarBound) {
	if !c.hasMinMax {
		c.minVal = b
		c.maxVal = b
		c.hasMinMax = true
		return
	}
	if compareScalarBound(b, c.minVal) < 0 {
		rawBuf := c.minVal.raw[:0]
		c.minVal = b
		c.minVal.raw = rawBuf
	}
	if compareScalarBound(b, c.maxVal) > 0 {
		rawBuf := c.maxVal.raw[:0]
		c.maxVal = b
		c.maxVal.raw = rawBuf
	}
}

func (c *colStatsAccumulator) updateStringBoundUnquoted(s []byte) {
	if !c.hasMinMax {
		c.minVal = scalarBound{kind: scalarString, rawUnquoted: true, raw: append(c.minVal.raw[:0], s...)}
		c.maxVal = scalarBound{kind: scalarString, rawUnquoted: true, raw: append(c.maxVal.raw[:0], s...)}
		c.hasMinMax = true
		return
	}
	probe := scalarBound{kind: scalarString, rawUnquoted: true, raw: s}
	if compareScalarBound(probe, c.minVal) < 0 {
		c.minVal = scalarBound{kind: scalarString, rawUnquoted: true, raw: append(c.minVal.raw[:0], s...)}
	}
	if compareScalarBound(probe, c.maxVal) > 0 {
		c.maxVal = scalarBound{kind: scalarString, rawUnquoted: true, raw: append(c.maxVal.raw[:0], s...)}
	}
}

func observeColInt64(acc *colStatsAccumulator, col *columnbatch.Column, n int, baseRow uint64) {
	nulls := countNullBits(col, n)
	nonNulls := uint64(n) - nulls
	acc.nullCount += nulls
	acc.nonNullCount += nonNulls
	if !acc.vcs1Invalid {
		acc.vcs1Spec.NullCount += nulls
		if nonNulls > 0 {
			if acc.vcs1Kind == 0 {
				acc.vcs1Kind = storeio.VCS1KindInt64
				acc.vcs1Spec.Kind = storeio.VCS1KindInt64
			} else if acc.vcs1Kind != storeio.VCS1KindInt64 && acc.vcs1Kind != storeio.VCS1KindFloat64 {
				acc.vcs1Invalid = true
			}
		}
	}
	if nonNulls == 0 {
		return
	}
	hasNulls := nulls > 0
	vals := col.I64
	var localMin, localMax int64
	hasLocal := false
	isFloatMode := !acc.vcs1Invalid && acc.vcs1Kind == storeio.VCS1KindFloat64
	if !acc.vcs1Invalid && !acc.sampleFull && baseRow < vcs1FullSampleCap {
		rem := min(nonNulls, uint64(vcs1FullSampleCap)-baseRow)
		acc.vcs1Spec.Values = slices.Grow(acc.vcs1Spec.Values, int(rem))
	}
	for r := range n {
		if hasNulls && col.IsNull(r) {
			continue
		}
		v := vals[r]
		if !hasLocal {
			localMin, localMax = v, v
			hasLocal = true
		} else {
			if v < localMin {
				localMin = v
			}
			if v > localMax {
				localMax = v
			}
		}
		if !acc.vcs1Invalid {
			rowIdx := baseRow + uint64(r)
			if rowIdx >= vcs1FullSampleCap {
				acc.sampleFull = true
			}
			if isFloatMode {
				fv := float64(v)
				if !acc.sampleFull {
					acc.vcs1Spec.AddFloat64(fv)
				} else {
					acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(fv))
				}
			} else if !acc.sampleFull {
				acc.vcs1Spec.AddInt64(v)
			} else {
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyInt64(v))
			}
		} else {
			var b [24]byte
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(byteview.String(strconv.AppendInt(b[:0], v, 10)))))
		}
	}
	if hasLocal {
		acc.updateBoundFast(scalarBound{kind: scalarNumber, intV: localMin, isInt: true, floatV: float64(localMin), rawPending: true})
		if localMax != localMin {
			acc.updateBoundFast(scalarBound{kind: scalarNumber, intV: localMax, isInt: true, floatV: float64(localMax), rawPending: true})
		}
	}
}

func observeColFloat64(acc *colStatsAccumulator, col *columnbatch.Column, n int, baseRow uint64) {
	hasNulls := col.HasNulls()
	vals := col.F64
	var localMin, localMax float64
	hasLocal := false
	var nulls, nonNulls uint64
	for r := range n {
		if hasNulls && col.IsNull(r) {
			nulls++
			continue
		}
		f := vals[r]
		if math.IsNaN(f) || math.IsInf(f, 0) {
			// appendColumnarBatchRowJSON encodes NaN/Inf as JSON null.
			nulls++
			continue
		}
		nonNulls++
		if !hasLocal {
			localMin, localMax = f, f
			hasLocal = true
		} else {
			if f < localMin {
				localMin = f
			}
			if f > localMax {
				localMax = f
			}
		}
		if !acc.vcs1Invalid {
			if acc.vcs1Kind == 0 {
				acc.vcs1Kind = storeio.VCS1KindFloat64
				acc.vcs1Spec.Kind = storeio.VCS1KindFloat64
			} else if acc.vcs1Kind == storeio.VCS1KindInt64 {
				acc.promoteIntToFloat()
			} else if acc.vcs1Kind != storeio.VCS1KindFloat64 {
				acc.vcs1Invalid = true
			}
		}
		if !acc.vcs1Invalid {
			rowIdx := baseRow + uint64(r)
			if rowIdx >= vcs1FullSampleCap {
				acc.sampleFull = true
			}
			if !acc.sampleFull {
				acc.vcs1Spec.AddFloat64(f)
			} else {
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(f))
			}
		} else {
			var b [32]byte
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(byteview.String(strconv.AppendFloat(b[:0], f, 'g', -1, 64)))))
		}
	}
	acc.nullCount += nulls
	acc.nonNullCount += nonNulls
	if !acc.vcs1Invalid {
		acc.vcs1Spec.NullCount += nulls
	}
	if hasLocal {
		acc.updateBoundFast(scalarBound{kind: scalarNumber, floatV: localMin, isInt: false, rawPending: true})
		if localMax != localMin {
			acc.updateBoundFast(scalarBound{kind: scalarNumber, floatV: localMax, isInt: false, rawPending: true})
		}
	}
}

func observeColBool(acc *colStatsAccumulator, col *columnbatch.Column, n int, baseRow uint64) {
	nulls := countNullBits(col, n)
	nonNulls := uint64(n) - nulls
	acc.nullCount += nulls
	acc.nonNullCount += nonNulls
	if !acc.vcs1Invalid {
		acc.vcs1Spec.NullCount += nulls
		if nonNulls > 0 {
			if acc.vcs1Kind == 0 {
				acc.vcs1Kind = storeio.VCS1KindBool
				acc.vcs1Spec.Kind = storeio.VCS1KindBool
			} else if acc.vcs1Kind != storeio.VCS1KindBool {
				acc.vcs1Invalid = true
			}
		}
	}
	if nonNulls == 0 {
		return
	}
	// Bitset popcount computes true/false counts in O(n/64).
	hasNulls := nulls > 0
	full := n >> 6
	var trueCount uint64
	for w := range full {
		var valid uint64 = ^uint64(0)
		if hasNulls && w < len(col.Nulls) {
			valid = ^col.Nulls[w]
		}
		if w < len(col.Bools) {
			trueCount += uint64(bits.OnesCount64(col.Bools[w] & valid))
		}
	}
	if rem := n & 63; rem != 0 {
		mask := (uint64(1) << uint(rem)) - 1
		var valid uint64 = mask
		if hasNulls && full < len(col.Nulls) {
			valid = (^col.Nulls[full]) & mask
		}
		if full < len(col.Bools) {
			trueCount += uint64(bits.OnesCount64(col.Bools[full] & valid))
		}
	}
	falseCount := nonNulls - trueCount
	if falseCount > 0 {
		acc.updateBoundFast(scalarBound{kind: scalarBool, boolV: false, rawPending: true})
	}
	if trueCount > 0 {
		acc.updateBoundFast(scalarBound{kind: scalarBool, boolV: true, rawPending: true})
	}
	if !acc.vcs1Invalid {
		if baseRow >= vcs1FullSampleCap || acc.sampleFull {
			acc.sampleFull = true
			if falseCount > 0 {
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(false))
			}
			if trueCount > 0 {
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(true))
			}
			return
		}
		rem := min(nonNulls, uint64(vcs1FullSampleCap)-baseRow)
		acc.vcs1Spec.Values = slices.Grow(acc.vcs1Spec.Values, int(rem))
		for r := range n {
			if hasNulls && col.IsNull(r) {
				continue
			}
			if baseRow+uint64(r) >= vcs1FullSampleCap {
				acc.sampleFull = true
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyBool(col.Bool(r)))
				continue
			}
			acc.vcs1Spec.AddBool(col.Bool(r))
		}
	} else {
		if falseCount > 0 {
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString("false")))
		}
		if trueCount > 0 {
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString("true")))
		}
	}
}

func observeColBytes(
	acc *colStatsAccumulator,
	col *columnbatch.Column,
	n int,
	baseRow uint64,
	scratch *analyzeColScratch,
) {
	nulls := countNullBits(col, n)
	nonNulls := uint64(n) - nulls
	acc.nullCount += nulls
	acc.nonNullCount += nonNulls
	if !acc.vcs1Invalid {
		acc.vcs1Spec.NullCount += nulls
		if nonNulls > 0 {
			if acc.vcs1Kind == 0 {
				acc.vcs1Kind = storeio.VCS1KindString
				acc.vcs1Spec.Kind = storeio.VCS1KindString
			} else if acc.vcs1Kind != storeio.VCS1KindString {
				acc.vcs1Invalid = true
			}
		}
	}
	if nonNulls == 0 {
		return
	}
	hasNulls := nulls > 0
	if col.HasDict() && len(col.DictRefs) > 0 && len(col.DictCodes) >= n {
		observeColBytesDict(acc, col, n, baseRow, hasNulls, scratch)
		return
	}
	minIdx, maxIdx := -1, -1
	var minBytes, maxBytes []byte
	for r := range n {
		if hasNulls && col.IsNull(r) {
			continue
		}
		b := col.Bytes(r)
		if !jsonQuotedLenExceeds(b, maxStatScalarBytes) {
			if minIdx < 0 {
				minIdx, maxIdx = r, r
				minBytes, maxBytes = b, b
			} else {
				if bytes.Compare(b, minBytes) < 0 {
					minIdx, minBytes = r, b
				}
				if bytes.Compare(b, maxBytes) > 0 {
					maxIdx, maxBytes = r, b
				}
			}
		}
		if !acc.vcs1Invalid {
			rowIdx := baseRow + uint64(r)
			if rowIdx >= vcs1FullSampleCap {
				acc.sampleFull = true
			}
			s := byteview.String(b)
			if !acc.sampleFull {
				acc.vcs1Spec.AddString(s)
			} else {
				acc.vcs1Spec.HLL.AddHash(vcs1Mix64(storeio.VCS1HashString(s)))
			}
		} else {
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(byteview.String(b))))
		}
	}
	if minIdx >= 0 {
		acc.updateStringBoundUnquoted(minBytes)
		if maxIdx != minIdx {
			acc.updateStringBoundUnquoted(maxBytes)
		}
	}
}

func observeColBytesDict(
	acc *colStatsAccumulator,
	col *columnbatch.Column,
	n int,
	baseRow uint64,
	hasNulls bool,
	scratch *analyzeColScratch,
) {
	dLen := len(col.DictRefs)
	scratch.resetDict(dLen)
	seen := scratch.dictSeen
	dOK := scratch.dictOK
	dHK := scratch.dictHK
	dByteLen := scratch.dictLen
	codes := col.DictCodes
	for r := range n {
		if hasNulls && col.IsNull(r) {
			continue
		}
		code := codes[r]
		if !seen[code] {
			seen[code] = true
			b := col.DictBytes(code)
			s := byteview.String(b)
			ok := storeio.VCS1OrderKeyString(s)
			hk := storeio.VCS1HashString(s)
			dOK[code] = ok
			dHK[code] = hk
			dByteLen[code] = uint32(len(b))
			if !acc.vcs1Invalid {
				acc.vcs1Spec.HLL.AddHash(vcs1Mix64(hk))
			} else {
				acc.hll.AddHash(vcs1Mix64(hk))
			}
		}
		if !acc.vcs1Invalid {
			rowIdx := baseRow + uint64(r)
			if rowIdx >= vcs1FullSampleCap {
				acc.sampleFull = true
			}
			if !acc.sampleFull {
				acc.vcs1Spec.Values = append(acc.vcs1Spec.Values, dOK[code])
				acc.vcs1Spec.MCVKeys = append(acc.vcs1Spec.MCVKeys, dHK[code])
				acc.vcs1Spec.WidthSum += uint64(dByteLen[code])
			}
		}
	}
	// Update min/max over distinct seen dictionary entries only (at most D comparisons).
	minC, maxC := -1, -1
	var minBytes, maxBytes []byte
	for c := range dLen {
		if !seen[c] {
			continue
		}
		b := col.DictBytes(uint32(c))
		if jsonQuotedLenExceeds(b, maxStatScalarBytes) {
			continue
		}
		if minC < 0 {
			minC, maxC = c, c
			minBytes, maxBytes = b, b
		} else {
			if bytes.Compare(b, minBytes) < 0 {
				minC, minBytes = c, b
			}
			if bytes.Compare(b, maxBytes) > 0 {
				maxC, maxBytes = c, b
			}
		}
	}
	if minC >= 0 {
		acc.updateStringBoundUnquoted(minBytes)
		if maxC != minC {
			acc.updateStringBoundUnquoted(maxBytes)
		}
	}
}

func observeColDecimal(
	acc *colStatsAccumulator,
	col *columnbatch.Column,
	n int,
	baseRow uint64,
	scratch *analyzeColScratch,
) {
	scale := int(col.Scale)
	if scale <= 0 {
		observeColInt64(acc, col, n, baseRow)
		return
	}
	nulls := countNullBits(col, n)
	nonNulls := uint64(n) - nulls
	acc.nullCount += nulls
	acc.nonNullCount += nonNulls
	if !acc.vcs1Invalid {
		acc.vcs1Spec.NullCount += nulls
		if nonNulls > 0 {
			if acc.vcs1Kind == 0 {
				acc.vcs1Kind = storeio.VCS1KindFloat64
				acc.vcs1Spec.Kind = storeio.VCS1KindFloat64
			} else if acc.vcs1Kind == storeio.VCS1KindInt64 {
				acc.promoteIntToFloat()
			} else if acc.vcs1Kind != storeio.VCS1KindFloat64 {
				acc.vcs1Invalid = true
			}
		}
	}
	if nonNulls == 0 {
		return
	}
	decToFloat := func(v int64) float64 {
		if scale < len(analyzePow10) && v > -(1<<53) && v < (1<<53) {
			return float64(v) / analyzePow10[scale]
		}
		raw := appendColumnarScaledInt64(scratch.decBuf[:0], v, scale)
		f, _ := strconv.ParseFloat(byteview.String(raw), 64)
		return f
	}
	hasNulls := nulls > 0
	vals := col.I64
	var localMin, localMax int64
	hasLocal := false
	for r := range n {
		if hasNulls && col.IsNull(r) {
			continue
		}
		v := vals[r]
		if !hasLocal {
			localMin, localMax = v, v
			hasLocal = true
		} else {
			if v < localMin {
				localMin = v
			}
			if v > localMax {
				localMax = v
			}
		}
		f := decToFloat(v)
		if !acc.vcs1Invalid {
			rowIdx := baseRow + uint64(r)
			if rowIdx >= vcs1FullSampleCap {
				acc.sampleFull = true
			}
			if !acc.sampleFull {
				acc.vcs1Spec.AddFloat64(f)
			} else {
				acc.vcs1Spec.HLL.AddUint64(storeio.VCS1OrderKeyFloat64(f))
			}
		} else {
			raw := appendColumnarScaledInt64(scratch.decBuf[:0], v, scale)
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(byteview.String(raw))))
		}
	}
	if hasLocal {
		acc.updateBoundFast(scalarBound{kind: scalarNumber, intV: localMin, isInt: true, floatV: decToFloat(localMin), decScale: col.Scale, rawPending: true})
		if localMax != localMin {
			acc.updateBoundFast(scalarBound{kind: scalarNumber, intV: localMax, isInt: true, floatV: decToFloat(localMax), decScale: col.Scale, rawPending: true})
		}
	}
}

func observeColDynamic(acc *colStatsAccumulator, col *columnbatch.Column, n int, baseRow uint64) {
	hasNulls := col.HasNulls()
	for r := range n {
		rowIdx := baseRow + uint64(r)
		if hasNulls && col.IsNull(r) {
			acc.observeValue(nil, '0', rowIdx)
			continue
		}
		kind := columnbatch.DynamicKind(col.Kinds[r])
		word := col.Words[r]
		switch kind {
		case columnbatch.DynNull:
			acc.observeValue(nil, '0', rowIdx)
		case columnbatch.DynBool:
			if word != 0 {
				acc.observeValue([]byte("true"), 't', rowIdx)
			} else {
				acc.observeValue([]byte("false"), 'f', rowIdx)
			}
		case columnbatch.DynInt64:
			var b [24]byte
			raw := strconv.AppendInt(b[:0], int64(word), 10)
			acc.observeValue(raw, 'n', rowIdx)
		case columnbatch.DynFloat64:
			f := math.Float64frombits(word)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				acc.observeValue(nil, '0', rowIdx)
			} else {
				var b [32]byte
				raw := pginput.AppendFloat8(b[:0], f)
				acc.observeValue(raw, 'n', rowIdx)
			}
		case columnbatch.DynBytes:
			off, length := columnbatch.UnpackRef(word)
			raw := col.Arena[off : off+length]
			if !jsonQuotedLenExceeds(raw, maxStatScalarBytes) {
				acc.updateStringBoundUnquoted(raw)
			}
			acc.nonNullCount++
			if !acc.vcs1Invalid {
				if rowIdx >= vcs1FullSampleCap {
					acc.sampleFull = true
				}
				if acc.vcs1Kind == 0 {
					acc.vcs1Kind = storeio.VCS1KindString
					acc.vcs1Spec.Kind = storeio.VCS1KindString
				} else if acc.vcs1Kind != storeio.VCS1KindString {
					acc.vcs1Invalid = true
				}
				if !acc.vcs1Invalid {
					s := byteview.String(raw)
					if !acc.sampleFull {
						acc.vcs1Spec.AddString(s)
					} else {
						acc.vcs1Spec.HLL.AddHash(vcs1Mix64(storeio.VCS1HashString(s)))
					}
					continue
				}
			}
			acc.hll.AddHash(vcs1Mix64(storeio.VCS1HashString(byteview.String(raw))))
		case columnbatch.DynJSON:
			off, length := columnbatch.UnpackRef(word)
			raw := col.Arena[off : off+length]
			if len(raw) == 0 {
				acc.observeValue(nil, '0', rowIdx)
			} else {
				_, k := skipJSONValue(raw, 0)
				acc.observeValue(raw, k, rowIdx)
			}
		default:
			acc.observeValue(nil, '0', rowIdx)
		}
	}
}

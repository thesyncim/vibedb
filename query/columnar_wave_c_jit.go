package query

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"math/bits"
	"runtime"
	"slices"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/store/durable"
	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

const (
	waveCFsstMaxSymbols = 255
	waveCFsstMaxSymLen  = 8
	waveCFsstBlockRows  = 64
	waveCFsstBloomBytes = 32
	waveCMaskCapWords   = 4096
)

type waveCScratch struct {
	fsstTable exprjit.FSSTTable
	fsstOffs  []uint32
	fsstLit   []byte
	fsstComp  []byte
	nulls     []uint64
	outMask   []uint64
	outNulls  []uint64
	rleVals   []int64
	rleLens   []uint32
	i64Out    []int64
	order     []int
}

func (s *waveCScratch) resetForPool() bool {
	if s.fsstTable.NumSyms > 0 {
		clear(s.fsstTable.Lens[:s.fsstTable.NumSyms])
		s.fsstTable.NumSyms = 0
	}
	s.fsstOffs = memlife.ReuseCap(s.fsstOffs, sotaScratchMaxCap/4)
	s.fsstLit = memlife.ReuseBytes(s.fsstLit, 4096)
	s.fsstComp = memlife.ReuseBytes(s.fsstComp, 4096)
	s.nulls = memlife.ReuseCap(s.nulls, waveCMaskCapWords)
	s.outMask = memlife.ReuseCap(s.outMask, waveCMaskCapWords)
	s.outNulls = memlife.ReuseCap(s.outNulls, waveCMaskCapWords)
	s.rleVals = memlife.ReuseCap(s.rleVals, sotaScratchMaxCap/8)
	s.rleLens = memlife.ReuseCap(s.rleLens, sotaScratchMaxCap/4)
	s.i64Out = memlife.ReuseCap(s.i64Out, sotaScratchMaxCap/8)
	s.order = memlife.ReuseCap(s.order, sotaScratchMaxCap/8)
	return true
}

var (
	waveCScratchPool  = memlife.NewPool(func() *waveCScratch { return &waveCScratch{} }, (*waveCScratch).resetForPool)
	radixGroupAggPool = exprjit.NewRadixGroupAggPool(exprjit.RadixGroupAggConfig{})
)

func parseStripeColRaw(stripe []byte, colIdx, rows int) (columnbatch.ColType, columnbatch.Encoding, bool, []byte, []byte, bool) {
	if rows <= 0 || colIdx < 0 || len(stripe) < vcsbHeaderBytes || string(stripe[:4]) != "VCSB" || stripe[4] != 1 || stripe[5] != 0 ||
		colIdx >= int(binary.LittleEndian.Uint16(stripe[6:8])) {
		return 0, 0, false, nil, nil, false
	}
	pos := vcsbHeaderBytes
	var colType columnbatch.ColType
	var enc columnbatch.Encoding
	var flags uint8
	var payload []byte
	for i := 0; i <= colIdx; i++ {
		if len(stripe)-pos < 2 {
			return 0, 0, false, nil, nil, false
		}
		nameLen := int(binary.LittleEndian.Uint16(stripe[pos : pos+2]))
		if pos += 2; nameLen+8 > len(stripe)-pos {
			return 0, 0, false, nil, nil, false
		}
		pos += nameLen
		colType, enc, flags = columnbatch.ColType(stripe[pos]), columnbatch.Encoding(stripe[pos+1]), stripe[pos+2]
		pLen := int(binary.LittleEndian.Uint32(stripe[pos+4 : pos+8]))
		if pos += 8; pLen < 0 || pLen > len(stripe)-pos {
			return 0, 0, false, nil, nil, false
		}
		payload, pos = stripe[pos:pos+pLen], pos+pLen
	}
	if flags == vcsbColAllNull {
		return colType, enc, true, nil, nil, true
	}
	if flags == vcsbColAllValid {
		return colType, enc, false, nil, payload, true
	}
	if nb := columnbatch.NullWords(rows) * 8; flags == 0 && len(payload) >= nb {
		return colType, enc, false, payload[:nb], payload[nb:], true
	}
	return 0, 0, false, nil, nil, false
}

func decodeNullWordsLE(dst []uint64, nullData []byte, rows int) []uint64 {
	if len(nullData) == 0 {
		return nil
	}
	nw := columnbatch.NullWords(rows)
	dst = resize(dst, nw)
	for i := range nw {
		dst[i] = binary.LittleEndian.Uint64(nullData[i*8 : i*8+8])
	}
	return dst
}

func maskBitsToIndices(dst []uint32, mask []uint64, rows int) []uint32 {
	dst = dst[:0]
	for w, word := range mask {
		base := w << 6
		if base >= rows {
			break
		}
		if base+64 > rows {
			word &= (uint64(1) << uint(rows-base)) - 1
		}
		for word != 0 {
			dst = append(dst, uint32(base+bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}
	return dst
}

func buildFSSTPatternInto(t *exprjit.FSSTTable, lit, litDst, compDst []byte) (exprjit.FSSTPattern, []byte, []byte) {
	litDst, compDst = append(litDst[:0], lit...), compDst[:0]
	pat := exprjit.FSSTPattern{Literal: litDst}
	if t == nil || t.NumSyms <= 0 || len(lit) == 0 {
		return pat, litDst, compDst
	}
	direct := true
	var symBuf [8]byte
	for i := 0; i < len(lit); {
		bestCode, bestLen := -1, 0
		for c := 0; c < t.NumSyms && c < exprjit.FSSTEscapeCode; c++ {
			l := int(t.Lens[c])
			if l <= bestLen || l == 0 || i+l > len(lit) {
				continue
			}
			binary.LittleEndian.PutUint64(symBuf[:], t.Syms[c])
			if bytes.Equal(symBuf[:l], lit[i:i+l]) {
				bestCode, bestLen = c, l
			}
		}
		if bestCode < 0 {
			compDst, i, direct = append(compDst, exprjit.FSSTEscapeCode, lit[i]), i+1, false
		} else {
			compDst, i = append(compDst, byte(bestCode)), i+bestLen
		}
	}
	pat.Compressed, pat.Direct = compDst, direct && len(compDst) > 0
	return pat, litDst, compDst
}

func parseStripeFSSTCol(payload []byte, rows int, sc *waveCScratch) (exprjit.FSSTCol, bool) {
	if rows <= 0 || len(payload) < 1 || int(payload[0]) > waveCFsstMaxSymbols || 1+int(payload[0]) > len(payload) {
		return exprjit.FSSTCol{}, false
	}
	symCount := int(payload[0])
	symLens, pos, symTotal := payload[1:1+symCount], 1+symCount, 0
	for c := range symCount {
		if l := int(symLens[c]); l == 0 || l > waveCFsstMaxSymLen {
			return exprjit.FSSTCol{}, false
		} else {
			symTotal += l
		}
	}
	if pos+symTotal > len(payload) {
		return exprjit.FSSTCol{}, false
	}
	symData, pos := payload[pos:pos+symTotal], pos+symTotal
	nBlk := (rows + waveCFsstBlockRows - 1) / waveCFsstBlockRows
	pos += int(uint64(columnbatch.NullWords(nBlk))*8 + uint64(nBlk)*waveCFsstBloomBytes)
	offsBytes := (rows + 1) * 4
	if pos < 0 || pos+offsBytes+4 > len(payload) {
		return exprjit.FSSTCol{}, false
	}
	offsRaw := payload[pos : pos+offsBytes]
	pos += offsBytes
	streamLen := binary.LittleEndian.Uint32(payload[pos : pos+4])
	if pos += 4; uint64(pos)+uint64(streamLen) != uint64(len(payload)) {
		return exprjit.FSSTCol{}, false
	}
	sc.fsstOffs = resize(sc.fsstOffs, rows+1)
	var prev uint32
	for i := 0; i <= rows; i++ {
		cur := binary.LittleEndian.Uint32(offsRaw[i*4 : i*4+4])
		if (i == 0 && cur != 0) || cur < prev || cur > streamLen {
			return exprjit.FSSTCol{}, false
		}
		sc.fsstOffs[i], prev = cur, cur
	}
	if prev != streamLen {
		return exprjit.FSSTCol{}, false
	}
	clear(sc.fsstTable.Lens[:])
	sc.fsstTable.NumSyms = symCount
	var symBuf [8]byte
	for c, sOff := 0, 0; c < symCount; c++ {
		l := int(symLens[c])
		clear(symBuf[:])
		copy(symBuf[:l], symData[sOff:sOff+l])
		sc.fsstTable.Syms[c], sc.fsstTable.Lens[c], sOff = binary.LittleEndian.Uint64(symBuf[:]), uint8(l), sOff+l
	}
	return exprjit.FSSTCol{Table: &sc.fsstTable, Data: payload[pos:], Offsets: sc.fsstOffs}, true
}

// FilterFSSTColumn runs OpColRefFSSTEq/Prefix matching via vibeexpr v0.5.0 (0 B/op warm).
func FilterFSSTColumn(col exprjit.FSSTCol, pat exprjit.FSSTPattern, prefix bool, nulls []uint64, dst []uint32) ([]uint32, error) {
	if len(col.Offsets) <= 1 {
		return dst[:0], nil
	}
	rows := len(col.Offsets) - 1
	sc := waveCScratchPool.Get()
	defer waveCScratchPool.Put(sc)
	sc.outMask = resize(sc.outMask, columnbatch.NullWords(rows))
	if _, err := exprjit.EvalFSSTMatchBatch(col, pat, prefix, nulls, sc.outMask); err != nil {
		return dst[:0], err
	}
	return maskBitsToIndices(dst, sc.outMask, rows), nil
}

func tryFilterStripeFSSTZeroDecomp(stripe []byte, rows, colIdx int, needle []byte, prefix bool, dst []uint32) ([]uint32, bool) {
	colType, enc, allNull, nullData, payload, ok := parseStripeColRaw(stripe, colIdx, rows)
	if !ok || colType != columnbatch.TypeBytes || enc != columnbatch.EncFSST {
		return dst[:0], false
	}
	if allNull {
		return dst[:0], true
	}
	sc := waveCScratchPool.Get()
	defer waveCScratchPool.Put(sc)
	col, ok := parseStripeFSSTCol(payload, rows, sc)
	if !ok {
		return dst[:0], false
	}
	var pat exprjit.FSSTPattern
	pat, sc.fsstLit, sc.fsstComp = buildFSSTPatternInto(col.Table, needle, sc.fsstLit, sc.fsstComp)
	nulls := decodeNullWordsLE(sc.nulls, nullData, rows)
	if nulls != nil {
		sc.nulls = nulls
	}
	sc.outMask = resize(sc.outMask, columnbatch.NullWords(rows))
	if _, err := exprjit.EvalFSSTMatchBatch(col, pat, prefix, nulls, sc.outMask); err != nil {
		return dst[:0], false
	}
	return maskBitsToIndices(dst, sc.outMask, rows), true
}

// EvalJSONBColumnI64 / EvalJSONBColumnF64 wrap OpJSONBGetI64/F64 batch extraction (0 B/op warm).
func EvalJSONBColumnI64(col exprjit.JSONBCol, key []byte, nulls []uint64, out []int64, outNulls []uint64) (uint64, error) {
	return exprjit.EvalJSONBGetI64Batch(col, key, nulls, out, outNulls)
}

func EvalJSONBColumnF64(col exprjit.JSONBCol, key []byte, nulls []uint64, out []float64, outNulls []uint64) (uint64, error) {
	return exprjit.EvalJSONBGetF64Batch(col, key, nulls, out, outNulls)
}

// FilterJSONBColumnI64Range extracts key as int64 and emits rows with lo <= v <= hi (0 B/op warm).
func FilterJSONBColumnI64Range(col exprjit.JSONBCol, key []byte, nulls []uint64, lo, hi int64, hasLo, hasHi bool, dst []uint32) ([]uint32, error) {
	if len(col.Offsets) <= 1 {
		return dst[:0], nil
	}
	rows := len(col.Offsets) - 1
	sc := waveCScratchPool.Get()
	defer waveCScratchPool.Put(sc)
	sc.i64Out, sc.outNulls = resize(sc.i64Out, rows), resize(sc.outNulls, columnbatch.NullWords(rows))
	if _, err := exprjit.EvalJSONBGetI64Batch(col, key, nulls, sc.i64Out, sc.outNulls); err != nil {
		return dst[:0], err
	}
	dst = dst[:0]
	for r := range rows {
		if (sc.outNulls[r>>6] & (uint64(1) << uint(r&63))) == 0 {
			if v := sc.i64Out[r]; (!hasLo || v >= lo) && (!hasHi || v <= hi) {
				dst = append(dst, uint32(r))
			}
		}
	}
	return dst, nil
}

// EvalRLEColumnAgg computes O(numRuns) COUNT/SUM/MIN/MAX with exact overflow detection.
func EvalRLEColumnAgg(col exprjit.RLECol, nulls []uint64) (exprjit.EvalResult, bool, error) {
	return exprjit.EvalRLEAggARM64(col, nulls)
}

func tryAggStripeRLEInt64(stripe []byte, rows, colIdx int, sc *waveCScratch) (exprjit.EvalResult, bool) {
	colType, enc, allNull, nullData, payload, ok := parseStripeColRaw(stripe, colIdx, rows)
	if !ok || colType != columnbatch.TypeInt64 || enc != columnbatch.EncRLE {
		return exprjit.EvalResult{}, false
	}
	if allNull {
		return exprjit.EvalResult{}, true
	}
	if len(payload) < 4 {
		return exprjit.EvalResult{}, false
	}
	runs := int(binary.LittleEndian.Uint32(payload[:4]))
	if runs < 0 || runs > rows || len(payload) != 4+runs*10 {
		return exprjit.EvalResult{}, false
	}
	sc.rleVals, sc.rleLens = resize(sc.rleVals, runs), resize(sc.rleLens, runs)
	rowSum, off := 0, 4
	for i := range runs {
		rl := int(binary.LittleEndian.Uint16(payload[off : off+2]))
		if rl == 0 || rowSum+rl > rows {
			return exprjit.EvalResult{}, false
		}
		sc.rleLens[i], sc.rleVals[i] = uint32(rl), int64(binary.LittleEndian.Uint64(payload[off+2:off+10]))
		rowSum, off = rowSum+rl, off+10
	}
	if rowSum != rows {
		return exprjit.EvalResult{}, false
	}
	nulls := decodeNullWordsLE(sc.nulls, nullData, rows)
	if nulls != nil {
		sc.nulls = nulls
	}
	res, ovf, err := exprjit.EvalRLEAggARM64(exprjit.RLECol{Values: sc.rleVals, RunLens: sc.rleLens, TotalRows: rows}, nulls)
	if err != nil || ovf {
		return exprjit.EvalResult{}, false
	}
	return res, true
}

func tryAccumulateStripeRLEAggs(p *plan, projCols, valToBatch, numToBatch []int, stripe []byte, rows int, aggs []columnarAggState) bool {
	if p == nil || len(p.columns) == 0 || rows < 0 || len(aggs) < len(p.columns) {
		return false
	}
	var sc *waveCScratch
	defer func() {
		if sc != nil {
			waveCScratchPool.Put(sc)
		}
	}()
	var cachedCol [8]int
	var cachedRes [8]exprjit.EvalResult
	var localBuf [8]columnarAggState
	cachedN, local := 0, stackOrAlloc(localBuf[:], len(p.columns))
	copy(local, aggs[:len(p.columns)])
	lookup := func(phys int) (exprjit.EvalResult, bool) {
		for k := range cachedN {
			if cachedCol[k] == phys {
				return cachedRes[k], true
			}
		}
		if sc == nil {
			sc = waveCScratchPool.Get()
		}
		res, ok := tryAggStripeRLEInt64(stripe, rows, phys, sc)
		if ok && cachedN < len(cachedCol) {
			cachedCol[cachedN], cachedRes[cachedN], cachedN = phys, res, cachedN+1
		}
		return res, ok
	}
	for ci, pc := range p.columns {
		st := &local[ci]
		if pc.agg == aggCount && pc.value < 0 {
			st.count += int64(rows)
			continue
		}
		slot := -1
		if pc.agg == aggCount {
			slot = valToBatch[pc.value]
		} else if (pc.agg == aggSum || pc.agg == aggAvg || pc.agg == aggMin || pc.agg == aggMax) && pc.num >= 0 && pc.num < len(numToBatch) {
			slot = numToBatch[pc.num]
		}
		if slot < 0 || slot >= len(projCols) {
			return false
		}
		res, ok := lookup(projCols[slot])
		if !ok {
			return false
		}
		switch pc.agg {
		case aggCount:
			st.count += int64(res.Count)
		case aggSum, aggAvg:
			total, ok := checkedAddInt64(st.sumI64, res.Sum)
			if !ok {
				return false
			}
			st.colType, st.scale, st.sumI64, st.count = columnbatch.TypeInt64, 0, total, st.count+int64(res.Count)
		case aggMin, aggMax:
			st.colType, st.scale = columnbatch.TypeInt64, 0
			if res.HasMin {
				mergeExtremeI64(&st.hasExtreme, &st.minI64, &st.maxI64, res.Min, res.Max)
				st.count += int64(res.Count)
			}
		default:
			return false
		}
	}
	copy(aggs[:len(p.columns)], local)
	return true
}

// EvalByteSliceInt64RangeMask / FilterByteSliceInt64Range run MSB-first vertical filtering (0 B/op warm).
func EvalByteSliceInt64RangeMask(col exprjit.ByteSliceCol, lo, hi int64, loIncl, hiIncl bool, outMask []uint64) (uint64, error) {
	uLo, uHi := exprjit.ByteSliceRangeBoundsI64(lo, hi)
	return exprjit.EvalByteSliceRange(col, uLo, uHi, loIncl, hiIncl, outMask)
}

func FilterByteSliceInt64Range(col exprjit.ByteSliceCol, lo, hi int64, loIncl, hiIncl bool, dst []uint32) ([]uint32, error) {
	if col.NumRows <= 0 {
		return dst[:0], nil
	}
	sc := waveCScratchPool.Get()
	defer waveCScratchPool.Put(sc)
	sc.outMask = resize(sc.outMask, columnbatch.NullWords(col.NumRows))
	if _, err := EvalByteSliceInt64RangeMask(col, lo, hi, loIncl, hiIncl, sc.outMask); err != nil {
		return dst[:0], err
	}
	return maskBitsToIndices(dst, sc.outMask, col.NumRows), nil
}

// WithRadixGroupAgg runs grouped COUNT/SUM/MIN/MAX on a pooled off-heap vibemem executor (0 B/op warm).
func WithRadixGroupAgg(keys, vals []int64, keyNulls, valNulls []uint64, fn func(exprjit.RadixGroupAggResult) error) error {
	ex := radixGroupAggPool.Get()
	if ex == nil {
		var err error
		if ex, err = exprjit.NewRadixParallelGroupAggExecutor(exprjit.RadixGroupAggConfig{}); err != nil {
			return err
		}
	}
	defer radixGroupAggPool.Put(ex)
	res, err := ex.Execute(keys, vals, keyNulls, valNulls)
	if err != nil {
		return err
	}
	return fn(res)
}

type columnarRadixInt64GroupSpec struct {
	groupValPath, valNumPath      int
	hasVal, hasSum, orderBy, desc bool
}

func (p *plan) matchColumnarRadixInt64Group() (columnarRadixInt64GroupSpec, bool) {
	if p == nil || !p.grouped || p.where != nil || len(p.groupCols) != 1 || len(p.groupPostOrder) != 0 || len(p.columns) == 0 || len(p.order) > 1 {
		return columnarRadixInt64GroupSpec{}, false
	}
	spec := columnarRadixInt64GroupSpec{groupValPath: p.groupCols[0], valNumPath: -1}
	if len(p.order) == 1 {
		if p.order[0].slot != 0 {
			return columnarRadixInt64GroupSpec{}, false
		}
		spec.orderBy, spec.desc = true, p.order[0].dir.descending()
	}
	for _, pc := range p.columns {
		switch pc.agg {
		case aggNone:
			if pc.slot != 0 {
				return columnarRadixInt64GroupSpec{}, false
			}
		case aggCount:
			if pc.value >= 0 {
				return columnarRadixInt64GroupSpec{}, false
			}
		case aggSum, aggMin, aggMax:
			if pc.num < 0 || pc.num >= len(p.numPaths) || (spec.hasVal && spec.valNumPath != pc.num) {
				return columnarRadixInt64GroupSpec{}, false
			}
			spec.hasVal, spec.valNumPath, spec.hasSum = true, pc.num, spec.hasSum || pc.agg == aggSum
		default:
			return columnarRadixInt64GroupSpec{}, false
		}
	}
	return spec, true
}

func (p *plan) emitRadixGroupResult(e *Exec, res exprjit.RadixGroupAggResult, spec columnarRadixInt64GroupSpec, sc *waveCScratch) error {
	n := res.NumGroups
	var idx []int
	if spec.orderBy && n > 1 {
		idx = resize(sc.order, n)
		for i := range n {
			idx[i] = i
		}
		keys := res.Keys
		slices.SortFunc(idx, func(a, b int) int {
			if spec.desc {
				return cmp.Compare(keys[b], keys[a])
			}
			return cmp.Compare(keys[a], keys[b])
		})
		sc.order = idx
	}
	outRows := n
	if p.hasLimit && p.limit < outRows {
		outRows = p.limit
	}
	r := &e.Result
	if err := r.prepare(p, outRows); err != nil {
		return err
	}
	for ci, pc := range p.columns {
		cells := r.Columns[ci].Cells
		for row := range outRows {
			gi := row
			if idx != nil {
				gi = idx[row]
			}
			switch pc.agg {
			case aggNone:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Keys[gi])}
			case aggCount:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: res.Counts[gi]}
			case aggSum:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Sums[gi])}
			case aggMin:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Mins[gi])}
			case aggMax:
				cells[row] = Cell{kind: TypeNumber, flag: cellInteger, word: uint64(res.Maxs[gi])}
			}
		}
	}
	r.RowCount = outRows
	return nil
}

func (p *plan) tryRunFileColumnarRadixGroupJIT(e *Exec, snapshot *durable.Snapshot, projCols []int, sc *fileColumnarScratch, stats ExecStats) (bool, error) {
	spec, ok := p.matchColumnarRadixInt64Group()
	if !ok {
		return false, nil
	}
	gSlot := sc.valToBatch[spec.groupValPath]
	if gSlot < 0 || gSlot >= len(projCols) {
		return false, nil
	}
	gPhys, vPhys := projCols[gSlot], -1
	if spec.hasVal {
		vSlot := sc.numToBatch[spec.valNumPath]
		if vSlot < 0 || vSlot >= len(projCols) {
			return false, nil
		}
		vPhys = projCols[vSlot]
	}
	gCol, vCol, batches, peakRows, hit := acquireVCSBCachedCols(snapshot, gPhys, vPhys)
	if !hit {
		return false, nil
	}
	defer func() {
		gCol.offHeap.release()
		if vPhys >= 0 && vPhys != gPhys {
			vCol.offHeap.release()
		}
	}()
	if gCol.hasNulls || (spec.hasVal && vCol.hasNulls) || (spec.hasSum && !vCol.safeSum) {
		return false, nil
	}
	gVals := gCol.offHeap.slice.Data()
	vVals := gVals
	if spec.hasVal {
		vVals = vCol.offHeap.slice.Data()
	}
	wsc := waveCScratchPool.Get()
	defer waveCScratchPool.Put(wsc)
	var used2Pass bool
	var emitErr error
	if err := WithRadixGroupAgg(gVals, vVals, nil, nil, func(res exprjit.RadixGroupAggResult) error {
		used2Pass = res.Used2Pass
		emitErr = p.emitRadixGroupResult(e, res, spec, wsc)
		return emitErr
	}); err != nil {
		if emitErr != nil {
			return true, emitErr
		}
		return false, nil
	}
	workers := 1
	if used2Pass {
		workers = max(1, runtime.GOMAXPROCS(0))
	}
	e.finishFileColumnarStats(stats, workers, len(projCols), uint64(len(gVals)), batches, peakRows)
	return true, nil
}

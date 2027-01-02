package query

import (
	"hash/maphash"
	"sync"

	exprjit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibemem/memlife"
)

var (
	nativeSemiJoinOnce sync.Once
	nativeSemiJoinCC   *exprjit.CodeCache
	nativeProbeProgs   [exprjit.MaxProbeTables][1 << exprjit.MaxProbeTables]struct {
		once sync.Once
		prog *exprjit.CompiledProgram
	}
	nativeSemiJoinPool = memlife.NewPool(
		func() *exprjit.EvalInput { return &exprjit.EvalInput{} },
		func(in *exprjit.EvalInput) bool {
			*in = exprjit.EvalInput{}
			return true
		},
	)
	nativeProbeBufPool = memlife.NewPool(
		func() *nativeProbeScratch { return &nativeProbeScratch{} },
		func(s *nativeProbeScratch) bool { return cap(s.candidates) <= 1<<20 },
	)
)

type nativeProbeScratch struct {
	digests    [exprjit.MaxProbeTables][]int64
	nullBits   [exprjit.MaxProbeTables][]uint64
	candidates []uint32
	verifyIdx  []uint32
	matched    []uint64
}

func (s *nativeProbeScratch) ensureDigests(slot, n int) []int64 {
	if cap(s.digests[slot]) < n {
		s.digests[slot] = make([]int64, n)
	} else {
		s.digests[slot] = s.digests[slot][:n]
	}
	return s.digests[slot]
}

func (s *nativeProbeScratch) ensureCandidates(n int) []uint32 {
	if cap(s.candidates) < n {
		s.candidates = make([]uint32, n)
	} else {
		s.candidates = s.candidates[:n]
	}
	return s.candidates
}

func (s *nativeProbeScratch) ensureVerifyIdx(n int) []uint32 {
	if cap(s.verifyIdx) < n {
		s.verifyIdx = make([]uint32, 0, n)
	} else {
		s.verifyIdx = s.verifyIdx[:0]
	}
	return s.verifyIdx
}

func (s *nativeProbeScratch) ensureMatched(n int) []uint64 {
	words := (n + 63) >> 6
	if cap(s.matched) < words {
		s.matched = make([]uint64, words)
	} else {
		s.matched = s.matched[:words]
	}
	clear(s.matched)
	return s.matched
}

func (s *nativeProbeScratch) ensureNullBits(slot, n int) []uint64 {
	words := (n + 63) >> 6
	if cap(s.nullBits[slot]) < words {
		s.nullBits[slot] = make([]uint64, words)
	} else {
		s.nullBits[slot] = s.nullBits[slot][:words]
	}
	clear(s.nullBits[slot])
	return s.nullBits[slot]
}

func getNativeProbeCache() *exprjit.CodeCache {
	nativeSemiJoinOnce.Do(func() {
		if !exprjit.NativeJITSupported() {
			return
		}
		nativeSemiJoinCC = SharedExprJIT().Cache()
		if nativeSemiJoinCC == nil {
			nativeSemiJoinCC = exprjit.NewCodeCache(0)
		}
	})
	return nativeSemiJoinCC
}

// getNativeFusedProbeProg compiles and caches a fused multi-table probe program
// covering 1..MaxProbeTables slots. Bit s of antiMask selects anti-join
// (OpIsNull OR OpNot(OpAnd(OpBloomProbe, OpHashProbeSlotExists))) vs semi-join
// (OpAnd(OpBloomProbe, OpHashProbeSlotExists)).
func getNativeFusedProbeProg(nTables int, antiMask uint8) *exprjit.CompiledProgram {
	if nTables < 1 || nTables > exprjit.MaxProbeTables || antiMask >= (1<<uint(nTables)) {
		return nil
	}
	entry := &nativeProbeProgs[nTables-1][antiMask]
	entry.once.Do(func() {
		cc := getNativeProbeCache()
		if cc == nil {
			return
		}
		nodes := make([]exprjit.Node, 0, nTables*7)
		root := int32(-1)
		for s := range nTables {
			col := int32(len(nodes))
			nodes = append(nodes, exprjit.ColRef(uint8(s)))
			bp := int32(len(nodes))
			nodes = append(nodes, exprjit.BloomProbe(uint8(s), col))
			hp := int32(len(nodes))
			nodes = append(nodes, exprjit.HashProbeSlotExists(uint8(s), col))
			hit := int32(len(nodes))
			nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, bp, hp))
			term := hit
			if (antiMask>>uint(s))&1 != 0 {
				neg := int32(len(nodes))
				nodes = append(nodes, exprjit.Unary(exprjit.OpNot, hit))
				isNull := int32(len(nodes))
				nodes = append(nodes, exprjit.Unary(exprjit.OpIsNull, col))
				term = int32(len(nodes))
				nodes = append(nodes, exprjit.Binary(exprjit.OpOr, isNull, neg))
			}
			if root < 0 {
				root = term
			} else {
				andNode := int32(len(nodes))
				nodes = append(nodes, exprjit.Binary(exprjit.OpAnd, root, term))
				root = andNode
			}
		}
		cp, err := cc.Compile(&exprjit.Program{
			NumCols:    nTables,
			FilterNode: int(root),
			ValueNode:  -1,
			GroupCol:   -1,
			Sink:       exprjit.SinkFilterIndices,
			Nodes:      nodes,
		})
		if err == nil && cp.IsNative() {
			entry.prog = cp
		}
	})
	return entry.prog
}

func getNativeSemiJoinProg() *exprjit.CompiledProgram {
	return getNativeFusedProbeProg(1, 0)
}

func getNativeAntiJoinProg() *exprjit.CompiledProgram {
	return getNativeFusedProbeProg(1, 1)
}

func (b *joinBuild) probeInt64SemiNative(
	dst []uint32,
	keys []int64,
	start, end int,
	sc *joinProbeScratch,
) ([]uint32, bool) {
	return b.probeInt64RowsNative(dst, keys, nil, start, end, joinProbeSemi, sc)
}

func copyShiftedNullBits(dst, src []uint64, start, n int) {
	words := (n + 63) >> 6
	baseWord := start >> 6
	shift := uint(start) & 63
	inv := 64 - shift
	srcLen := len(src)
	for w := range words {
		idx := baseWord + w
		var lo, hi uint64
		if idx < srcLen {
			lo = src[idx] >> shift
		}
		if idx+1 < srcLen {
			hi = src[idx+1] << inv
		}
		dst[w] = lo | hi
	}
}

func appendComplementRows(dst []uint32, base, n int, hits []uint32) []uint32 {
	need := n - len(hits)
	if need > 0 && cap(dst)-len(dst) < need {
		grown := make([]uint32, len(dst), len(dst)+need)
		copy(grown, dst)
		dst = grown
	}
	pos := 0
	for _, h := range hits {
		hi := int(h)
		if hi >= n {
			break
		}
		for j := pos; j < hi; j++ {
			dst = append(dst, uint32(base+j))
		}
		if hi >= pos {
			pos = hi + 1
		}
	}
	for j := pos; j < n; j++ {
		dst = append(dst, uint32(base+j))
	}
	return dst
}

func (b *joinBuild) probeInt64RowsNative(
	dst []uint32,
	keys []int64,
	nulls []uint64,
	start, end int,
	kind joinProbeKind,
	sc *joinProbeScratch,
) ([]uint32, bool) {
	// For anti-joins, running the short-circuiting semi-join kernel
	// (OpAnd(OpBloomProbe, OpHashProbeSlotExists)) and emitting the ascending
	// complement skips hash-table probes on every Bloom miss and keeps NULL
	// keys unmatched (since NULL fails the semi-join predicate).
	cp := getNativeSemiJoinProg()
	aux := b.ensureNativeSemiTables()
	if cp == nil || aux == nil {
		return dst, false
	}
	in := nativeSemiJoinPool.Get()
	defer nativeSemiJoinPool.Put(in)
	in.ProbeSlotKeys[0] = aux.nativeKeys
	in.ProbeSlotOccupied[0] = aux.nativeOcc
	in.BloomBlocks[0] = aux.nativeBloom
	in.BloomBlockMask[0] = aux.nativeBloomMask
	isAnti := kind == joinProbeAnti
	if start == 0 && len(nulls) == 0 && !isAnti {
		in.ColNoNullMask = 1
		if len(dst) == 0 && cap(dst) >= end {
			in.RowCount = end
			in.Cols[0] = keys[:end]
			in.OutIndices = dst[:end]
			var res exprjit.EvalResult
			if err := cp.Eval(in, &res); err != nil {
				return dst, false
			}
			sc.stats.Tested += uint64(end)
			sc.stats.Admitted += uint64(res.Count)
			sc.stats.Probed += uint64(res.Count)
			sc.stats.Matched += uint64(res.Count)
			return dst[:res.Count], true
		}
	}
	if start == 0 && isAnti {
		ps := nativeProbeBufPool.Get()
		defer nativeProbeBufPool.Put(ps)
		cands := ps.ensureCandidates(end)
		in.RowCount = end
		in.Cols[0] = keys[:end]
		if len(nulls) > 0 {
			in.ColNulls[0] = nulls
		} else {
			in.ColNoNullMask = 1
		}
		in.OutIndices = cands
		var res exprjit.EvalResult
		if err := cp.Eval(in, &res); err != nil {
			return dst, false
		}
		dst = appendComplementRows(dst, 0, end, cands[:res.Count])
		sc.stats.Tested += uint64(end)
		sc.stats.Admitted += uint64(res.Count)
		sc.stats.Probed += uint64(res.Count)
		sc.stats.Matched += uint64(end) - uint64(res.Count)
		return dst, true
	}
	outBuf := sc.admittedIdx[:]
	var ps *nativeProbeScratch
	var tested, admitted, matched uint64
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		n := hi - base
		in.RowCount = n
		in.Cols[0] = keys[base:hi]
		if len(nulls) > 0 {
			// Shift bitset into pooled scratch only when base is unaligned.
			if base&63 == 0 {
				in.ColNulls[0] = nulls[base>>6:]
				in.ColNoNullMask = 0
			} else {
				if ps == nil {
					ps = nativeProbeBufPool.Get()
				}
				chunkNulls := ps.ensureNullBits(0, n)
				copyShiftedNullBits(chunkNulls, nulls, base, n)
				in.ColNulls[0] = chunkNulls
				in.ColNoNullMask = 0
			}
		} else {
			in.ColNulls[0] = nil
			in.ColNoNullMask = 1
		}
		in.OutIndices = outBuf[:n]
		var res exprjit.EvalResult
		if err := cp.Eval(in, &res); err != nil {
			if ps != nil {
				nativeProbeBufPool.Put(ps)
			}
			return dst, false
		}
		hits := outBuf[:res.Count]
		if isAnti {
			dst = appendComplementRows(dst, base, n, hits)
			matched += uint64(n) - uint64(res.Count)
		} else {
			for _, h := range hits {
				dst = append(dst, uint32(base)+h)
			}
			matched += uint64(res.Count)
		}
		tested += uint64(n)
		admitted += uint64(res.Count)
	}
	if ps != nil {
		nativeProbeBufPool.Put(ps)
	}
	sc.stats.Tested += tested
	sc.stats.Admitted += admitted
	sc.stats.Probed += admitted
	sc.stats.Matched += matched
	return dst, true
}

func (b *joinBuild) probeStringRowsNative(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	sc *joinProbeScratch,
) ([]uint32, bool) {
	cp := getNativeSemiJoinProg()
	aux := b.ensureNativeSemiTables()
	if cp == nil || aux == nil || aux.nativeKind != joinNativeString {
		return dst, false
	}
	n := end - start
	if n <= 0 {
		return dst, true
	}
	ps := nativeProbeBufPool.Get()
	defer nativeProbeBufPool.Put(ps)
	digests := ps.ensureDigests(0, n)
	nullBits := ps.ensureNullBits(0, n)
	hasNull := false
	seed := b.seed
	subKeys := keys[start:end]
	for j, cell := range subKeys {
		if cell.kind != kindString {
			nullBits[j>>6] |= uint64(1) << (uint(j) & 63)
			hasNull = true
			digests[j] = 0
			continue
		}
		digests[j] = hashStringJoinDigest(seed, cell.sval)
	}
	cands := ps.ensureCandidates(n)
	in := nativeSemiJoinPool.Get()
	defer nativeSemiJoinPool.Put(in)
	in.RowCount = n
	in.Cols[0] = digests
	if hasNull {
		in.ColNulls[0] = nullBits
	} else {
		in.ColNoNullMask = 1
	}
	in.ProbeSlotKeys[0] = aux.nativeKeys
	in.ProbeSlotOccupied[0] = aux.nativeOcc
	in.BloomBlocks[0] = aux.nativeBloom
	in.BloomBlockMask[0] = aux.nativeBloomMask
	in.OutIndices = cands
	var res exprjit.EvalResult
	if err := cp.Eval(in, &res); err != nil {
		return dst, false
	}
	hits := cands[:res.Count]
	sc.stats.Tested += uint64(n)
	sc.stats.Admitted += uint64(len(hits))
	sc.stats.Probed += uint64(len(hits))
	if kind == joinProbeSemi {
		var matchedCount uint64
		for _, localIdx := range hits {
			if b.hasHash(subKeys[localIdx], uint64(digests[localIdx])) {
				dst = append(dst, uint32(start)+localIdx)
				matchedCount++
			}
		}
		sc.stats.Matched += matchedCount
		return dst, true
	}
	if len(hits) == 0 {
		dst = appendComplementRows(dst, start, n, nil)
		return dst, true
	}
	matched := ps.ensureMatched(n)
	var matchedCount uint64
	for _, localIdx := range hits {
		if b.hasHash(subKeys[localIdx], uint64(digests[localIdx])) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			matchedCount++
		}
	}
	sc.stats.Matched += matchedCount
	for j := range n {
		if (matched[j>>6]>>(uint(j)&63))&1 == 0 {
			dst = append(dst, uint32(start+j))
		}
	}
	return dst, true
}

// probeCompositeRowsMorsel evaluates [start, end) of composite (int64, string/UUID)
// keys for SEMI or ANTI join. When native JIT is available and eligible, it
// pre-filters 64-bit composite digests via OpBloomProbe + OpHashProbeSlotExists
// and performs exact full-key verification ONLY on the surviving candidates
// (zero false positives, zero false negatives, exact NULL semantics).
func (b *joinBuild) probeCompositeRowsMorsel(
	dst []uint32,
	keys []joinCompositeKey,
	nulls []uint64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	if !b.active || !b.isComposite || start >= end {
		if kind == joinProbeAnti && !b.active {
			for i := start; i < end; i++ {
				dst = append(dst, uint32(i))
			}
		}
		return dst
	}
	n := end - start
	if useBloom && len(b.aux.compEntries) >= 64 && exprjit.NativeJITSupported() &&
		(b.nativeSemiReady() || n >= max(256, len(b.aux.compEntries)*4)) {
		if out, ok := b.probeCompositeRowsNative(dst, keys, nulls, start, end, kind, sc); ok {
			return out
		}
	}
	return b.probeCompositeRowsGo(dst, keys, nulls, start, end, kind, useBloom, sc)
}

func (b *joinBuild) probeCompositeRowsNative(
	dst []uint32,
	keys []joinCompositeKey,
	nulls []uint64,
	start, end int,
	kind joinProbeKind,
	sc *joinProbeScratch,
) ([]uint32, bool) {
	cp := getNativeSemiJoinProg()
	aux := b.ensureNativeSemiTables()
	if cp == nil || aux == nil || aux.nativeKind != joinNativeComposite {
		return dst, false
	}
	n := end - start
	ps := nativeProbeBufPool.Get()
	defer nativeProbeBufPool.Put(ps)
	digests := ps.ensureDigests(0, n)
	hasNull := len(nulls) > 0
	var nullSlice []uint64
	if hasNull {
		if start&63 == 0 {
			nullSlice = nulls[start>>6:]
		} else {
			nb := ps.ensureNullBits(0, n)
			copyShiftedNullBits(nb, nulls, start, n)
			nullSlice = nb
		}
	}
	seed := b.seed
	subKeys := keys[start:end]
	if hasNull {
		for j, k := range subKeys {
			if (nullSlice[j>>6]>>(uint(j)&63))&1 != 0 {
				digests[j] = 0
				continue
			}
			digests[j] = int64(hashCompositeJoinKey(seed, k.id, k.tag))
		}
	} else {
		for j, k := range subKeys {
			digests[j] = int64(hashCompositeJoinKey(seed, k.id, k.tag))
		}
	}
	cands := ps.ensureCandidates(n)
	in := nativeSemiJoinPool.Get()
	defer nativeSemiJoinPool.Put(in)
	in.RowCount = n
	in.Cols[0] = digests
	if hasNull {
		in.ColNulls[0] = nullSlice
	} else {
		in.ColNoNullMask = 1
	}
	in.ProbeSlotKeys[0] = aux.nativeKeys
	in.ProbeSlotOccupied[0] = aux.nativeOcc
	in.BloomBlocks[0] = aux.nativeBloom
	in.BloomBlockMask[0] = aux.nativeBloomMask
	in.OutIndices = cands
	var res exprjit.EvalResult
	if err := cp.Eval(in, &res); err != nil {
		return dst, false
	}
	hits := cands[:res.Count]
	sc.stats.Tested += uint64(n)
	sc.stats.Admitted += uint64(len(hits))
	sc.stats.Probed += uint64(len(hits))
	if kind == joinProbeSemi {
		var matchedCount uint64
		for _, localIdx := range hits {
			k := subKeys[localIdx]
			if b.hasCompositeHash(k.id, k.tag, uint64(digests[localIdx])) {
				dst = append(dst, uint32(start)+localIdx)
				matchedCount++
			}
		}
		sc.stats.Matched += matchedCount
		return dst, true
	}
	if len(hits) == 0 {
		dst = appendComplementRows(dst, start, n, nil)
		return dst, true
	}
	matched := ps.ensureMatched(n)
	var matchedCount uint64
	for _, localIdx := range hits {
		k := subKeys[localIdx]
		if b.hasCompositeHash(k.id, k.tag, uint64(digests[localIdx])) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			matchedCount++
		}
	}
	sc.stats.Matched += matchedCount
	for j := range n {
		if (matched[j>>6]>>(uint(j)&63))&1 == 0 {
			dst = append(dst, uint32(start+j))
		}
	}
	return dst, true
}

func (b *joinBuild) probeCompositeRowsGo(
	dst []uint32,
	keys []joinCompositeKey,
	nulls []uint64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		chunkLen := min(base+joinProbeChunkSize, end) - base
		nn := 0
		for j := range chunkLen {
			idx := base + j
			if len(nulls) > 0 && (nulls[idx>>6]>>(uint(idx)&63))&1 != 0 {
				continue
			}
			k := keys[idx]
			sc.hashes[nn] = hashCompositeJoinKey(seed, k.id, k.tag)
			sc.nonNullIdx[nn] = uint32(j)
			nn++
		}
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, nn, sc, &pr)
		var matchedCount uint64
		if kind == joinProbeSemi {
			for _, ai := range admitted {
				probeIdx := uint32(base) + sc.nonNullIdx[ai]
				k := keys[probeIdx]
				if b.hasCompositeHash(k.id, k.tag, sc.hashes[ai]) {
					dst = append(dst, probeIdx)
					matchedCount++
				}
			}
			sc.stats.Probed += uint64(len(admitted))
			sc.stats.Matched += matchedCount
			continue
		}
		var matched [4]uint64
		for _, ai := range admitted {
			localIdx := sc.nonNullIdx[ai]
			probeIdx := uint32(base) + localIdx
			k := keys[probeIdx]
			if b.hasCompositeHash(k.id, k.tag, sc.hashes[ai]) {
				matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
				matchedCount++
			}
		}
		sc.stats.Probed += uint64(len(admitted))
		sc.stats.Matched += matchedCount
		dst = appendUnmatchedRows(dst, base, chunkLen, &matched)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// joinFusedProbeSpec describes one semi- or anti-join probe fused into a
// single multi-table native JIT pass (up to exprjit.MaxProbeTables = 4).
type joinFusedProbeSpec struct {
	build    *joinBuild
	intKeys  []int64
	strKeys  []scalar
	compKeys []joinCompositeKey
	nulls    []uint64
	anti     bool
}

func (s *joinFusedProbeSpec) isNull(row int) bool {
	if len(s.strKeys) > 0 {
		return s.strKeys[row].kind != kindString
	}
	return len(s.nulls) > 0 && (s.nulls[row>>6]>>(uint(row)&63))&1 != 0
}

func (s *joinFusedProbeSpec) matchExact(row int) bool {
	if s.isNull(row) {
		return false
	}
	switch {
	case len(s.intKeys) > 0:
		k := s.intKeys[row]
		return s.build.hasInt64Hash(k, hashExactJoinInt64(s.build.seed, k))
	case len(s.strKeys) > 0:
		cell := s.strKeys[row]
		return s.build.hasHash(cell, uint64(hashStringJoinDigest(s.build.seed, cell.sval)))
	case len(s.compKeys) > 0:
		k := s.compKeys[row]
		return s.build.hasComposite(k.id, k.tag)
	default:
		return false
	}
}

func (s *joinFusedProbeSpec) fillDigest(dst []int64, nullOut []uint64, rowCount int) (hasNull bool) {
	seed := s.build.seed
	switch {
	case len(s.strKeys) > 0:
		for r := range rowCount {
			cell := s.strKeys[r]
			if cell.kind != kindString {
				nullOut[r>>6] |= uint64(1) << (uint(r) & 63)
				hasNull = true
				dst[r] = 0
				continue
			}
			dst[r] = hashStringJoinDigest(seed, cell.sval)
		}
	case len(s.compKeys) > 0:
		hasNull = len(s.nulls) > 0
		for r := range rowCount {
			if hasNull && (s.nulls[r>>6]>>(uint(r)&63))&1 != 0 {
				dst[r] = 0
				continue
			}
			k := s.compKeys[r]
			dst[r] = int64(hashCompositeJoinKey(seed, k.id, k.tag))
		}
	}
	return hasNull
}

// probeFusedNative evaluates 1..exprjit.MaxProbeTables simultaneous semi- and
// anti-joins in one fused native JIT pass using OpBloomProbe,
// OpHashProbeSlotExists, OpNot, and OpIsNull, then runs exact full-key
// verification ONLY on surviving candidates for digest-keyed (string or
// composite) tables. Falls back to exact Go verification when native JIT is
// unavailable or any table is ineligible.
func probeFusedNative(
	dst []uint32,
	specs []joinFusedProbeSpec,
	rowCount int,
	sc *joinProbeScratch,
) ([]uint32, bool) {
	if len(specs) == 0 || len(specs) > exprjit.MaxProbeTables || rowCount <= 0 {
		return dst, len(specs) > 0 && rowCount == 0
	}
	if !exprjit.NativeJITSupported() {
		return probeFusedGo(dst, specs, rowCount, sc), false
	}
	var auxes [exprjit.MaxProbeTables]*joinBuildAux
	for i := range specs {
		b := specs[i].build
		if b == nil || !b.active || b.sem != semanticDefault {
			return probeFusedGo(dst, specs, rowCount, sc), false
		}
		aux := b.ensureNativeSemiTables()
		if aux == nil {
			return probeFusedGo(dst, specs, rowCount, sc), false
		}
		auxes[i] = aux
	}
	ps := nativeProbeBufPool.Get()
	defer nativeProbeBufPool.Put(ps)
	in := nativeSemiJoinPool.Get()
	defer nativeSemiJoinPool.Put(in)

	var digestSemi [exprjit.MaxProbeTables]int
	var digestAnti [exprjit.MaxProbeTables]int
	nNative, nDigestSemi, nDigestAnti := 0, 0, 0
	var antiMask uint8

	for i := range specs {
		sp := &specs[i]
		aux := auxes[i]
		isExact := aux.nativeKind == joinNativeInt64 && len(sp.intKeys) >= rowCount
		if !isExact && sp.anti {
			// Digest-keyed anti-joins cannot reject on a digest hit (hash collision
			// would cause a false negative); verify them on the surviving candidates.
			digestAnti[nDigestAnti] = i
			nDigestAnti++
			continue
		}
		slot := nNative
		in.ProbeSlotKeys[slot] = aux.nativeKeys
		in.ProbeSlotOccupied[slot] = aux.nativeOcc
		in.BloomBlocks[slot] = aux.nativeBloom
		in.BloomBlockMask[slot] = aux.nativeBloomMask
		if isExact {
			in.Cols[slot] = sp.intKeys[:rowCount]
			if len(sp.nulls) > 0 {
				in.ColNulls[slot] = sp.nulls
			} else {
				in.ColNoNullMask |= uint32(1) << uint(slot)
			}
			if sp.anti {
				antiMask |= uint8(1) << uint(slot)
			}
		} else {
			digests := ps.ensureDigests(slot, rowCount)
			var nb []uint64
			if len(sp.strKeys) > 0 {
				nb = ps.ensureNullBits(slot, rowCount)
			}
			hasNull := sp.fillDigest(digests, nb, rowCount)
			in.Cols[slot] = digests
			if hasNull {
				if len(sp.strKeys) > 0 {
					in.ColNulls[slot] = nb
				} else {
					in.ColNulls[slot] = sp.nulls
				}
			} else {
				in.ColNoNullMask |= uint32(1) << uint(slot)
			}
			digestSemi[nDigestSemi] = i
			nDigestSemi++
		}
		nNative++
	}

	var cands []uint32
	if nNative > 0 {
		cp := getNativeFusedProbeProg(nNative, antiMask)
		if cp == nil {
			return probeFusedGo(dst, specs, rowCount, sc), false
		}
		cands = ps.ensureCandidates(rowCount)
		in.RowCount = rowCount
		in.OutIndices = cands
		var res exprjit.EvalResult
		if err := cp.Eval(in, &res); err != nil {
			return probeFusedGo(dst, specs, rowCount, sc), false
		}
		cands = cands[:res.Count]
	} else {
		cands = ps.ensureCandidates(rowCount)
		for r := range rowCount {
			cands[r] = uint32(r)
		}
	}
	sc.stats.Tested += uint64(rowCount)
	sc.stats.Admitted += uint64(len(cands))
	if nDigestSemi == 0 && nDigestAnti == 0 {
		dst = append(dst, cands...)
		sc.stats.Matched += uint64(len(cands))
		return dst, true
	}
	for _, rowIdx := range cands {
		r := int(rowIdx)
		keep := true
		for j := range nDigestSemi {
			sp := &specs[digestSemi[j]]
			sc.stats.Probed++
			if !sp.matchExact(r) {
				keep = false
				break
			}
		}
		if keep {
			for j := range nDigestAnti {
				sp := &specs[digestAnti[j]]
				sc.stats.Probed++
				if sp.matchExact(r) {
					keep = false
					break
				}
			}
		}
		if keep {
			dst = append(dst, rowIdx)
			sc.stats.Matched++
		}
	}
	return dst, true
}

func probeFusedGo(dst []uint32, specs []joinFusedProbeSpec, rowCount int, sc *joinProbeScratch) []uint32 {
	startLen := len(dst)
	var probed, matched uint64
	for r := range rowCount {
		keep := true
		for i := range specs {
			sp := &specs[i]
			probed++
			hit := sp.matchExact(r)
			if sp.anti {
				if hit {
					keep = false
					break
				}
			} else if !hit {
				keep = false
				break
			}
		}
		if keep {
			dst = append(dst, uint32(r))
			matched++
		}
	}
	sc.stats.Tested += uint64(rowCount)
	sc.stats.Admitted += uint64(len(dst) - startLen)
	sc.stats.Probed += probed
	sc.stats.Matched += matched
	return dst
}

func (b *joinBuild) admitChunk(
	bloomOn bool,
	bloomSkipLeft *int,
	n int,
	sc *joinProbeScratch,
	pr *joinProbe,
) []uint32 {
	if bloomOn && *bloomSkipLeft == 0 {
		admitted := b.bloom.selectAdmitted(sc.hashes[:n], sc.admittedIdx[:n], pr)
		if n >= 64 && len(admitted)*100 > n*joinProbeBloomSkipPct {
			*bloomSkipLeft = joinProbeBloomRecheckEvery - 1
		}
		return admitted
	}
	if *bloomSkipLeft > 0 {
		*bloomSkipLeft--
	}
	for j := range n {
		sc.admittedIdx[j] = uint32(j)
	}
	pr.tested += uint64(n)
	pr.admitted += uint64(n)
	return sc.admittedIdx[:n]
}

func (b *joinBuild) prepareScalarChunk(
	keys []scalar,
	base, chunkLen int,
	sc *joinProbeScratch,
) int {
	nn := 0
	for j := range chunkLen {
		cell := keys[base+j]
		if cell.kind == kindNull {
			continue
		}
		sc.hashes[nn] = b.canonicalHash(cell)
		sc.nonNullIdx[nn] = uint32(j)
		nn++
	}
	return nn
}

// probePairsMorsel evaluates [start, end) of keys for INNER or LEFT join using
// SIMD Bloom pre-filter pushdown and appends deterministic pairs into dst.
func (b *joinBuild) probePairsMorsel(
	dst []joinProbePair,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	return b.probePairsMorselYield(dst, keys, start, end, kind, useBloom, sc, nil)
}

func (b *joinBuild) finishScalarPairsChunk(
	dst []joinProbePair,
	keys []scalar,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	var matched uint64
	if kind == joinProbeInner {
		for _, ai := range admitted {
			probeIdx := uint32(base) + sc.nonNullIdx[ai]
			var found int
			dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
			matched += uint64(found)
		}
		sc.stats.Probed += uint64(len(admitted))
		sc.stats.Matched += matched
		return dst
	}
	cursor := 0
	var probed uint64
	for j := range chunkLen {
		probeIdx := uint32(base + j)
		if cursor < len(admitted) {
			ai := admitted[cursor]
			if sc.nonNullIdx[ai] == uint32(j) {
				cursor++
				var found int
				dst, found = b.appendMatchesPairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
				probed++
				if found > 0 {
					matched += uint64(found)
					continue
				}
			}
		}
		dst = append(dst, makeJoinProbeUnmatched(probeIdx))
	}
	sc.stats.Probed += probed
	sc.stats.Matched += matched
	return dst
}

// probePairsMorselYield is like probePairsMorsel and checks yield at each
// joinProbeChunkSize boundary when yield is non-nil.
func (b *joinBuild) probePairsMorselYield(
	dst []joinProbePair,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
	yield *CooperativeYield,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		if yield != nil {
			yield.Check()
		}
		chunkLen := min(base+joinProbeChunkSize, end) - base
		nn := b.prepareScalarChunk(keys, base, chunkLen, sc)
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, nn, sc, &pr)
		dst = b.finishScalarPairsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

// probeRowsMorsel evaluates [start, end) of keys for SEMI or ANTI join using
// SIMD Bloom pre-filter pushdown and appends deterministic probe indices into dst.
func (b *joinBuild) probeRowsMorsel(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	return b.probeRowsMorselYield(dst, keys, start, end, kind, useBloom, sc, nil)
}

func (b *joinBuild) finishScalarRowsChunk(
	dst []uint32,
	keys []scalar,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []uint32 {
	var matchedCount uint64
	if kind == joinProbeSemi {
		for _, idx := range admitted {
			probeIdx := uint32(base) + sc.nonNullIdx[idx]
			if b.hasHash(keys[probeIdx], sc.hashes[idx]) {
				dst = append(dst, probeIdx)
				matchedCount++
			}
		}
		sc.stats.Probed += uint64(len(admitted))
		sc.stats.Matched += matchedCount
		return dst
	}
	var matched [4]uint64
	for _, idx := range admitted {
		localIdx := sc.nonNullIdx[idx]
		probeIdx := uint32(base) + localIdx
		if b.hasHash(keys[probeIdx], sc.hashes[idx]) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			matchedCount++
		}
	}
	sc.stats.Probed += uint64(len(admitted))
	sc.stats.Matched += matchedCount
	return appendUnmatchedRows(dst, base, chunkLen, &matched)
}

// probeRowsMorselYield is like probeRowsMorsel and checks yield at each
// joinProbeChunkSize boundary when yield is non-nil.
func (b *joinBuild) probeRowsMorselYield(
	dst []uint32,
	keys []scalar,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
	yield *CooperativeYield,
) []uint32 {
	if yield == nil && b.allString && b.sem == semanticDefault && useBloom &&
		len(b.values) >= 64 && exprjit.NativeJITSupported() &&
		(b.nativeSemiReady() || (end-start) >= max(256, len(b.values)*4)) {
		if out, ok := b.probeStringRowsNative(dst, keys, start, end, kind, sc); ok {
			return out
		}
	}
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	for base := start; base < end; base += joinProbeChunkSize {
		if yield != nil {
			yield.Check()
		}
		chunkLen := min(base+joinProbeChunkSize, end) - base
		nn := b.prepareScalarChunk(keys, base, chunkLen, sc)
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, nn, sc, &pr)
		dst = b.finishScalarRowsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func appendUnmatchedRows(dst []uint32, base, chunkLen int, matched *[4]uint64) []uint32 {
	for j := range chunkLen {
		if matched[j>>6]&(uint64(1)<<(j&63)) == 0 {
			dst = append(dst, uint32(base+j))
		}
	}
	return dst
}

// probeInt64PairsMorsel evaluates [start, end) of typed int64 keys for INNER or
// LEFT join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64PairsMorsel(
	dst []joinProbePair,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []joinProbePair {
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, chunkLen, sc, &pr)
		if kind == joinProbeInner && b.allInt64 {
			dst = b.appendAllInt64Matches(dst, keys, base, admitted, sc)
			continue
		}
		dst = b.finishInt64PairsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func (b *joinBuild) finishInt64PairsChunk(
	dst []joinProbePair,
	keys []int64,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	var matched uint64
	if kind == joinProbeInner {
		for _, ai := range admitted {
			probeIdx := uint32(base) + ai
			var found int
			dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[ai])
			matched += uint64(found)
		}
		sc.stats.Probed += uint64(len(admitted))
		sc.stats.Matched += matched
		return dst
	}
	cursor := 0
	var probed uint64
	for j := range chunkLen {
		probeIdx := uint32(base + j)
		if cursor < len(admitted) && admitted[cursor] == uint32(j) {
			cursor++
			var found int
			dst, found = b.appendMatchesInt64PairHash(dst, probeIdx, keys[probeIdx], sc.hashes[j])
			probed++
			if found > 0 {
				matched += uint64(found)
				continue
			}
		}
		dst = append(dst, makeJoinProbeUnmatched(probeIdx))
	}
	sc.stats.Probed += probed
	sc.stats.Matched += matched
	return dst
}

func (b *joinBuild) appendAllInt64Matches(
	dst []joinProbePair,
	keys []int64,
	base int,
	admitted []uint32,
	sc *joinProbeScratch,
) []joinProbePair {
	buckets, entries, mask, packed := b.buckets, b.int64Entries, b.mask, b.packedLocs
	var matched uint64
	if packed {
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			want := keys[probeIdx]
			for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
				ent := entries[i]
				if ent.key == want {
					dst = append(dst, joinProbePair{probeIdx: probeIdx, buildChunk: ent.buildLoc >> 8, buildSlot: uint8(ent.buildLoc)})
					matched++
				}
				i = ent.next
			}
		}
	} else {
		rows := b.rows
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			want := keys[probeIdx]
			for i := buckets[uint32(sc.hashes[localIdx])&mask]; i != joinBuildEmpty; {
				ent := entries[i]
				if ent.key == want {
					dst = append(dst, makeJoinProbePair(probeIdx, rows[i]))
					matched++
				}
				i = ent.next
			}
		}
	}
	sc.stats.Probed += uint64(len(admitted))
	sc.stats.Matched += matched
	return dst
}

func (b *joinBuild) finishInt64RowsChunk(
	dst []uint32,
	keys []int64,
	base, chunkLen int,
	kind joinProbeKind,
	admitted []uint32,
	sc *joinProbeScratch,
) []uint32 {
	var matchedCount uint64
	if kind == joinProbeSemi {
		for _, localIdx := range admitted {
			probeIdx := uint32(base) + localIdx
			if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
				dst = append(dst, probeIdx)
				matchedCount++
			}
		}
		sc.stats.Probed += uint64(len(admitted))
		sc.stats.Matched += matchedCount
		return dst
	}
	var matched [4]uint64
	for _, localIdx := range admitted {
		probeIdx := uint32(base) + localIdx
		if b.hasInt64Hash(keys[probeIdx], sc.hashes[localIdx]) {
			matched[localIdx>>6] |= uint64(1) << (localIdx & 63)
			matchedCount++
		}
	}
	sc.stats.Probed += uint64(len(admitted))
	sc.stats.Matched += matchedCount
	return appendUnmatchedRows(dst, base, chunkLen, &matched)
}

// probeInt64RowsMorsel evaluates [start, end) of typed int64 keys for SEMI or
// ANTI join with zero scalar decoding overhead.
func (b *joinBuild) probeInt64RowsMorsel(
	dst []uint32,
	keys []int64,
	start, end int,
	kind joinProbeKind,
	useBloom bool,
	sc *joinProbeScratch,
) []uint32 {
	if (kind == joinProbeSemi || kind == joinProbeAnti) && b.allInt64 && b.sem == semanticDefault && useBloom &&
		len(b.int64Keys) >= 64 && exprjit.NativeJITSupported() &&
		(b.nativeSemiReady() || (end-start) >= max(256, len(b.int64Keys)*4)) {
		if out, ok := b.probeInt64RowsNative(dst, keys, nil, start, end, kind, sc); ok {
			return out
		}
	}
	bloomOn := useBloom && b.bloom.active()
	bloomSkipLeft := 0
	var pr joinProbe
	seed := b.seed
	for base := start; base < end; base += joinProbeChunkSize {
		hi := min(base+joinProbeChunkSize, end)
		chunkLen := hi - base
		hashInt64Chunk(seed, keys[base:hi], sc.hashes[:chunkLen])
		admitted := b.admitChunk(bloomOn, &bloomSkipLeft, chunkLen, sc, &pr)
		dst = b.finishInt64RowsChunk(dst, keys, base, chunkLen, kind, admitted, sc)
	}
	sc.stats.Tested += pr.tested
	sc.stats.Admitted += pr.admitted
	return dst
}

func hashInt64Chunk(seed maphash.Seed, keys []int64, hashes []uint64) {
	for i, k := range keys {
		hashes[i] = hashExactJoinInt64(seed, k)
	}
}

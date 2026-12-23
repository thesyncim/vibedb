package query

import "bytes"

// DictCodeMap holds an immutable dictionary code-remapping table from probe
// dictionary codes to build dictionary codes.
//
// Invariants:
//   - ProbeToBuild has length equal to probe.DictLen(). Each entry is either a
//     valid build code in [0, build.DictLen()) or CDEDictNoMatch.
//   - ProbeMatched is a dense bitset (1 bit per probe code) mirroring
//     ProbeToBuild[c] != CDEDictNoMatch for fast L1-resident semi-/anti-joins.
//   - BuildDictLen and ProbeDictLen record the validated dictionary sizes at
//     build time; callers fail closed if paired columns disagree.
//
// Thread-safety: DictCodeMap is read-only after BuildDictCodeMap returns and
// safe for concurrent reads by multiple goroutines.
type DictCodeMap struct {
	BuildDictLen int
	ProbeDictLen int
	ProbeToBuild []uint32
	ProbeMatched []uint64
}

// CodeDomainJoinScratch holds reusable, pointer-free working buffers for
// zero-allocation code-domain joins and fused GROUP BY aggregations.
//
// Thread-safety: CodeDomainJoinScratch is NOT safe for concurrent use. Each
// goroutine or morsel worker should own its own instance.
type CodeDomainJoinScratch struct {
	slots       []uint32
	buildCounts []uint32
	buildOff    []uint32
	buildCursor []uint32
	buildRows   []uint32

	// Fused GROUP BY output buffers indexed by build dictionary code.
	GroupCounts    []uint64
	GroupValCounts []uint64
	GroupSums      []CDEInt128
	ActiveCodes    []uint32
}

func validateDictMeta(d *CDEDictColumn) error {
	if d == nil {
		return ErrCDEInvalidInput
	}
	if len(d.DictOffsets) == 0 {
		if len(d.DictData) != 0 {
			return ErrCDEInvalidInput
		}
		return nil
	}
	if d.DictOffsets[0] != 0 || int(d.DictOffsets[len(d.DictOffsets)-1]) != len(d.DictData) {
		return ErrCDEInvalidInput
	}
	for i := 1; i < len(d.DictOffsets); i++ {
		if d.DictOffsets[i] < d.DictOffsets[i-1] || uint64(d.DictOffsets[i]) > uint64(len(d.DictData)) {
			return ErrCDEInvalidInput
		}
	}
	return nil
}

// BuildDictCodeMap constructs an O(|D_build| + |D_probe|) dictionary code
// remapping table from probe codes to build codes, reusing dst's backing
// slices when non-nil for 0 B/op, 0 allocs/op warm builds.
//
// Duplicate dictionary byte entries in build map deterministically to the
// first matching build code. SQL NULL rows (CDEDictNullCode) are never stored
// in dictionaries and never match during join execution.
func BuildDictCodeMap(dst *DictCodeMap, build, probe *CDEDictColumn, sc *CodeDomainJoinScratch) (*DictCodeMap, error) {
	if err := validateDictMeta(build); err != nil {
		return nil, err
	}
	if err := validateDictMeta(probe); err != nil {
		return nil, err
	}
	if dst == nil {
		dst = &DictCodeMap{}
	}
	bLen, pLen := build.DictLen(), probe.DictLen()
	dst.BuildDictLen = bLen
	dst.ProbeDictLen = pLen
	if cap(dst.ProbeToBuild) < pLen {
		dst.ProbeToBuild = make([]uint32, pLen)
	} else {
		dst.ProbeToBuild = dst.ProbeToBuild[:pLen]
	}
	words := (pLen + 63) / 64
	if cap(dst.ProbeMatched) < words {
		dst.ProbeMatched = make([]uint64, words)
	} else {
		dst.ProbeMatched = dst.ProbeMatched[:words]
		clear(dst.ProbeMatched)
	}
	if bLen == 0 || pLen == 0 {
		for i := range pLen {
			dst.ProbeToBuild[i] = CDEDictNoMatch
		}
		return dst, nil
	}
	// Fast identity path when both columns reference the exact same dictionary.
	if build == probe {
		for i := range pLen {
			dst.ProbeToBuild[i] = uint32(i)
			dst.ProbeMatched[i>>6] |= uint64(1) << (uint(i) & 63)
		}
		return dst, nil
	}
	if sc == nil {
		sc = &CodeDomainJoinScratch{}
	}
	need := 16
	for need*3 < (bLen+1)*4 {
		need <<= 1
	}
	if cap(sc.slots) < need {
		sc.slots = make([]uint32, need)
	} else {
		sc.slots = sc.slots[:need]
		clear(sc.slots)
	}
	mask := uint32(need - 1)
	for bc := range bLen {
		lo, hi := build.DictOffsets[bc], build.DictOffsets[bc+1]
		key := build.DictData[lo:hi]
		idx := cdeHashBytes(key) & mask
		dup := false
		for sc.slots[idx] != 0 {
			existing := sc.slots[idx] - 1
			elo, ehi := build.DictOffsets[existing], build.DictOffsets[existing+1]
			if bytes.Equal(build.DictData[elo:ehi], key) {
				dup = true
				break
			}
			idx = (idx + 1) & mask
		}
		if !dup {
			sc.slots[idx] = uint32(bc + 1)
		}
	}
	for pc := range pLen {
		lo, hi := probe.DictOffsets[pc], probe.DictOffsets[pc+1]
		key := probe.DictData[lo:hi]
		idx := cdeHashBytes(key) & mask
		mapped := CDEDictNoMatch
		for {
			sl := sc.slots[idx]
			if sl == 0 {
				break
			}
			bc := sl - 1
			blo, bhi := build.DictOffsets[bc], build.DictOffsets[bc+1]
			if bytes.Equal(build.DictData[blo:bhi], key) {
				mapped = bc
				break
			}
			idx = (idx + 1) & mask
		}
		dst.ProbeToBuild[pc] = mapped
		if mapped != CDEDictNoMatch {
			dst.ProbeMatched[pc>>6] |= uint64(1) << (uint(pc) & 63)
		}
	}
	return dst, nil
}

func validateCodeMapProbe(probe *CDEDictColumn, m *DictCodeMap) error {
	if probe == nil || m == nil || probe.DictLen() != m.ProbeDictLen || len(m.ProbeToBuild) != m.ProbeDictLen {
		return ErrCDEInvalidInput
	}
	if len(m.ProbeMatched) < (m.ProbeDictLen+63)/64 {
		return ErrCDEInvalidInput
	}
	return nil
}

// DictSemiJoinCount returns the exact count of probe rows whose dictionary
// key exists in build, using only a single bit test per row (zero string work).
func DictSemiJoinCount(probe *CDEDictColumn, m *DictCodeMap) (uint64, error) {
	if err := validateCodeMapProbe(probe, m); err != nil {
		return 0, err
	}
	if m.BuildDictLen == 0 || m.ProbeDictLen == 0 {
		return 0, nil
	}
	pDict := uint32(m.ProbeDictLen)
	pm := m.ProbeMatched
	var count uint64
	for _, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			continue
		}
		if pc >= pDict {
			return 0, ErrCDEInvalidInput
		}
		if (pm[pc>>6] & (uint64(1) << (uint(pc) & 63))) != 0 {
			count++
		}
	}
	return count, nil
}

// DictSemiJoinIndicesInto appends probe row indices matching any key in build
// into dst (resetting length to 0 first). Achieves 0 B/op, 0 allocs/op warm.
func DictSemiJoinIndicesInto(dst []uint32, probe *CDEDictColumn, m *DictCodeMap) ([]uint32, error) {
	out := dst[:0]
	if err := validateCodeMapProbe(probe, m); err != nil {
		return out, err
	}
	if m.BuildDictLen == 0 || m.ProbeDictLen == 0 {
		return out, nil
	}
	pDict := uint32(m.ProbeDictLen)
	pm := m.ProbeMatched
	for i, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			continue
		}
		if pc >= pDict {
			return out[:0], ErrCDEInvalidInput
		}
		if (pm[pc>>6] & (uint64(1) << (uint(pc) & 63))) != 0 {
			out = append(out, uint32(i))
		}
	}
	return out, nil
}

// DictAntiJoinIndicesInto appends probe row indices with NO matching key in
// build into dst (SQL NOT EXISTS semantics: NULL probe rows do not match any
// build key and are therefore emitted). Achieves 0 B/op, 0 allocs/op warm.
func DictAntiJoinIndicesInto(dst []uint32, probe *CDEDictColumn, m *DictCodeMap) ([]uint32, error) {
	out := dst[:0]
	if err := validateCodeMapProbe(probe, m); err != nil {
		return out, err
	}
	pDict := uint32(m.ProbeDictLen)
	pm := m.ProbeMatched
	for i, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			out = append(out, uint32(i))
			continue
		}
		if pc >= pDict {
			return out[:0], ErrCDEInvalidInput
		}
		if (pm[pc>>6] & (uint64(1) << (uint(pc) & 63))) == 0 {
			out = append(out, uint32(i))
		}
	}
	return out, nil
}

func (s *CodeDomainJoinScratch) countBuildCodes(build *CDEDictColumn, bLen int) error {
	if cap(s.buildCounts) < bLen {
		s.buildCounts = make([]uint32, bLen)
	} else {
		s.buildCounts = s.buildCounts[:bLen]
		clear(s.buildCounts)
	}
	ubLen := uint32(bLen)
	for _, bc := range build.Codes {
		if bc == CDEDictNullCode {
			continue
		}
		if bc >= ubLen {
			return ErrCDEInvalidInput
		}
		s.buildCounts[bc]++
	}
	return nil
}

// DictInnerJoinCount returns the exact inner-equijoin row count using direct
// code-indexed frequencies (zero string hashing, comparisons, or copies).
func DictInnerJoinCount(build, probe *CDEDictColumn, m *DictCodeMap, sc *CodeDomainJoinScratch) (uint64, error) {
	if build == nil || sc == nil || m == nil || build.DictLen() != m.BuildDictLen {
		return 0, ErrCDEInvalidInput
	}
	if err := validateCodeMapProbe(probe, m); err != nil {
		return 0, err
	}
	if m.BuildDictLen == 0 || m.ProbeDictLen == 0 {
		return 0, nil
	}
	if err := sc.countBuildCodes(build, m.BuildDictLen); err != nil {
		return 0, err
	}
	pDict := uint32(m.ProbeDictLen)
	ptb := m.ProbeToBuild
	counts := sc.buildCounts
	var total uint64
	for _, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			continue
		}
		if pc >= pDict {
			return 0, ErrCDEInvalidInput
		}
		if bc := ptb[pc]; bc != CDEDictNoMatch {
			total += uint64(counts[bc])
		}
	}
	return total, nil
}

// DictInnerJoinPairsInto emits all matching (buildRow, probeRow) pairs using a
// direct code-indexed CSR over build rows (zero per-row string work).
func DictInnerJoinPairsInto(dst []CDEJoinPair, build, probe *CDEDictColumn, m *DictCodeMap, sc *CodeDomainJoinScratch) ([]CDEJoinPair, error) {
	out := dst[:0]
	if build == nil || sc == nil || m == nil || build.DictLen() != m.BuildDictLen {
		return out, ErrCDEInvalidInput
	}
	if err := validateCodeMapProbe(probe, m); err != nil {
		return out, err
	}
	bLen := m.BuildDictLen
	if bLen == 0 || m.ProbeDictLen == 0 {
		return out, nil
	}
	if err := sc.countBuildCodes(build, bLen); err != nil {
		return out, err
	}
	if cap(sc.buildOff) < bLen+1 {
		sc.buildOff = make([]uint32, bLen+1)
	} else {
		sc.buildOff = sc.buildOff[:bLen+1]
	}
	if cap(sc.buildCursor) < bLen {
		sc.buildCursor = make([]uint32, bLen)
	} else {
		sc.buildCursor = sc.buildCursor[:bLen]
	}
	var off uint32
	for c := range bLen {
		sc.buildOff[c] = off
		sc.buildCursor[c] = off
		off += sc.buildCounts[c]
	}
	sc.buildOff[bLen] = off
	if cap(sc.buildRows) < int(off) {
		sc.buildRows = make([]uint32, off)
	} else {
		sc.buildRows = sc.buildRows[:off]
	}
	for i, bc := range build.Codes {
		if bc == CDEDictNullCode {
			continue
		}
		pos := sc.buildCursor[bc]
		sc.buildRows[pos] = uint32(i)
		sc.buildCursor[bc] = pos + 1
	}
	pDict := uint32(m.ProbeDictLen)
	ptb := m.ProbeToBuild
	for pr, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			continue
		}
		if pc >= pDict {
			return out[:0], ErrCDEInvalidInput
		}
		bc := ptb[pc]
		if bc == CDEDictNoMatch {
			continue
		}
		lo, hi := sc.buildOff[bc], sc.buildOff[bc+1]
		for j := lo; j < hi; j++ {
			out = append(out, CDEJoinPair{LeftRow: sc.buildRows[j], RightRow: uint32(pr)})
		}
	}
	return out, nil
}

// DictJoinGroupBySumCount fuses an inner equijoin (build.key = probe.key) with
// GROUP BY build.key, COUNT(*), COUNT(probeMeasure), and overflow-free 128-bit
// SUM(probeMeasure) entirely in the uint32 code domain without materializing
// join pairs or touching string data.
//
// Results are written to sc.GroupCounts, sc.GroupValCounts, sc.GroupSums
// (indexed by build dictionary code), and sc.ActiveCodes lists every build code
// with at least one matching pair. Achieves 0 B/op, 0 allocs/op warm.
func DictJoinGroupBySumCount(
	build, probe *CDEDictColumn,
	probeMeasure []int64,
	probeMeasureNulls []uint8,
	m *DictCodeMap,
	sc *CodeDomainJoinScratch,
) error {
	if build == nil || sc == nil || m == nil || build.DictLen() != m.BuildDictLen {
		return ErrCDEInvalidInput
	}
	if err := validateCodeMapProbe(probe, m); err != nil {
		return err
	}
	if len(probeMeasure) != len(probe.Codes) {
		return ErrCDEInvalidInput
	}
	if len(probeMeasureNulls) != 0 && len(probeMeasureNulls) != len(probe.Codes) {
		return ErrCDEInvalidInput
	}
	bLen := m.BuildDictLen
	if cap(sc.GroupCounts) < bLen {
		sc.GroupCounts = make([]uint64, bLen)
		sc.GroupValCounts = make([]uint64, bLen)
		sc.GroupSums = make([]CDEInt128, bLen)
	} else {
		sc.GroupCounts = sc.GroupCounts[:bLen]
		sc.GroupValCounts = sc.GroupValCounts[:bLen]
		sc.GroupSums = sc.GroupSums[:bLen]
		clear(sc.GroupCounts)
		clear(sc.GroupValCounts)
		clear(sc.GroupSums)
	}
	sc.ActiveCodes = sc.ActiveCodes[:0]
	if bLen == 0 || m.ProbeDictLen == 0 {
		return nil
	}
	if err := sc.countBuildCodes(build, bLen); err != nil {
		return err
	}
	pDict := uint32(m.ProbeDictLen)
	ptb := m.ProbeToBuild
	bCounts := sc.buildCounts
	gCounts := sc.GroupCounts
	gValCounts := sc.GroupValCounts
	gSums := sc.GroupSums
	if len(probeMeasureNulls) == 0 {
		for r, pc := range probe.Codes {
			if pc == CDEDictNullCode {
				continue
			}
			if pc >= pDict {
				return ErrCDEInvalidInput
			}
			bc := ptb[pc]
			if bc == CDEDictNoMatch {
				continue
			}
			mult := uint64(bCounts[bc])
			if mult == 0 {
				continue
			}
			prev := gCounts[bc]
			if prev == 0 {
				sc.ActiveCodes = append(sc.ActiveCodes, bc)
			}
			gCounts[bc] = prev + mult
			gValCounts[bc] += mult
			v := probeMeasure[r]
			if mult == 1 {
				gSums[bc] = gSums[bc].AddInt64(v)
			} else {
				gSums[bc] = gSums[bc].AddMulI64U64(v, mult)
			}
		}
		return nil
	}
	for r, pc := range probe.Codes {
		if pc == CDEDictNullCode {
			continue
		}
		if pc >= pDict {
			return ErrCDEInvalidInput
		}
		bc := ptb[pc]
		if bc == CDEDictNoMatch {
			continue
		}
		mult := uint64(bCounts[bc])
		if mult == 0 {
			continue
		}
		prev := gCounts[bc]
		if prev == 0 {
			sc.ActiveCodes = append(sc.ActiveCodes, bc)
		}
		gCounts[bc] = prev + mult
		if probeMeasureNulls[r] != 0 {
			continue
		}
		gValCounts[bc] += mult
		v := probeMeasure[r]
		if mult == 1 {
			gSums[bc] = gSums[bc].AddInt64(v)
		} else {
			gSums[bc] = gSums[bc].AddMulI64U64(v, mult)
		}
	}
	return nil
}

package durable

import (
	"bytes"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibejson"
)

// LeafZoneIndex is an immutable, snapshot-bound multi-column VZM1 extent
// zonemap directory over a durable .vjc table's compact primary leaves.
// Concurrent readers may share a LeafZoneIndex when each supplies its own
// storeio.LeafZonePruner, candidate slice, and ColumnBlockScratch.
type LeafZoneIndex struct {
	storeID        [16]byte
	rootGeneration uint64
	primaryRoot    storeio.PageRef
	fileEnd        uint64

	paths []string
	kinds []storeio.LeafZoneKind
	table *storeio.LeafZoneTable

	// Pointer-free per-leaf navigation metadata indexed by VZM1 leaf ID.
	// fenceData holds concatenated lower-bound primary keys (leaf 0 is empty).
	fenceData []byte
	fenceOff  []uint32
	fenceLen  []uint32
	rowCounts []uint32
}

// PrunedScanResult reports row and leaf-pruning counts for VisitPrunedColumnBlocks.
type PrunedScanResult struct {
	ColumnBlockResult
	LeavesTotal   int
	LeavesVisited int
	LeavesSkipped int
	UsedZoneMap   bool
}

// Table returns the underlying column-major VZM1 LeafZoneTable.
func (idx *LeafZoneIndex) Table() *storeio.LeafZoneTable {
	if idx == nil {
		return nil
	}
	return idx.table
}

// NumLeaves returns the number of non-empty leaves indexed by idx.
func (idx *LeafZoneIndex) NumLeaves() int {
	if idx == nil || idx.table == nil {
		return 0
	}
	return idx.table.NumLeaves()
}

// VZM1Bytes returns the exact encoded byte size of idx's VZM1 zone table.
func (idx *LeafZoneIndex) VZM1Bytes() int {
	if idx == nil || idx.table == nil {
		return 0
	}
	return idx.table.VZM1EncodedSize()
}

// AppendVZM1Into encodes idx's CRC32C-protected VZM1 zone table into dst.
// Zero allocations when dst has sufficient capacity.
func (idx *LeafZoneIndex) AppendVZM1Into(dst []byte) ([]byte, error) {
	if idx == nil || idx.table == nil {
		return dst, storeio.ErrLeafZoneCorrupt
	}
	return idx.table.AppendVZM1Into(dst)
}

// DecodeVZM1Into strictly validates and decodes a CRC32C-protected VZM1 table
// into dst. Fails closed and resets dst on any error.
func DecodeVZM1Into(src []byte, dst *storeio.LeafZoneTable) error {
	return storeio.DecodeVZM1Into(src, dst)
}

// MatchesSnapshot reports whether idx was built from the exact immutable
// primary root and file state pinned by s.
func (idx *LeafZoneIndex) MatchesSnapshot(s *Snapshot) bool {
	if idx == nil || idx.table == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	if s.collection.isColumnar() {
		return false
	}
	root := &s.state.root
	return idx.storeID == root.StoreID &&
		idx.rootGeneration == root.Generation &&
		idx.primaryRoot == root.PrimaryRoot &&
		idx.fileEnd == s.state.fileEnd
}

// PruneTableLeavesInto evaluates expr against idx for snapshot s and appends
// surviving leaf IDs (sorted ascending, deduplicated) into dst[:0].
// Returns (nil, false) when idx does not match s so callers fail closed.
// Zero allocations warm when dst and pruner are reused.
func (idx *LeafZoneIndex) PruneTableLeavesInto(
	s *Snapshot,
	dst []uint32,
	pruner *storeio.LeafZonePruner,
	expr storeio.LeafZoneExpr,
) ([]uint32, bool) {
	if !idx.MatchesSnapshot(s) {
		return nil, false
	}
	return pruner.PruneLeavesInto(idx.table, dst[:0], expr), true
}

func (idx *LeafZoneIndex) fence(leaf int) []byte {
	if leaf <= 0 || leaf >= len(idx.fenceLen) {
		return nil
	}
	l := idx.fenceLen[leaf]
	if l == 0 {
		return nil
	}
	off := idx.fenceOff[leaf]
	return idx.fenceData[off : off+l : off+l]
}

// VisitPrunedColumnBlocks reads only the leaves of s that survive expr under
// idx's VZM1 zone table, coalescing adjacent surviving leaves into single
// bounded scans so pruned leaf pages are never acquired, read, or decompressed.
// If idx is nil or stale for s, it fails closed to a full s.VisitColumnBlocks scan.
func (idx *LeafZoneIndex) VisitPrunedColumnBlocks(
	s *Snapshot,
	f *ProjectionFilter,
	expr storeio.LeafZoneExpr,
	chunk int,
	pruner *storeio.LeafZonePruner,
	candScratch *[]uint32,
	scratch *ColumnBlockScratch,
	visit func(rows int, columns []storeio.ColumnBlock) error,
	row func(raw []byte) error,
) (PrunedScanResult, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return PrunedScanResult{}, ErrClosed
	}
	if !idx.MatchesSnapshot(s) {
		res, err := s.VisitColumnBlocks(f, nil, nil, false, -1, chunk, nil, scratch, visit, row)
		return PrunedScanResult{ColumnBlockResult: res, UsedZoneMap: false}, err
	}
	totalLeaves := idx.NumLeaves()
	if totalLeaves == 0 {
		return PrunedScanResult{UsedZoneMap: true}, nil
	}
	var localCands []uint32
	if candScratch == nil {
		candScratch = &localCands
	}
	var localPruner storeio.LeafZonePruner
	if pruner == nil {
		pruner = &localPruner
	}
	cands := pruner.PruneLeavesInto(idx.table, (*candScratch)[:0], expr)
	*candScratch = cands

	if len(cands) == 0 {
		return PrunedScanResult{
			LeavesTotal:   totalLeaves,
			LeavesVisited: 0,
			LeavesSkipped: totalLeaves,
			UsedZoneMap:   true,
		}, nil
	}
	if len(cands) == totalLeaves {
		res, err := s.VisitColumnBlocks(f, nil, nil, false, -1, chunk, nil, scratch, visit, row)
		return PrunedScanResult{
			ColumnBlockResult: res,
			LeavesTotal:       totalLeaves,
			LeavesVisited:     totalLeaves,
			LeavesSkipped:     0,
			UsedZoneMap:       true,
		}, err
	}

	var agg ColumnBlockResult
	visited := 0
	for i := 0; i < len(cands); {
		start := int(cands[i])
		end := start
		runRows := int(idx.rowCounts[start])
		j := i + 1
		for j < len(cands) && int(cands[j]) == end+1 {
			end = int(cands[j])
			runRows += int(idx.rowCounts[end])
			j++
		}
		var lower, upper []byte
		if start > 0 {
			lower = idx.fence(start)
		}
		if end+1 < totalLeaves {
			upper = idx.fence(end + 1)
		}
		res, err := s.VisitColumnBlocks(f, lower, upper, false, runRows, chunk, nil, scratch, visit, row)
		agg.Rows += res.Rows
		agg.Native += res.Native
		if err != nil {
			return PrunedScanResult{
				ColumnBlockResult: agg,
				LeavesTotal:       totalLeaves,
				LeavesVisited:     visited,
				LeavesSkipped:     totalLeaves - visited,
				UsedZoneMap:       true,
			}, err
		}
		visited += end - start + 1
		i = j
	}
	return PrunedScanResult{
		ColumnBlockResult: agg,
		LeavesTotal:       totalLeaves,
		LeavesVisited:     visited,
		LeavesSkipped:     totalLeaves - visited,
		UsedZoneMap:       true,
	}, nil
}

type zoneColState struct {
	kind         storeio.LeafZoneKind
	builder      storeio.LeafZoneBuilder
	conservative bool
	hasNull      bool
}

func (c *zoneColState) reset(k storeio.LeafZoneKind) {
	c.kind = k
	c.builder.Reset(k)
	c.conservative = false
	c.hasNull = false
}

func (c *zoneColState) markConservative() {
	c.conservative = true
	c.hasNull = true
}

func (c *zoneColState) commit(table *storeio.LeafZoneTable, col, leaf int) {
	if c.conservative {
		if c.kind == storeio.LeafZoneInt {
			table.SetLeafIntRaw(col, leaf, math.MinInt64, math.MaxInt64, ^uint64(0), true, false)
		} else {
			table.SetLeafBytesRaw(col, leaf, 0, math.MaxUint64, ^uint64(0), true, false)
		}
		return
	}
	var buf [storeio.LeafZoneSize]byte
	encoded, flags := c.builder.EncodeInto(buf[:0])
	z, ok := storeio.DecodeLeafZone(encoded, c.kind, flags)
	if !ok {
		if c.kind == storeio.LeafZoneInt {
			table.SetLeafIntRaw(col, leaf, math.MinInt64, math.MaxInt64, ^uint64(0), true, false)
		} else {
			table.SetLeafBytesRaw(col, leaf, 0, math.MaxUint64, ^uint64(0), true, false)
		}
		return
	}
	if c.kind == storeio.LeafZoneInt {
		table.SetLeafInt(col, leaf, z)
	} else {
		table.SetLeafBytes(col, leaf, z)
	}
}

type leafZoneIndexBuilder struct {
	idx         *LeafZoneIndex
	table       *storeio.LeafZoneTable
	kinds       []storeio.LeafZoneKind
	ptrs        []vibejson.CompiledPointer
	scratch     *ColumnBlockScratch
	states      []zoneColState
	hasOpenLeaf bool
	lastBucket  storeio.BucketID
	curLeaf     int
	curRows     uint32
	keyBuf      []byte
	digitBuf    [128]byte
	seenDict    [8]uint64
	seenDictBig []uint64
}

func validateLeafZoneSpecs(
	cols []storeio.LeafZoneColSpec,
) ([]string, []storeio.LeafZoneKind, []vibejson.CompiledPointer, error) {
	paths := make([]string, len(cols))
	kinds := make([]storeio.LeafZoneKind, len(cols))
	ptrs := make([]vibejson.CompiledPointer, len(cols))
	for i, c := range cols {
		if c.Kind != storeio.LeafZoneInt && c.Kind != storeio.LeafZoneBytes {
			return nil, nil, nil, storeio.ErrLeafZoneCorrupt
		}
		paths[i] = c.Name
		kinds[i] = c.Kind
		p, err := vibejson.CompilePointer(c.Name)
		if err != nil {
			return nil, nil, nil, err
		}
		ptrs[i] = p
	}
	return paths, kinds, ptrs, nil
}

func (b *leafZoneIndexBuilder) flushLeaf() {
	if !b.hasOpenLeaf {
		return
	}
	for c := range b.states {
		b.states[c].commit(b.table, c, b.curLeaf)
	}
	b.idx.rowCounts = append(b.idx.rowCounts, b.curRows)
	b.hasOpenLeaf = false
	b.curRows = 0
}

func (b *leafZoneIndexBuilder) beginOrContinue(rows int) {
	bucket, _, ok := b.scratch.cursor.CurrentUnifiedLeaf()
	if !ok {
		return
	}
	if !b.hasOpenLeaf || bucket != b.lastBucket {
		b.flushLeaf()
		b.lastBucket = bucket
		b.curLeaf = b.table.AppendLeaf()
		b.hasOpenLeaf = true
		for c := range b.states {
			b.states[c].reset(b.kinds[c])
		}
		if b.curLeaf == 0 {
			b.idx.fenceOff = append(b.idx.fenceOff, 0)
			b.idx.fenceLen = append(b.idx.fenceLen, 0)
		} else {
			var appended bool
			b.keyBuf, appended = b.scratch.AppendKey(b.keyBuf[:0], 0)
			if !appended {
				for c := range b.states {
					b.states[c].markConservative()
				}
				b.idx.fenceOff = append(b.idx.fenceOff, uint32(len(b.idx.fenceData)))
				b.idx.fenceLen = append(b.idx.fenceLen, 0)
			} else {
				off := uint32(len(b.idx.fenceData))
				b.idx.fenceData = append(b.idx.fenceData, b.keyBuf...)
				b.idx.fenceOff = append(b.idx.fenceOff, off)
				b.idx.fenceLen = append(b.idx.fenceLen, uint32(len(b.keyBuf)))
			}
		}
	}
	b.curRows += uint32(rows)
}

func (b *leafZoneIndexBuilder) addDictBlock(st *zoneColState, block *storeio.ColumnBlock) {
	nEntries := len(block.Entries)
	words := (nEntries + 63) >> 6
	var seen []uint64
	if nEntries <= 512 {
		seen = b.seenDict[:words]
	} else {
		if cap(b.seenDictBig) < words {
			b.seenDictBig = make([]uint64, words)
		}
		seen = b.seenDictBig[:words]
		b.seenDictBig = seen
	}
	clear(seen)
	for _, code := range block.Codes[:block.Count] {
		if code < 0 || int(code) >= nEntries {
			st.markConservative()
			break
		}
		w, bit := uint(code)>>6, uint64(1)<<(uint(code)&63)
		if seen[w]&bit != 0 {
			continue
		}
		seen[w] |= bit
		st.addJSONScalar(block.Entries[code])
		if st.conservative {
			break
		}
	}
}

func (b *leafZoneIndexBuilder) addDigitsBlock(st *zoneColState, block *storeio.ColumnBlock) {
	if st.kind != storeio.LeafZoneBytes || len(block.Prefix) < 1 || len(block.Suffix) < 1 ||
		block.Prefix[0] != '"' || block.Suffix[len(block.Suffix)-1] != '"' {
		st.markConservative()
		return
	}
	pfx := block.Prefix[1:]
	sfx := block.Suffix[:len(block.Suffix)-1]
	if bytes.IndexByte(pfx, '\\') >= 0 || bytes.IndexByte(sfx, '\\') >= 0 ||
		len(pfx)+max(block.Width, 20)+len(sfx) > len(b.digitBuf) {
		st.markConservative()
		return
	}
	for _, v := range block.Ints[:block.Count] {
		if v < 0 {
			st.markConservative()
			break
		}
		out := append(b.digitBuf[:0], pfx...)
		var numTmp [20]byte
		digits := strconv.AppendInt(numTmp[:0], v, 10)
		for pad := block.Width - len(digits); pad > 0; pad-- {
			out = append(out, '0')
		}
		out = append(out, digits...)
		out = append(out, sfx...)
		st.builder.AddBytes(out)
	}
}

func (b *leafZoneIndexBuilder) visitBlocks(rows int, blocks []storeio.ColumnBlock) error {
	b.beginOrContinue(rows)
	for ci := range blocks {
		st := &b.states[ci]
		if st.conservative {
			continue
		}
		blk := &blocks[ci]
		if blk.Nulls != nil && hasAnyBitSet(blk.Nulls, rows) {
			st.builder.AddNull()
			st.hasNull = true
		}
		switch blk.Kind {
		case storeio.ColumnBlockMissing:
			st.builder.AddNull()
			st.hasNull = true
		case storeio.ColumnBlockInts:
			if st.kind != storeio.LeafZoneInt {
				st.markConservative()
				continue
			}
			for _, v := range blk.Ints[:blk.Count] {
				st.builder.AddInt(v)
			}
		case storeio.ColumnBlockDict:
			b.addDictBlock(st, blk)
		case storeio.ColumnBlockDigits:
			b.addDigitsBlock(st, blk)
		case storeio.ColumnBlockJSON:
			for _, sp := range blk.Spans[:blk.Count] {
				st.addJSONScalar(blk.Data[sp.Start:sp.End])
				if st.conservative {
					break
				}
			}
		default:
			st.markConservative()
		}
	}
	return nil
}

func (b *leafZoneIndexBuilder) visitRow(raw []byte) error {
	b.beginOrContinue(1)
	for ci := range b.ptrs {
		st := &b.states[ci]
		if st.conservative {
			continue
		}
		val, found, err := b.ptrs[ci].GetRaw(raw)
		if err != nil {
			st.markConservative()
			continue
		}
		if !found {
			st.builder.AddNull()
			st.hasNull = true
			continue
		}
		st.addJSONScalar(val.Bytes())
	}
	return nil
}

// BuildLeafZoneIndex scans snapshot s once using compact column blocks where
// available and populates a CRC32C-serializable VZM1 LeafZoneTable plus leaf
// navigation fences and row counts. Any unparseable, escaped, mismatched, or
// container value marks that column unprunable for that leaf so queries never
// suffer false negatives.
func (s *Snapshot) BuildLeafZoneIndex(
	cols []storeio.LeafZoneColSpec,
	scratch *ColumnBlockScratch,
) (*LeafZoneIndex, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if s.collection.isColumnar() {
		return nil, fmt.Errorf("vibedb: a columnar table has no document leaves to zone-index")
	}
	paths, kinds, ptrs, err := validateLeafZoneSpecs(cols)
	if err != nil {
		return nil, err
	}
	filter, err := NewProjectionFilter(paths)
	if err != nil {
		return nil, err
	}
	table, err := storeio.NewLeafZoneTable(cols, 16)
	if err != nil {
		return nil, err
	}
	var localScratch ColumnBlockScratch
	if scratch == nil {
		scratch = &localScratch
	}
	root := &s.state.root
	idx := &LeafZoneIndex{
		storeID:        root.StoreID,
		rootGeneration: root.Generation,
		primaryRoot:    root.PrimaryRoot,
		fileEnd:        s.state.fileEnd,
		paths:          paths,
		kinds:          kinds,
		table:          table,
	}
	if len(cols) == 0 {
		return idx, nil
	}

	var statesBuf [8]zoneColState
	var states []zoneColState
	if len(cols) <= len(statesBuf) {
		states = statesBuf[:len(cols)]
	} else {
		states = make([]zoneColState, len(cols))
	}
	b := leafZoneIndexBuilder{
		idx:     idx,
		table:   table,
		kinds:   kinds,
		ptrs:    ptrs,
		scratch: scratch,
		states:  states,
		curLeaf: -1,
	}
	if _, err := s.VisitColumnBlocks(filter, nil, nil, false, -1, 0, nil, scratch, b.visitBlocks, b.visitRow); err != nil {
		return nil, err
	}
	b.flushLeaf()
	return idx, nil
}

func hasAnyBitSet(bits []uint64, nRows int) bool {
	if nRows <= 0 {
		return false
	}
	full := nRows >> 6
	for i := 0; i < full && i < len(bits); i++ {
		if bits[i] != 0 {
			return true
		}
	}
	if rem := nRows & 63; rem != 0 && full < len(bits) {
		mask := (uint64(1) << uint(rem)) - 1
		if bits[full]&mask != 0 {
			return true
		}
	}
	return false
}

func (c *zoneColState) addJSONScalar(raw []byte) {
	if len(raw) == 0 {
		c.markConservative()
		return
	}
	if len(raw) == 4 && string(raw) == "null" {
		c.builder.AddNull()
		c.hasNull = true
		return
	}
	switch c.kind {
	case storeio.LeafZoneInt:
		v, ok := parseZoneInt64(raw)
		if !ok {
			c.markConservative()
			return
		}
		c.builder.AddInt(v)
	case storeio.LeafZoneBytes:
		if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
			c.markConservative()
			return
		}
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') >= 0 {
			c.markConservative()
			return
		}
		c.builder.AddBytes(inner)
	default:
		c.markConservative()
	}
}

func parseZoneInt64(raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	neg := raw[0] == '-'
	i := 0
	if neg {
		if len(raw) == 1 {
			return 0, false
		}
		i = 1
	}
	// Reject leading zeros (except "0") and non-integer spellings.
	if raw[i] == '0' && i+1 < len(raw) {
		return 0, false
	}
	var u uint64
	const maxPos = uint64(math.MaxInt64)
	const maxNeg = uint64(math.MaxInt64) + 1
	limit := maxPos
	if neg {
		limit = maxNeg
	}
	for ; i < len(raw); i++ {
		c := raw[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if u > (limit-d)/10 {
			return 0, false
		}
		u = u*10 + d
	}
	if neg {
		if u == 0 {
			return 0, false // "-0" is not a canonical integer spelling
		}
		if u == maxNeg {
			return math.MinInt64, true
		}
		return -int64(u), true
	}
	return int64(u), true
}

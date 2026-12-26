package derive

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"
)

const (
	runMagic0     = 'D'
	runMagic1     = 'R'
	runMagic2     = 'U'
	runMagic3     = 'N'
	runVersion    = 1
	runHeaderLen  = 20
	runEntryLen   = 20
	runTrailerLen = 4
)

// ErrCorruptRun reports a truncated, malformed, unsorted, duplicate, or
// checksum-failed DRUN run frame.
var ErrCorruptRun = errors.New("derive: corrupt DRUN secondary index run")

// RunEntry maps one indexed column value code to a folded leaf ID that may
// contain matching rows. Stale entries after updates or deletes are safe false
// positives filtered in-leaf by LeafLocator.
type RunEntry struct {
	Col    uint16
	Code   uint64
	LeafID uint64
}

func compareRunEntry(a, b RunEntry) int {
	if a.Col != b.Col {
		if a.Col < b.Col {
			return -1
		}
		return 1
	}
	if a.Code != b.Code {
		if a.Code < b.Code {
			return -1
		}
		return 1
	}
	if a.LeafID != b.LeafID {
		if a.LeafID < b.LeafID {
			return -1
		}
		return 1
	}
	return 0
}

// Run is an immutable sorted, deduplicated slice of RunEntry values produced
// synchronously when one or more leaves fold.
//
// Thread-safety: immutable after build or OpenRunInto; safe for concurrent reads.
type Run struct {
	Generation uint32
	Entries    []RunEntry
}

// ByteSize returns the canonical serialized wire size of r in bytes.
func (r *Run) ByteSize() int {
	if r == nil {
		return runHeaderLen + runTrailerLen
	}
	return runHeaderLen + len(r.Entries)*runEntryLen + runTrailerLen
}

// FindLeavesInto appends all leaf IDs matching (col, code) to dst using O(log m)
// binary search. Zero allocations on warm calls.
func (r *Run) FindLeavesInto(col uint16, code uint64, dst []uint64) []uint64 {
	if r == nil || len(r.Entries) == 0 {
		return dst
	}
	es := r.Entries
	lo, hi := 0, len(es)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		e := es[mid]
		if e.Col < col || (e.Col == col && e.Code < code) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for i := lo; i < len(es); i++ {
		e := es[i]
		if e.Col != col || e.Code != code {
			break
		}
		dst = append(dst, e.LeafID)
	}
	return dst
}

// MarshalRunInto encodes r into canonical DRUN binary format with Castagnoli CRC32C.
func (r *Run) MarshalRunInto(dst []byte) ([]byte, error) {
	if r == nil || uint64(len(r.Entries)) > math.MaxUint32 {
		return dst, ErrCorruptRun
	}
	start := len(dst)
	total := runHeaderLen + len(r.Entries)*runEntryLen + runTrailerLen
	dst = slices.Grow(dst, total)[:start+total]
	buf := dst[start:]
	buf[0], buf[1], buf[2], buf[3] = runMagic0, runMagic1, runMagic2, runMagic3
	buf[4] = runVersion
	buf[5], buf[6], buf[7] = 0, 0, 0
	binary.LittleEndian.PutUint32(buf[8:12], r.Generation)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(r.Entries)))
	binary.LittleEndian.PutUint32(buf[16:20], 0)

	pos := runHeaderLen
	for i, e := range r.Entries {
		if i > 0 && compareRunEntry(r.Entries[i-1], e) >= 0 {
			return dst[:start], ErrCorruptRun
		}
		binary.LittleEndian.PutUint16(buf[pos:pos+2], e.Col)
		binary.LittleEndian.PutUint16(buf[pos+2:pos+4], 0)
		binary.LittleEndian.PutUint64(buf[pos+4:pos+12], e.Code)
		binary.LittleEndian.PutUint64(buf[pos+12:pos+20], e.LeafID)
		pos += runEntryLen
	}
	crc := crc32.Checksum(buf[:pos], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], crc)
	return dst, nil
}

// OpenRun decodes and validates a DRUN frame, failing closed on corruption.
func OpenRun(src []byte) (*Run, error) {
	var r Run
	if err := OpenRunInto(src, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

// OpenRunInto decodes and validates a DRUN frame into dst, reusing dst capacity.
func OpenRunInto(src []byte, dst *Run) error {
	if dst == nil || len(src) < runHeaderLen+runTrailerLen {
		return ErrCorruptRun
	}
	if src[0] != runMagic0 || src[1] != runMagic1 || src[2] != runMagic2 || src[3] != runMagic3 {
		return ErrCorruptRun
	}
	if src[4] != runVersion || src[5] != 0 || src[6] != 0 || src[7] != 0 {
		return ErrCorruptRun
	}
	crcOff := len(src) - runTrailerLen
	if crc32.Checksum(src[:crcOff], castagnoliTable) != binary.LittleEndian.Uint32(src[crcOff:]) {
		return ErrCorruptRun
	}
	gen := binary.LittleEndian.Uint32(src[8:12])
	count := uint64(binary.LittleEndian.Uint32(src[12:16]))
	if binary.LittleEndian.Uint32(src[16:20]) != 0 {
		return ErrCorruptRun
	}
	if uint64(runHeaderLen)+count*runEntryLen+runTrailerLen != uint64(len(src)) {
		return ErrCorruptRun
	}
	if cap(dst.Entries) < int(count) {
		dst.Entries = make([]RunEntry, count)
	} else {
		dst.Entries = dst.Entries[:count]
	}
	pos := runHeaderLen
	for i := range int(count) {
		col := binary.LittleEndian.Uint16(src[pos : pos+2])
		rsv := binary.LittleEndian.Uint16(src[pos+2 : pos+4])
		code := binary.LittleEndian.Uint64(src[pos+4 : pos+12])
		leafID := binary.LittleEndian.Uint64(src[pos+12 : pos+20])
		pos += runEntryLen
		if rsv != 0 {
			return ErrCorruptRun
		}
		e := RunEntry{Col: col, Code: code, LeafID: leafID}
		if i > 0 && compareRunEntry(dst.Entries[i-1], e) >= 0 {
			return ErrCorruptRun
		}
		dst.Entries[i] = e
	}
	dst.Generation = gen
	return nil
}

// FoldedLeaf holds committed row IDs, per-column codes, optional live mask, and
// derived per-column LeafLocators for one folded leaf.
type FoldedLeaf struct {
	ID       uint64
	RowIDs   []uint64
	ColCodes [][]uint64
	// Live marks whether each row position is still committed and live (nil = all live).
	Live     []bool
	Locators []*LeafLocator
}

// PendingDeltaLookup supplies uncommitted or unfolded row IDs matching (col, code).
type PendingDeltaLookup func(col uint16, code uint64, dst []uint64) []uint64

// LookupScratch holds caller-owned reusable buffers so LookupInto executes with
// 0 B/op, 0 allocs/op on warm calls.
type LookupScratch struct {
	Leaves  []uint64
	Pos     []uint32
	Pending []uint64
}

// DerivedMetrics tracks write-amplification, page-dirty, run-size, and lookup
// device-read statistics for a DerivedIndex.
type DerivedMetrics struct {
	WALBytesPerInsert    int
	LeafDirtiesPerInsert int
	RunBytesPerRow       float64
	DeviceReadsPerLookup float64
	LastLookupReads      int
	Lookups              uint64
	TotalDeviceReads     uint64
	TotalRunBytes        int
	TotalLocatorBytes    int
	TotalFoldedRows      int
}

// DerivedIndex maintains secondary indexes purely as derived state of folded
// leaves: zero WAL bytes and zero commit-path index page dirties per insert.
//
// Thread-safety: single-writer / externally synchronized mutation; LookupInto
// is safe for concurrent readers once leaves and runs are published immutably.
type DerivedIndex struct {
	numCols   int
	leaves    map[uint64]*FoldedLeaf
	leafOrder []uint64
	runs      []*Run
	nextGen   uint32
	metrics   DerivedMetrics
	buildBuf  []RunEntry
}

// NewDerivedIndex constructs a derived secondary index over numCols columns.
// payloadWALBytes is the commit-path WAL size of one base-row insert (e.g. 100 B).
func NewDerivedIndex(numCols, payloadWALBytes int) *DerivedIndex {
	return &DerivedIndex{
		numCols: numCols,
		leaves:  make(map[uint64]*FoldedLeaf),
		metrics: DerivedMetrics{
			WALBytesPerInsert:    payloadWALBytes,
			LeafDirtiesPerInsert: 1, // base leaf only; secondary indexes never dirty on commit
		},
	}
}

// Metrics returns the current accounting snapshot.
func (d *DerivedIndex) Metrics() DerivedMetrics {
	m := d.metrics
	if m.TotalFoldedRows > 0 {
		m.RunBytesPerRow = float64(m.TotalRunBytes) / float64(m.TotalFoldedRows)
	}
	if m.Lookups > 0 {
		m.DeviceReadsPerLookup = float64(m.TotalDeviceReads) / float64(m.Lookups)
	}
	return m
}

// RunCount returns the number of active global runs.
func (d *DerivedIndex) RunCount() int { return len(d.runs) }

// Runs returns the immutable slice of active global runs.
func (d *DerivedIndex) Runs() []*Run { return d.runs }

// FoldLeaf derives per-column LeafLocators and appends one deduplicated global
// (col, code, leaf_id) Run for leaf synchronously. Zero WAL bytes are written.
func (d *DerivedIndex) FoldLeaf(leaf *FoldedLeaf) {
	if leaf == nil {
		return
	}
	if _, exists := d.leaves[leaf.ID]; !exists {
		d.leafOrder = append(d.leafOrder, leaf.ID)
	}
	d.leaves[leaf.ID] = leaf
	d.deriveLeafArtifacts(leaf)
}

func (d *DerivedIndex) deriveLeafArtifacts(leaf *FoldedLeaf) {
	n := len(leaf.RowIDs)
	if cap(leaf.Locators) < d.numCols {
		leaf.Locators = make([]*LeafLocator, d.numCols)
	} else {
		leaf.Locators = leaf.Locators[:d.numCols]
	}
	d.buildBuf = d.buildBuf[:0]
	for col := range d.numCols {
		if col >= len(leaf.ColCodes) {
			continue
		}
		codes := leaf.ColCodes[col]
		if leaf.Locators[col] == nil {
			leaf.Locators[col] = BuildLeafLocator(leaf.ID, uint16(col), codes)
		} else {
			leaf.Locators[col].BuildInto(leaf.ID, uint16(col), codes)
		}
		loc := leaf.Locators[col]
		d.metrics.TotalLocatorBytes += loc.ByteLen()
		live := leaf.Live
		hasLive := live != nil && len(live) >= len(codes)
		// orderBuf is already sorted by (codes[rowIdx], rowIdx) ascending, so a
		// single linear pass produces strictly sorted, deduplicated RunEntries.
		order := loc.orderBuf
		var prevCode uint64
		hasPrev := false
		for _, rowIdx := range order {
			if hasLive && !live[rowIdx] {
				continue
			}
			c := codes[rowIdx]
			if hasPrev && c == prevCode {
				continue
			}
			d.buildBuf = append(d.buildBuf, RunEntry{
				Col:    uint16(col),
				Code:   c,
				LeafID: leaf.ID,
			})
			prevCode = c
			hasPrev = true
		}
	}
	run := &Run{
		Generation: d.nextGen,
		Entries:    make([]RunEntry, len(d.buildBuf)),
	}
	copy(run.Entries, d.buildBuf)
	d.nextGen++
	d.runs = append(d.runs, run)
	d.metrics.TotalRunBytes += run.ByteSize()
	d.metrics.TotalFoldedRows += n
}

// MergeRuns synchronously compacts oldest runs up to entryBudget total entries
// into one sorted deduplicated run. Zero background goroutines are spawned.
func (d *DerivedIndex) MergeRuns(entryBudget int) (mergedRuns, bytesWritten int) {
	if len(d.runs) <= 1 || entryBudget <= 0 {
		return 0, 0
	}
	take := 0
	sumEntries := 0
	for take < len(d.runs) {
		n := len(d.runs[take].Entries)
		if take > 0 && sumEntries+n > entryBudget {
			break
		}
		sumEntries += n
		take++
	}
	if take <= 1 {
		return 0, 0
	}
	removedBytes := 0
	for i := range take {
		removedBytes += d.runs[i].ByteSize()
	}
	var entries []RunEntry
	if take <= 8 {
		entries = mergeSortedRuns(d.runs[:take], make([]RunEntry, 0, sumEntries))
	} else {
		buf := make([]RunEntry, 0, sumEntries)
		for i := range take {
			buf = append(buf, d.runs[i].Entries...)
		}
		entries = slices.Clone(sortDedupEntries(buf))
	}
	merged := &Run{
		Generation: d.nextGen,
		Entries:    entries,
	}
	d.nextGen++
	newRuns := make([]*Run, 0, len(d.runs)-take+1)
	newRuns = append(newRuns, merged)
	newRuns = append(newRuns, d.runs[take:]...)
	d.runs = newRuns
	bytesWritten = merged.ByteSize()
	d.metrics.TotalRunBytes = d.metrics.TotalRunBytes - removedBytes + bytesWritten
	return take, bytesWritten
}

// LookupInto returns all exact live rowIDs matching (col, code) by unioning:
//  1. Folded runs (filtered through each matching leaf's LeafLocator, dropping
//     stale entries and deleted rows cleanly).
//  2. Uncommitted/unfolded rows from pendingFn (may be nil).
//
// Warm calls perform 0 B/op, 0 allocs/op using dst and sc.
func (d *DerivedIndex) LookupInto(
	col uint16,
	code uint64,
	pendingFn PendingDeltaLookup,
	dst []uint64,
	sc *LookupScratch,
) []uint64 {
	out := dst[:0]
	leaves := sc.Leaves[:0]
	reads := len(d.runs) // 1 probed run header/block per active run
	for _, run := range d.runs {
		leaves = run.FindLeavesInto(col, code, leaves)
	}
	slices.Sort(leaves)
	leaves = compactUniqueUint64(leaves)
	sc.Leaves = leaves

	for _, leafID := range leaves {
		leaf := d.leaves[leafID]
		if leaf == nil || int(col) >= len(leaf.Locators) || leaf.Locators[col] == nil {
			continue
		}
		reads++ // 1 leaf read per candidate leaf
		pos := sc.Pos[:0]
		pos = leaf.Locators[col].FindCodeInto(code, leaf.ColCodes[col], pos)
		sc.Pos = pos
		for _, p := range pos {
			if leaf.Live != nil && !leaf.Live[p] {
				continue
			}
			out = append(out, leaf.RowIDs[p])
		}
	}
	if pendingFn != nil {
		pend := pendingFn(col, code, sc.Pending[:0])
		sc.Pending = pend
		out = append(out, pend...)
	}
	slices.Sort(out)
	out = compactUniqueUint64(out)

	d.metrics.LastLookupReads = reads
	d.metrics.TotalDeviceReads += uint64(reads)
	d.metrics.Lookups++
	return out
}

// WipeDerived removes all derived global runs and leaf locators while leaving
// base committed leaf data untouched.
func (d *DerivedIndex) WipeDerived() {
	d.runs = d.runs[:0]
	d.nextGen = 0
	d.metrics.TotalRunBytes = 0
	d.metrics.TotalLocatorBytes = 0
	d.metrics.TotalFoldedRows = 0
	for _, leaf := range d.leaves {
		leaf.Locators = nil
	}
}

// RebuildFromLeaves wipes all derived state and deterministically rebuilds
// bit-identical locators and a single merged global run solely from folded leaves.
func (d *DerivedIndex) RebuildFromLeaves(leaves []*FoldedLeaf) {
	d.WipeDerived()
	d.leaves = make(map[uint64]*FoldedLeaf, len(leaves))
	d.leafOrder = d.leafOrder[:0]
	totalEntries := 0
	for _, leaf := range leaves {
		if leaf == nil {
			continue
		}
		d.leaves[leaf.ID] = leaf
		d.leafOrder = append(d.leafOrder, leaf.ID)
		d.deriveLeafArtifacts(leaf)
		totalEntries += len(d.runs[len(d.runs)-1].Entries)
	}
	if len(d.runs) > 1 {
		d.MergeRuns(totalEntries + 1)
	}
}

func mergeSortedRuns(runs []*Run, dst []RunEntry) []RunEntry {
	var pos [8]int
	active := len(runs)
	for {
		best := -1
		var bestE RunEntry
		for i := range active {
			es := runs[i].Entries
			p := pos[i]
			if p >= len(es) {
				continue
			}
			e := es[p]
			if best < 0 || compareRunEntry(e, bestE) < 0 {
				best = i
				bestE = e
			}
		}
		if best < 0 {
			return dst
		}
		pos[best]++
		if len(dst) == 0 || compareRunEntry(dst[len(dst)-1], bestE) != 0 {
			dst = append(dst, bestE)
		}
	}
}

func sortDedupEntries(entries []RunEntry) []RunEntry {
	if len(entries) <= 1 {
		return entries
	}
	slices.SortFunc(entries, compareRunEntry)
	n := 1
	for i := 1; i < len(entries); i++ {
		if compareRunEntry(entries[i], entries[n-1]) != 0 {
			entries[n] = entries[i]
			n++
		}
	}
	return entries[:n]
}

func compactUniqueUint64(s []uint64) []uint64 {
	if len(s) <= 1 {
		return s
	}
	n := 1
	for i := 1; i < len(s); i++ {
		if s[i] != s[n-1] {
			s[n] = s[i]
			n++
		}
	}
	return s[:n]
}

// Package memlife provides off-heap and arena memory lifecycle tracking and a
// pluggable allocator control plane designed so mmap or heap-backed regions can
// be swapped for a native allocator (such as jemalloc) without changing callers.
//
// In production, counter updates sit strictly on slow-path arena/block Alloc and
// Close boundaries: they use cache-line-padded atomic operations, perform zero
// heap allocations, and capture no call stacks unless debug tracking is
// explicitly enabled.
package memlife

import (
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// Tag identifies the owning subsystem for an arena or off-heap allocation.
type Tag uint8

const (
	TagStoreMem Tag = iota
	TagStoreIOArena
	TagScratchLease
	TagSpill
	TagVGraph
	TagExprJIT
	TagByteMap
	TagQueryScratch
	TagStorageSlab
	TagTinScratch
	NumTags
)

var tagNames = [NumTags]string{
	TagStoreMem:     "storemem",
	TagStoreIOArena: "storeio_arena",
	TagScratchLease: "scratch_lease",
	TagSpill:        "spill",
	TagVGraph:       "vgraph",
	TagExprJIT:      "exprjit",
	TagByteMap:      "bytemap",
	TagQueryScratch: "query_scratch",
	TagStorageSlab:  "storage_slab",
	TagTinScratch:   "tin_scratch",
}

// String returns the canonical metric label for t.
func (t Tag) String() string {
	if t < NumTags {
		return tagNames[t]
	}
	return fmt.Sprintf("unknown(%d)", t)
}

func validTag(t Tag) bool { return t < NumTags }

// tagCounters is padded to 128 bytes to avoid false sharing on Apple Silicon
// and x86 prefetcher pairs.
type tagCounters struct {
	liveBytes     atomic.Int64
	liveAllocs    atomic.Int64
	peakBytes     atomic.Int64
	totalAllocs   atomic.Uint64
	totalFrees    atomic.Uint64
	doubleFrees   atomic.Uint64
	useAfterClose atomic.Uint64
	_             [72]byte
}

// TagStats is a point-in-time snapshot of counters for one Tag.
type TagStats struct {
	Tag           Tag
	LiveBytes     uint64
	LiveAllocs    uint64
	PeakBytes     uint64
	TotalAllocs   uint64
	TotalFrees    uint64
	DoubleFrees   uint64
	UseAfterClose uint64
}

// Stats is a point-in-time snapshot of counters across all Tags.
type Stats struct {
	Epoch              uint64
	Tags               [NumTags]TagStats
	TotalLiveBytes     uint64
	TotalLiveAllocs    uint64
	TotalPeakBytes     uint64
	TotalAllocs        uint64
	TotalFrees         uint64
	TotalDoubleFrees   uint64
	TotalUseAfterClose uint64
}

// LeakRecord describes an allocation still live while debug tracking is active.
type LeakRecord struct {
	ID    uint64
	Tag   Tag
	Size  uint64
	Stack string
}

const maxStackFrames = 16

type debugEntry struct {
	id   uint64
	tag  Tag
	size uint64
	nPCs int
	pcs  [maxStackFrames]uintptr
}

var (
	counters      [NumTags]tagCounters
	debugEnabled  atomic.Bool
	debugRefCount atomic.Int64
	nextHandleID  atomic.Uint64

	debugMu   sync.Mutex
	debugLive map[uint64]debugEntry
)

func updatePeak(dst *atomic.Int64, cur int64) {
	for {
		peak := dst.Load()
		if cur <= peak {
			return
		}
		if dst.CompareAndSwap(peak, cur) {
			return
		}
	}
}

// LiveBytes returns the live byte count for tag using a single atomic load.
func LiveBytes(tag Tag) uint64 {
	if !validTag(tag) {
		return 0
	}
	return uint64(max(counters[tag].liveBytes.Load(), 0))
}

// LiveAllocs returns the live allocation count for tag using a single atomic load.
func LiveAllocs(tag Tag) uint64 {
	if !validTag(tag) {
		return 0
	}
	return uint64(max(counters[tag].liveAllocs.Load(), 0))
}

func clampInt64(size uint64) int64 {
	if size > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(size)
}

// AddLive increments the live byte and allocation counters for tag.
// Fast path: atomics only, zero heap allocations.
func AddLive(tag Tag, size uint64) {
	if !validTag(tag) {
		return
	}
	c := &counters[tag]
	cur := c.liveBytes.Add(clampInt64(size))
	c.liveAllocs.Add(1)
	c.totalAllocs.Add(1)
	updatePeak(&c.peakBytes, cur)
}

// SubLive decrements the live byte and allocation counters for tag without
// underflowing below zero. Fast path: atomics only, zero heap allocations.
func SubLive(tag Tag, size uint64) {
	if !validTag(tag) {
		return
	}
	c := &counters[tag]
	subClamped(&c.liveBytes, clampInt64(size))
	subClamped(&c.liveAllocs, 1)
	c.totalFrees.Add(1)
}

func subClamped(dst *atomic.Int64, delta int64) {
	if delta <= 0 {
		return
	}
	for {
		cur := dst.Load()
		next := cur - delta
		if next < 0 {
			next = 0
		}
		if dst.CompareAndSwap(cur, next) {
			return
		}
	}
}

// DebugTrackingEnabled reports whether strict stack-capturing debug mode is active.
func DebugTrackingEnabled() bool {
	return debugEnabled.Load()
}

// EnableDebugTracking activates strict allocation call-stack tracking until
// the returned disable function is called. Calls nest safely via refcounting.
func EnableDebugTracking() func() {
	if debugRefCount.Add(1) == 1 {
		debugEnabled.Store(true)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if debugRefCount.Add(-1) <= 0 {
				debugEnabled.Store(false)
			}
		})
	}
}

// RecordAlloc updates live counters for tag. When debug tracking is enabled it
// also captures the caller stack and returns a non-zero tracking handle ID.
// When debug tracking is disabled it performs zero allocations and returns 0.
func RecordAlloc(tag Tag, size uint64) uint64 {
	AddLive(tag, size)
	if !debugEnabled.Load() {
		return 0
	}
	return recordDebugEntry(tag, size, 3)
}

// RecordFree updates live counters for tag and, when id is non-zero and debug
// tracking is enabled, validates that id is currently live. If id was already
// freed or is unknown, it increments DoubleFrees without decrementing live
// counters.
func RecordFree(tag Tag, id, size uint64) {
	if id != 0 && debugEnabled.Load() {
		if !removeDebugEntry(id) {
			RecordDoubleFree(tag)
			return
		}
	} else if id != 0 {
		removeDebugEntry(id)
	}
	SubLive(tag, size)
}

// TrackDebugAlloc captures a debug stack entry without modifying live counters.
// Use only from callers that already called AddLive on a lower layer.
func TrackDebugAlloc(tag Tag, size uint64) uint64 {
	if !debugEnabled.Load() || !validTag(tag) {
		return 0
	}
	return recordDebugEntry(tag, size, 3)
}

// TrackDebugFree removes a debug stack entry without modifying live counters.
// Returns false and records a double-free if id was active under debug tracking
// and has already been removed.
func TrackDebugFree(tag Tag, id uint64) bool {
	if id == 0 {
		return true
	}
	if !removeDebugEntry(id) {
		RecordDoubleFree(tag)
		return false
	}
	return true
}

func recordDebugEntry(tag Tag, size uint64, skip int) uint64 {
	id := nextHandleID.Add(1)
	var e debugEntry
	e.id = id
	e.tag = tag
	e.size = size
	e.nPCs = runtime.Callers(skip, e.pcs[:])

	debugMu.Lock()
	if debugLive == nil {
		debugLive = make(map[uint64]debugEntry)
	}
	debugLive[id] = e
	debugMu.Unlock()
	return id
}

func removeDebugEntry(id uint64) bool {
	debugMu.Lock()
	_, ok := debugLive[id]
	if ok {
		delete(debugLive, id)
	}
	debugMu.Unlock()
	return ok
}

// RecordDoubleFree increments the double-free violation counter for tag.
func RecordDoubleFree(tag Tag) {
	if !validTag(tag) {
		return
	}
	counters[tag].doubleFrees.Add(1)
}

// RecordUseAfterClose increments the use-after-close violation counter for tag.
func RecordUseAfterClose(tag Tag) {
	if !validTag(tag) {
		return
	}
	counters[tag].useAfterClose.Add(1)
}

// TagSnapshot returns the current counters for tag.
func TagSnapshot(tag Tag) TagStats {
	if !validTag(tag) {
		return TagStats{Tag: tag}
	}
	c := &counters[tag]
	return TagStats{
		Tag:           tag,
		LiveBytes:     uint64(max(c.liveBytes.Load(), 0)),
		LiveAllocs:    uint64(max(c.liveAllocs.Load(), 0)),
		PeakBytes:     uint64(max(c.peakBytes.Load(), 0)),
		TotalAllocs:   c.totalAllocs.Load(),
		TotalFrees:    c.totalFrees.Load(),
		DoubleFrees:   c.doubleFrees.Load(),
		UseAfterClose: c.useAfterClose.Load(),
	}
}

// Snapshot returns the current counters across all tags along with the current
// debug allocation epoch.
func Snapshot() Stats {
	var s Stats
	s.Epoch = nextHandleID.Load()
	for t := range NumTags {
		ts := TagSnapshot(t)
		s.Tags[t] = ts
		s.TotalLiveBytes += ts.LiveBytes
		s.TotalLiveAllocs += ts.LiveAllocs
		s.TotalPeakBytes += ts.PeakBytes
		s.TotalAllocs += ts.TotalAllocs
		s.TotalFrees += ts.TotalFrees
		s.TotalDoubleFrees += ts.DoubleFrees
		s.TotalUseAfterClose += ts.UseAfterClose
	}
	return s
}

// Reset zeroes all counters and clears captured debug entries. Intended for tests.
func Reset() {
	for t := range NumTags {
		c := &counters[t]
		c.liveBytes.Store(0)
		c.liveAllocs.Store(0)
		c.peakBytes.Store(0)
		c.totalAllocs.Store(0)
		c.totalFrees.Store(0)
		c.doubleFrees.Store(0)
		c.useAfterClose.Store(0)
	}
	debugMu.Lock()
	clear(debugLive)
	debugMu.Unlock()
}

// Leaks returns all currently tracked debug allocations, optionally filtered by
// tags and restricted to entries with ID > minEpoch.
func Leaks(minEpoch uint64, tags ...Tag) []LeakRecord {
	debugMu.Lock()
	if len(debugLive) == 0 {
		debugMu.Unlock()
		return nil
	}
	raw := make([]debugEntry, 0, len(debugLive))
	for _, e := range debugLive {
		if e.id <= minEpoch {
			continue
		}
		if len(tags) > 0 && !slices.Contains(tags, e.tag) {
			continue
		}
		raw = append(raw, e)
	}
	debugMu.Unlock()

	if len(raw) == 0 {
		return nil
	}
	slices.SortFunc(raw, func(a, b debugEntry) int {
		if a.id < b.id {
			return -1
		}
		if a.id > b.id {
			return 1
		}
		return 0
	})
	out := make([]LeakRecord, len(raw))
	for i, e := range raw {
		out[i] = LeakRecord{
			ID:    e.id,
			Tag:   e.tag,
			Size:  e.size,
			Stack: formatStack(e.pcs[:e.nPCs]),
		}
	}
	return out
}

func formatStack(pcs []uintptr) string {
	if len(pcs) == 0 {
		return "<no stack>"
	}
	var b strings.Builder
	frames := runtime.CallersFrames(pcs)
	for {
		fr, more := frames.Next()
		fmt.Fprintf(&b, "\n    %s (%s:%d)", fr.Function, fr.File, fr.Line)
		if !more {
			break
		}
	}
	return b.String()
}

// testingTB is the minimal subset of *testing.T / *testing.B needed for leak assertions.
type testingTB interface {
	Helper()
	Fatalf(format string, args ...any)
}

// AssertNoLeaks fails t if any selected tag (or any tag when none are given)
// has non-zero LiveBytes, LiveAllocs, DoubleFrees, or UseAfterClose, including
// creation call stacks for any allocations captured under debug tracking.
func AssertNoLeaks(t testingTB, tags ...Tag) {
	t.Helper()
	checkTags := selectedTags(tags)
	snap := Snapshot()
	var problems []string
	for _, tag := range checkTags {
		ts := snap.Tags[tag]
		if ts.LiveBytes != 0 || ts.LiveAllocs != 0 || ts.DoubleFrees != 0 || ts.UseAfterClose != 0 {
			problems = append(problems, fmt.Sprintf(
				"tag=%s liveBytes=%d liveAllocs=%d doubleFrees=%d useAfterClose=%d",
				tag, ts.LiveBytes, ts.LiveAllocs, ts.DoubleFrees, ts.UseAfterClose,
			))
		}
	}
	if len(problems) == 0 {
		return
	}
	reportViolations(t, "memlife: lifecycle violations detected:", problems, Leaks(0, checkTags...))
}

// AssertDeltaZero fails t if any selected tag (or any tag when none are given)
// changed LiveBytes, LiveAllocs, DoubleFrees, or UseAfterClose relative to before.
// Allocations captured under debug tracking after before.Epoch are printed with
// their creation call stacks.
func AssertDeltaZero(t testingTB, before Stats, tags ...Tag) {
	t.Helper()
	checkTags := selectedTags(tags)
	after := Snapshot()
	var problems []string
	for _, tag := range checkTags {
		b := before.Tags[tag]
		a := after.Tags[tag]
		if a.LiveBytes != b.LiveBytes || a.LiveAllocs != b.LiveAllocs ||
			a.DoubleFrees != b.DoubleFrees || a.UseAfterClose != b.UseAfterClose {
			problems = append(problems, fmt.Sprintf(
				"tag=%s liveBytes=%d->%d liveAllocs=%d->%d doubleFrees=%d->%d useAfterClose=%d->%d",
				tag,
				b.LiveBytes, a.LiveBytes,
				b.LiveAllocs, a.LiveAllocs,
				b.DoubleFrees, a.DoubleFrees,
				b.UseAfterClose, a.UseAfterClose,
			))
		}
	}
	if len(problems) == 0 {
		return
	}
	reportViolations(t, "memlife: lifecycle delta violations detected:", problems, Leaks(before.Epoch, checkTags...))
}

func reportViolations(t testingTB, header string, problems []string, leaks []LeakRecord) {
	t.Helper()
	var b strings.Builder
	b.WriteString(header)
	for _, p := range problems {
		b.WriteString("\n  ")
		b.WriteString(p)
	}
	for _, l := range leaks {
		fmt.Fprintf(&b, "\n  leak id=%d tag=%s size=%d%s", l.ID, l.Tag, l.Size, l.Stack)
	}
	t.Fatalf("%s", b.String())
}

func selectedTags(tags []Tag) []Tag {
	if len(tags) > 0 {
		return tags
	}
	all := make([]Tag, NumTags)
	for i := range NumTags {
		all[i] = i
	}
	return all
}

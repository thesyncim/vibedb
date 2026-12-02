package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A replica answers a read at T, at or below its closed timestamp, from its
// applied state with every row change above T undone. The before-image
// window keeps what that needs, in memory only:
//
//   - one record per changed row of every published apply, in apply order:
//     the version timestamp, the applied index, the relation, the key, and
//     the row as it was before the change (or its absence);
//   - a floor: the largest version timestamp the window no longer holds.
//
// The value of a key at T is the before-image of its first record (in apply
// order) whose version timestamp is above T, or the applied value when there
// is none. Versions of one key are applied in increasing timestamp order: an
// ordinary write cannot land on a key that holds an intent, and a prepare
// after a write w gets a timestamp above w's. A record that left the window
// has a timestamp at or below the floor, so for T at or above the floor
// every record above T is still held and the answer is exact. Below the
// floor a read is refused with the floor.
//
// The window is armed by the first as-of read of a group and disarmed after
// MaxAsOfAge without one, so a group nobody reads as of pays one branch per
// apply. Its records live in fixed-size segments drawn from one process-wide
// pool. A group that finds the pool empty reclaims the segment written least
// recently in the whole process, its own or another group's, and the owner's
// floor rises; so the budget never depends on whether other groups apply.
// Apply never waits for a reader: a reader pins the segments it reads, an
// evicted pinned segment leaves the window at once, and its memory returns
// to the pool when the last reader unpins it.
//
// Nothing here is durable. A reopen, a staged snapshot or a split child
// starts a new Machine, which starts disarmed; an ownership or schema
// transition and a snapshot install reset the floor to the commit clock.

const (
	// MaxAsOfAge bounds how far below the commit clock the window reaches,
	// and how long a group stays armed without an as-of read: twice the
	// default read staleness of three seconds.
	MaxAsOfAge = 6 * time.Second
	// MaxAsOfUndoBytes bounds the undo records one as-of cut applies.
	MaxAsOfUndoBytes = 4 << 20

	beforeImageSegmentBytes = 256 << 10
	// beforeImageBudgetBytes is the process-wide window budget, shared by
	// every group, segment payloads and their indexes together.
	beforeImageBudgetBytes = 64 << 20

	// Record layout, little endian: version wall 8, logical 4, applied 8,
	// relation 2, key length 4, before length 4, found 1, key, before.
	beforeImageRecordHeader = 31
)

var (
	// ErrAsOfHistoryUnavailable is the refusal of a read at T below the
	// window floor. The error is an *AsOfHistoryUnavailableError.
	ErrAsOfHistoryUnavailable = errors.New("replicatedstate: as-of history unavailable")
	// ErrAsOfNotClosed refuses a read at T above the published closed
	// timestamp.
	ErrAsOfNotClosed = errors.New("replicatedstate: as-of timestamp above the closed timestamp")
	// ErrAsOfUndoBound refuses a read that would apply more undo bytes than
	// its cut allows. The error is an *AsOfUndoBoundError.
	ErrAsOfUndoBound = errors.New("replicatedstate: as-of read exceeds its undo bound")
)

// AsOfHistoryUnavailableError carries the floor a retry must reach.
type AsOfHistoryUnavailableError struct {
	Requested hlc.Timestamp
	Floor     hlc.Timestamp
}

func (e *AsOfHistoryUnavailableError) Error() string {
	return fmt.Sprintf("%v: %s is below the window floor %s", ErrAsOfHistoryUnavailable, e.Requested, e.Floor)
}

func (e *AsOfHistoryUnavailableError) Is(target error) bool {
	return target == ErrAsOfHistoryUnavailable
}

// AsOfUndoBoundError carries the per-read undo limit.
type AsOfUndoBoundError struct {
	Limit uint64
}

func (e *AsOfUndoBoundError) Error() string {
	return fmt.Sprintf("%v: limit %d bytes", ErrAsOfUndoBound, e.Limit)
}

func (e *AsOfUndoBoundError) Is(target error) bool { return target == ErrAsOfUndoBound }

// beforeImagePool is a fixed byte budget of equal segments. Segments are
// created on demand up to the budget and then only recycled. The pool knows
// every armed window, so a group that finds it empty reclaims the segment
// written least recently anywhere in the process, its own or another
// group's: no group can hold the budget by going idle.
type beforeImagePool struct {
	segmentBytes int
	maxSegments  int
	// stamp orders appends across the process: each armed apply takes one
	// value and stamps the segments it writes.
	stamp   atomic.Uint64
	mu      sync.Mutex
	created int
	free    []*beforeImageSegment
	holders []*beforeImageSegments
}

var processBeforeImagePool = newBeforeImagePool(beforeImageBudgetBytes, beforeImageSegmentBytes)

func newBeforeImagePool(budgetBytes, segmentBytes int) *beforeImagePool {
	perSegment := segmentBytes + 4*beforeImageIndexCapacity(segmentBytes)
	segments := max(budgetBytes/perSegment, 1)
	return &beforeImagePool{
		segmentBytes: segmentBytes, maxSegments: segments,
		free: make([]*beforeImageSegment, 0, segments),
	}
}

func beforeImageIndexCapacity(segmentBytes int) int {
	return segmentBytes / (beforeImageRecordHeader + 1)
}

// get returns an empty segment, or nil when the budget is spent.
func (p *beforeImagePool) get() *beforeImageSegment {
	p.mu.Lock()
	defer p.mu.Unlock()
	if n := len(p.free); n != 0 {
		segment := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		return segment
	}
	if p.created == p.maxSegments {
		return nil
	}
	p.created++
	return &beforeImageSegment{
		pool:  p,
		data:  make([]byte, 0, p.segmentBytes),
		index: make([]uint32, 0, beforeImageIndexCapacity(p.segmentBytes)),
	}
}

func (p *beforeImagePool) put(segment *beforeImageSegment) {
	segment.data = segment.data[:0]
	segment.index = segment.index[:0]
	segment.records = 0
	segment.maxTS = hlc.Timestamp{}
	segment.lastAppend = 0
	segment.sealed = false
	segment.indexed.Store(false)
	segment.state.Store(0)
	p.mu.Lock()
	p.free = append(p.free, segment)
	p.mu.Unlock()
}

// beforeImageUnlinked marks a segment that left its window; the low bits
// count reader pins.
const beforeImageUnlinked = int64(1) << 62

// beforeImageSegment holds records in apply order. Apply appends under the
// machine lock; a reader reads only the prefix it saw when it pinned. Once
// sealed, the bytes never change, and the first reader that needs the
// sorted (relation, key, apply order) index builds it.
type beforeImageSegment struct {
	pool    *beforeImagePool
	data    []byte
	records int
	maxTS   hlc.Timestamp
	sealed  bool
	// lastAppend is the pool stamp of the apply that last wrote here.
	lastAppend uint64

	indexMu sync.Mutex
	indexed atomic.Bool
	index   []uint32

	state atomic.Int64
}

func (s *beforeImageSegment) unpin() {
	if s.state.Add(-1) == beforeImageUnlinked {
		s.pool.put(s)
	}
}

// unlink removes the segment from its window. It returns to the pool now, or
// when its last reader unpins it.
func (s *beforeImageSegment) unlink() {
	if s.state.Or(beforeImageUnlinked) == 0 {
		s.pool.put(s)
	}
}

func (s *beforeImageSegment) fits(record int) bool {
	return record <= cap(s.data)-len(s.data) && s.records < cap(s.index)
}

func (s *beforeImageSegment) append(
	stamp uint64, ts hlc.Timestamp, applied uint64, relation replication.RelationID,
	key, before []byte, found bool,
) {
	at := len(s.data)
	s.data = s.data[:at+beforeImageRecordHeader]
	header := s.data[at:]
	binary.LittleEndian.PutUint64(header[0:], uint64(ts.WallTime))
	binary.LittleEndian.PutUint32(header[8:], uint32(ts.Logical))
	binary.LittleEndian.PutUint64(header[12:], applied)
	binary.LittleEndian.PutUint16(header[20:], uint16(relation))
	binary.LittleEndian.PutUint32(header[22:], uint32(len(key)))
	binary.LittleEndian.PutUint32(header[26:], uint32(len(before)))
	header[30] = 0
	if found {
		header[30] = 1
	}
	s.data = append(s.data, key...)
	s.data = append(s.data, before...)
	s.records++
	s.lastAppend = stamp
	if s.maxTS.Less(ts) {
		s.maxTS = ts
	}
}

// beforeImageRecord is a decoded record borrowing segment bytes.
type beforeImageRecord struct {
	ts       hlc.Timestamp
	applied  uint64
	relation replication.RelationID
	key      []byte
	before   []byte
	found    bool
	size     int
}

func decodeBeforeImageRecord(data []byte, at int) beforeImageRecord {
	header := data[at : at+beforeImageRecordHeader]
	keyLength := int(binary.LittleEndian.Uint32(header[22:]))
	beforeLength := int(binary.LittleEndian.Uint32(header[26:]))
	key := at + beforeImageRecordHeader
	before := key + keyLength
	return beforeImageRecord{
		ts: hlc.Timestamp{
			WallTime: int64(binary.LittleEndian.Uint64(header[0:])),
			Logical:  int32(binary.LittleEndian.Uint32(header[8:])),
		},
		applied:  binary.LittleEndian.Uint64(header[12:]),
		relation: replication.RelationID(binary.LittleEndian.Uint16(header[20:])),
		key:      data[key:before:before],
		before:   data[before : before+beforeLength : before+beforeLength],
		found:    header[30] == 1,
		size:     beforeImageRecordHeader + keyLength + beforeLength,
	}
}

func compareBeforeImageRecordKey(data []byte, at int, relation replication.RelationID, key []byte) int {
	header := data[at : at+beforeImageRecordHeader]
	if own := replication.RelationID(binary.LittleEndian.Uint16(header[20:])); own != relation {
		if own < relation {
			return -1
		}
		return 1
	}
	keyLength := int(binary.LittleEndian.Uint32(header[22:]))
	start := at + beforeImageRecordHeader
	return bytes.Compare(data[start:start+keyLength], key)
}

// sortedIndex returns the segment's records ordered by relation, key and
// apply order. Only a sealed segment has one; data is its whole content.
func (s *beforeImageSegment) sortedIndex(data []byte) []uint32 {
	if s.indexed.Load() {
		return s.index
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	if s.indexed.Load() {
		return s.index
	}
	index := s.index[:0]
	for at := 0; at < len(data); {
		index = append(index, uint32(at))
		at += decodeBeforeImageRecord(data, at).size
	}
	slices.SortFunc(index, func(left, right uint32) int {
		a := decodeBeforeImageRecord(data, int(left))
		if order := compareBeforeImageRecordKey(data, int(right), a.relation, a.key); order != 0 {
			return -order
		}
		if left < right {
			return -1
		}
		if left > right {
			return 1
		}
		return 0
	})
	s.index = index
	s.indexed.Store(true)
	return index
}

// beforeImageView is one pinned segment as a reader saw it.
type beforeImageView struct {
	segment *beforeImageSegment
	data    []byte
	sealed  bool
}

// firstAbove returns the first record of (relation, key), in apply order,
// whose version timestamp is above at.
func (v *beforeImageView) firstAbove(
	relation replication.RelationID, key []byte, at hlc.Timestamp,
) (beforeImageRecord, bool) {
	data := v.data
	if !v.sealed {
		for offset := 0; offset < len(data); {
			record := decodeBeforeImageRecord(data, offset)
			if record.relation == relation && at.Less(record.ts) && bytes.Equal(record.key, key) {
				return record, true
			}
			offset += record.size
		}
		return beforeImageRecord{}, false
	}
	index := v.segment.sortedIndex(data)
	first, _ := slices.BinarySearchFunc(index, key, func(offset uint32, key []byte) int {
		return compareBeforeImageRecordKey(data, int(offset), relation, key)
	})
	for _, offset := range index[first:] {
		if compareBeforeImageRecordKey(data, int(offset), relation, key) != 0 {
			break
		}
		if record := decodeBeforeImageRecord(data, int(offset)); at.Less(record.ts) {
			return record, true
		}
	}
	return beforeImageRecord{}, false
}

// beforeImageFault names a deliberate defect the tests inject to prove the
// history checker and the window tests catch it. Every check is inside an
// armed or failed path; production leaves it zero.
type beforeImageFault uint8

const (
	beforeImageFaultNone beforeImageFault = iota
	// beforeImageFaultAfterCommitClock versions a release at the entry's
	// commit clock instead of its commit timestamp.
	beforeImageFaultAfterCommitClock
	// beforeImageFaultSkipIndexRelations records base relations only.
	beforeImageFaultSkipIndexRelations
	// beforeImageFaultCommitBeforePersist keeps an entry's records although
	// its persist failed, as committing staging before persist would.
	beforeImageFaultCommitBeforePersist
	// beforeImageFaultIgnoreFloor admits reads below the floor.
	beforeImageFaultIgnoreFloor
	// beforeImageFaultNoUndo answers every read from the applied state.
	beforeImageFaultNoUndo
)

var beforeImageFaultInjected beforeImageFault

// beforeImageSegments is a window's segment list and floor. Another group's
// apply can evict from it when the pool is empty, so it has its own lock,
// taken once per armed apply, by a reader while it admits and pins, and by
// a reclaiming group. The pool registers it; its GC cleanup releases it.
type beforeImageSegments struct {
	pool *beforeImagePool
	mu   sync.Mutex
	list []*beforeImageSegment
	// floor is the largest version timestamp no longer held.
	floor hlc.Timestamp
	// headStamp is the lastAppend of list[0], zero when empty. The pool
	// reads it without the lock to choose a reclaim victim.
	headStamp  atomic.Uint64
	registered int // index in pool.holders, -1 when not registered
}

func (s *beforeImageSegments) noteHeadLocked() {
	if len(s.list) == 0 {
		s.headStamp.Store(0)
		return
	}
	s.headStamp.Store(s.list[0].lastAppend)
}

func (s *beforeImageSegments) releaseLocked() {
	for i, segment := range s.list {
		segment.unlink()
		s.list[i] = nil
	}
	s.list = s.list[:0]
	s.noteHeadLocked()
}

// close releases every segment and leaves the pool's registry.
func (s *beforeImageSegments) close() {
	s.mu.Lock()
	s.releaseLocked()
	s.mu.Unlock()
	s.pool.deregister(s)
}

func (s *beforeImageSegments) raiseFloorLocked(floor hlc.Timestamp) {
	if s.floor.Less(floor) {
		s.floor = floor
	}
}

// evictOldestLocked gives up the oldest segment. The floor rises to the
// largest version timestamp it held, not its last record's: a release with
// a low commit timestamp can follow writes with higher ones.
func (s *beforeImageSegments) evictOldestLocked() {
	list := s.list
	oldest := list[0]
	s.raiseFloorLocked(oldest.maxTS)
	copy(list, list[1:])
	list[len(list)-1] = nil
	s.list = list[:len(list)-1]
	s.noteHeadLocked()
	oldest.unlink()
}

func (p *beforeImagePool) register(s *beforeImageSegments) {
	p.mu.Lock()
	s.registered = len(p.holders)
	p.holders = append(p.holders, s)
	p.mu.Unlock()
}

func (p *beforeImagePool) deregister(s *beforeImageSegments) {
	p.mu.Lock()
	defer p.mu.Unlock()
	at := s.registered
	if at < 0 || at >= len(p.holders) || p.holders[at] != s {
		return
	}
	last := len(p.holders) - 1
	p.holders[at] = p.holders[last]
	p.holders[at].registered = at
	p.holders[last] = nil
	p.holders = p.holders[:last]
	s.registered = -1
}

// reclaim evicts the segment written least recently in the process, the
// head of whichever window holds it, so a segment returns to the pool or at
// least leaves its window. self is the caller's window, whose lock the
// caller holds. A victim busy applying (its lock taken) is passed over for
// the caller's own oldest segment, which is never younger than what an idle
// group holds. It reports false when no window holds a segment.
func (p *beforeImagePool) reclaim(self *beforeImageSegments) bool {
	p.mu.Lock()
	var victim *beforeImageSegments
	oldest := uint64(math.MaxUint64)
	for _, holder := range p.holders {
		if stamp := holder.headStamp.Load(); stamp != 0 && stamp < oldest {
			oldest, victim = stamp, holder
		}
	}
	p.mu.Unlock()
	switch {
	case victim == nil:
		return false
	case victim == self:
		self.evictOldestLocked()
		return true
	case victim.mu.TryLock():
		if len(victim.list) != 0 {
			victim.evictOldestLocked()
		}
		victim.mu.Unlock()
		return true
	case len(self.list) != 0:
		self.evictOldestLocked()
		return true
	default:
		return false
	}
}

// beforeImageWindow is one group's window. Its segments are guarded by their
// own lock; staging, lastRead and the window's existence by the machine's
// write lock.
type beforeImageWindow struct {
	pool     *beforeImagePool
	segments *beforeImageSegments
	maxAge   int64
	// readSince is set by every as-of read. The next armed apply clears it
	// and moves lastRead to its own commit clock, so idleness is measured
	// on the commit clock alone, which an idle group does not advance.
	readSince atomic.Bool
	lastRead  int64
	staging   beforeImageStaging
}

func newBeforeImageWindow(pool *beforeImagePool, floor hlc.Timestamp) *beforeImageWindow {
	segments := &beforeImageSegments{
		pool: pool, list: make([]*beforeImageSegment, 0, pool.maxSegments), floor: floor,
	}
	pool.register(segments)
	window := &beforeImageWindow{pool: pool, segments: segments, maxAge: int64(MaxAsOfAge)}
	window.readSince.Store(true)
	// A Machine is dropped without a close call. Its segments return to the
	// shared budget when the window becomes unreachable.
	runtime.AddCleanup(window, (*beforeImageSegments).close, segments)
	return window
}

// floor returns the window floor.
func (w *beforeImageWindow) floor() hlc.Timestamp {
	w.segments.mu.Lock()
	defer w.segments.mu.Unlock()
	return w.segments.floor
}

// reset drops every record and raises the floor to at least floor.
func (w *beforeImageWindow) reset(floor hlc.Timestamp) {
	w.segments.mu.Lock()
	w.resetLocked(floor)
	w.segments.mu.Unlock()
}

func (w *beforeImageWindow) resetLocked(floor hlc.Timestamp) {
	w.segments.releaseLocked()
	w.segments.raiseFloorLocked(floor)
}

// appendLocked adds one record under the segments lock. It reports false
// when the record cannot be held: larger than a segment, or no segment
// anywhere in the process to reclaim.
func (w *beforeImageWindow) appendLocked(
	stamp uint64, ts hlc.Timestamp, applied uint64, relation replication.RelationID,
	key, before []byte, found bool,
) bool {
	held := w.segments
	size := beforeImageRecordHeader + len(key) + len(before)
	if size > w.pool.segmentBytes {
		return false
	}
	var tail *beforeImageSegment
	if n := len(held.list); n != 0 {
		tail = held.list[n-1]
	}
	if tail == nil || !tail.fits(size) {
		if tail != nil {
			tail.sealed = true
		}
		tail = w.pool.get()
		// Every reclaim takes a segment out of some window; pinned ones reach
		// the pool later, so the loop is bounded by the segments that exist.
		for attempts := 0; tail == nil && attempts <= 2*w.pool.maxSegments; attempts++ {
			if !w.pool.reclaim(held) {
				break
			}
			tail = w.pool.get()
		}
		if tail == nil {
			return false
		}
		held.list = append(held.list, tail)
	}
	tail.append(stamp, ts, applied, relation, key, before, found)
	return true
}

// expire runs after an armed apply at clock. It evicts segments whose newest
// version is older than the age bound, and reports whether the group applied
// a whole age of entries without an as-of read. A group that stops applying
// is not expired here; its segments are reclaimed by any group that needs
// them, oldest first, so idleness never holds the budget.
func (w *beforeImageWindow) expire(clock hlc.Timestamp) (idle bool) {
	if w.readSince.Load() {
		// A read landing between these two lines is covered by this clock.
		w.readSince.Store(false)
		w.lastRead = clock.WallTime
	}
	if clock.WallTime < math.MinInt64+w.maxAge {
		return false
	}
	cutoff := clock.WallTime - w.maxAge
	held := w.segments
	held.mu.Lock()
	for len(held.list) != 0 && held.list[0].maxTS.WallTime < cutoff {
		held.evictOldestLocked()
	}
	held.mu.Unlock()
	return w.lastRead < cutoff
}

// recordChanges records one published entry's changed rows at version
// timestamp ts. A row the window cannot hold resets it with the floor at
// after, the entry's commit clock, which every version so far is at or
// below.
func (w *beforeImageWindow) recordChanges(
	relations []relationCollection, changes []finalMutation, spans []plannedRelationChanges,
	ts, after hlc.Timestamp, applied uint64,
) {
	stamp := w.pool.stamp.Add(1)
	held := w.segments
	held.mu.Lock()
	defer held.mu.Unlock()
	defer held.noteHeadLocked()
	for _, span := range spans {
		if beforeImageFaultInjected == beforeImageFaultSkipIndexRelations && span.ordinal != 0 {
			continue
		}
		relation := relations[span.ordinal].id
		for i := span.start; i < span.end; i++ {
			change := &changes[i]
			if !w.appendLocked(stamp, ts, applied, relation, change.key, change.before, change.beforeFound) {
				w.resetLocked(after)
				return
			}
		}
	}
}

// beforeImageStaging holds the batch path's before-images from planning
// until the batch is durable. A command's staged images are addressed by
// its descriptor indexes; an accepted entry turns them into pending records,
// and a rolled-back entry's bytes are simply never referenced.
type beforeImageStaging struct {
	bytes   []byte
	slots   []beforeImageSlot
	pending []beforeImagePending
}

type beforeImageSlot struct {
	start, length uint32
}

// beforeImagePending addresses its key and before-image in the staging
// bytes: a batched transaction's keys live in planning scratch that the next
// command of the batch reuses.
type beforeImagePending struct {
	relation  replication.RelationID
	found     bool
	keyStart  uint32
	keyLength uint32
	start     uint32
	length    uint32
	ts        hlc.Timestamp
	applied   uint64
}

func (s *beforeImageStaging) begin() {
	s.bytes = s.bytes[:0]
	s.slots = s.slots[:0]
	clear(s.pending)
	s.pending = s.pending[:0]
}

// stage copies the before-image of the command's descriptor index.
func (s *beforeImageStaging) stage(descriptor uint16, current []byte) {
	slot := beforeImageSlot{start: uint32(len(s.bytes)), length: uint32(len(current))}
	s.bytes = append(s.bytes, current...)
	if int(descriptor) < len(s.slots) {
		s.slots = s.slots[:descriptor]
	}
	for len(s.slots) < int(descriptor) {
		s.slots = append(s.slots, beforeImageSlot{})
	}
	s.slots = append(s.slots, slot)
}

// accept turns an accepted entry's staged images into pending records at
// its version timestamp.
func (s *beforeImageStaging) accept(
	relations []relationCollection, plan *commandPlan, ts hlc.Timestamp, applied uint64,
) error {
	for _, span := range plan.relations {
		if beforeImageFaultInjected == beforeImageFaultSkipIndexRelations && span.ordinal != 0 {
			continue
		}
		relation := relations[span.ordinal].id
		for i := span.start; i < span.end; i++ {
			change := &plan.changes[i]
			if !change.described || int(change.descriptorIndex) >= len(s.slots) {
				return ErrInvalidCollection
			}
			slot := s.slots[change.descriptorIndex]
			keyStart := uint32(len(s.bytes))
			s.bytes = append(s.bytes, change.key...)
			s.pending = append(s.pending, beforeImagePending{
				relation: relation, found: change.beforeFound,
				keyStart: keyStart, keyLength: uint32(len(change.key)),
				start: slot.start, length: slot.length, ts: ts, applied: applied,
			})
		}
	}
	return nil
}

// truncate drops the pending records of an entry rolled back after accept.
func (s *beforeImageStaging) truncate(mark int) {
	clear(s.pending[mark:])
	s.pending = s.pending[:mark]
}

// commitStaged records every pending record; after is the batch's last
// commit clock.
func (w *beforeImageWindow) commitStaged(after hlc.Timestamp) {
	staging := &w.staging
	if len(staging.pending) != 0 {
		stamp := w.pool.stamp.Add(1)
		held := w.segments
		held.mu.Lock()
		for i := range staging.pending {
			record := &staging.pending[i]
			key := staging.bytes[record.keyStart : record.keyStart+record.keyLength]
			before := staging.bytes[record.start : record.start+record.length]
			if !w.appendLocked(stamp, record.ts, record.applied, record.relation, key, before, record.found) {
				w.resetLocked(after)
				break
			}
		}
		held.noteHeadLocked()
		held.mu.Unlock()
	}
	staging.begin()
}

// recordBeforeImages records a published single entry and ages the window.
// It runs only when the window is armed, after persist succeeded.
func (m *Machine) recordBeforeImages(
	window *beforeImageWindow, plan commandPlan, version, after hlc.Timestamp, applied uint64,
) {
	if len(plan.changes) != 0 {
		window.recordChanges(m.relations, plan.changes, plan.relations, version, after, applied)
	}
	m.ageBeforeImages(window, after)
}

// ageBeforeImages evicts by age and disarms a window nobody read for a
// whole MaxAsOfAge.
func (m *Machine) ageBeforeImages(window *beforeImageWindow, clock hlc.Timestamp) {
	if window.expire(clock) {
		window.segments.close()
		m.beforeImages = nil
	}
}

// resetBeforeImages drops the window's history at a transition or snapshot
// install: the floor becomes the commit clock.
func (m *Machine) resetBeforeImages() {
	if window := m.beforeImages; window != nil {
		window.reset(m.state.CommitClock)
	}
}

// recordFailedPersistFault runs on a failed persist. It does nothing unless
// a test injects beforeImageFaultCommitBeforePersist.
func (m *Machine) recordFailedPersistFault(plan commandPlan, next State, applied uint64) {
	if window := m.beforeImages; window != nil &&
		beforeImageFaultInjected == beforeImageFaultCommitBeforePersist && len(plan.changes) != 0 {
		window.recordChanges(m.relations, plan.changes, plan.relations, next.CommitClock, next.CommitClock, applied)
	}
}

// recordCount is the number of records the window holds.
func (w *beforeImageWindow) recordCount() int {
	w.segments.mu.Lock()
	defer w.segments.mu.Unlock()
	count := 0
	for _, segment := range w.segments.list {
		count += segment.records
	}
	return count
}

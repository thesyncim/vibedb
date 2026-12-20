package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
)

// ParticipantKeyPager scans in participant order. A nil after starts a scan,
// and a nil next ends it. Cursors are opaque but compare as bytes in page
// order: a page covers the keys after its after and at or before its next,
// and a serializable transaction records exactly that range as a ReadSpan.
// Pages must be disjoint, even across compaction, and contain at most limit
// keys with the requested prefix.
type ParticipantKeyPager interface {
	ScanKeyPage(ctx context.Context, groupID uint64, prefix, after []byte, limit int) (keys [][]byte, next []byte, err error)
}

type scratchPager interface {
	ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, scratch *ScanScratch) ([][]byte, []byte, error)
}

var errInvalidPage = errors.New("distributedtxn: invalid scan page or continuation")
var errNoPager = errors.New("distributedtxn: participant does not support paged scans")

// SupportsKeyPages lets the gateway select the ordinary query executor
// before emitting any rows when a custom participant only supports ScanKeys.
func (t *InteractiveTxn) SupportsKeyPages() bool {
	if t.coord.pager != nil {
		return t.coord.pageSupport == nil || t.coord.pageSupport.SupportsKeyPages()
	}
	return CanPageKeys(t.coord.cfg.Participants)
}

// CanPageKeys checks the underlying store when an adapter forwards scans.
func CanPageKeys(p ParticipantStore) bool {
	if _, ok := p.(*MemoryParticipantStore); ok {
		return true
	}
	if provider, ok := p.(interface{ SupportsKeyPages() bool }); ok && !provider.SupportsKeyPages() {
		return false
	}
	if _, ok := p.(scratchPager); ok {
		return true
	}
	_, ok := p.(ParticipantKeyPager)
	return ok
}

// ReadKeyPage forwards through adapters without silently falling back to
// materializing an entire shard. Results are borrowed until the next scan.
func ReadKeyPage(ctx context.Context, p ParticipantStore, groupID uint64, prefix, after []byte, limit int, scratch *ScanScratch) ([][]byte, []byte, error) {
	if m, ok := p.(*MemoryParticipantStore); ok {
		return m.ScanKeyPageInto(ctx, groupID, prefix, after, limit, scratch)
	}
	if paged, ok := p.(scratchPager); ok {
		return paged.ScanKeyPageInto(ctx, groupID, prefix, after, limit, scratch)
	}
	if paged, ok := p.(ParticipantKeyPager); ok {
		return paged.ScanKeyPage(ctx, groupID, prefix, after, limit)
	}
	return nil, nil, errNoPager
}

// ScanCursor belongs to one transaction, group and prefix. Start with a
// zero value. No participant lease needs closing when a caller stops early.
type ScanCursor struct {
	after      []byte
	staged     int
	remoteDone bool
}

// Reset starts a fresh scan while reusing small continuation buffers.
func (c *ScanCursor) Reset() {
	if cap(c.after) > 1024 {
		c.after = nil
	}
	*c = ScanCursor{after: c.after[:0]}
}

// ScanPrefixPage returns an unordered page of candidates. ReadBatchInto
// performs the normal MVCC and intent checks. Staged writes shadow duplicate
// participant keys and are emitted exactly once in workspace order. Calls
// must be serialized with changes to the transaction's own write set.
// A page can be empty before EOF. Keys expire on the next scan with scratch.
func (t *InteractiveTxn) ScanPrefixPage(ctx context.Context, groupID uint64, prefix []byte, c *ScanCursor, limit int, s *ScanScratch) ([][]byte, bool, error) {
	defer t.exitOp(t.enterOp())
	if c == nil || s == nil || limit <= 0 {
		return nil, false, errInvalidPage
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	clear(s.keys)
	s.keys = s.keys[:0]
	s.keyArena = s.keyArena[:0]
	s.covered = false
	t.mu.Lock()
	if err := t.checkActiveLocked(); err != nil {
		t.mu.Unlock()
		return nil, false, err
	}
	t.touchActivityLocked()
	var remote [][]byte
	if !c.remoteDone {
		p := t.coord.cfg.Participants
		spans, readTS := t.recordsSpans(), t.readCut.ReadTS
		guard := t.needsScanFenceLocked(groupID)
		t.mu.Unlock()
		var fence ScanFence
		if guard {
			var e error
			fence, e = t.coord.scanValidator.CaptureScanFence(ctx, groupID)
			if e != nil {
				return nil, false, e
			}
		}
		if spans {
			// Mark before listing: an insert at or below readTS either
			// precedes the mark and is listed, or follows it and is refused.
			if err := p.(ReadSpanValidator).MarkReadSpan(ctx, groupID, prefix, readTS); err != nil {
				return nil, false, err
			}
		}
		after := c.after
		if len(after) == 0 {
			after = nil
		}
		var keys [][]byte
		var next []byte
		var err error
		if pager := t.coord.pager; pager != nil {
			keys, next, err = pager.ScanKeyPageInto(ctx, groupID, prefix, after, limit, s)
		} else {
			keys, next, err = ReadKeyPage(ctx, p, groupID, prefix, after, limit, s)
		}
		if err != nil {
			return nil, false, err
		}
		if len(keys) > limit || next != nil && (len(next) == 0 || bytes.Equal(c.after, next)) {
			return nil, false, errInvalidPage
		}
		for _, k := range keys {
			if !bytes.HasPrefix(k, prefix) {
				return nil, false, errInvalidPage
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		t.mu.Lock()
		if err := t.checkActiveLocked(); err != nil {
			t.mu.Unlock()
			return nil, false, err
		}
		if guard {
			if err := t.recordFenceLocked(groupID, fence); err != nil {
				t.mu.Unlock()
				return nil, false, err
			}
		}
		if t.recordsSpans() {
			// The page covers (after, next]; record it before any of its
			// keys is read so those reads need no per-key record.
			var lo []byte
			if len(c.after) > 0 {
				lo = c.after
			}
			if err := t.recordSpanLocked(groupID, prefix, lo, next); err != nil {
				t.mu.Unlock()
				return nil, false, err
			}
			s.coveredGroup, s.covered = groupID, true
		}
		c.remoteDone = next == nil
		c.after = append(c.after[:0], next...)
		remote = keys
	}
	defer t.mu.Unlock()
	var g *txnGroupState
	if t.ws != nil {
		if idx := t.ws.findGroup(groupID); idx >= 0 {
			g = &t.ws.groups[idx]
		}
	}
	// The scratch pager can return s.keys itself. Compact only toward
	// the front, then clear stale references before appending staged keys.
	out := s.keys[:0]
	for _, k := range remote {
		if g == nil || t.ws.findWrite(g, k) < 0 {
			out = append(out, k)
		}
	}
	if len(out) < len(s.keys) {
		clear(s.keys[len(out):])
	}
	s.keys = out
	if !c.remoteDone || g == nil {
		return s.keys, c.remoteDone, nil
	}
	stop := min(g.writes.Len(), c.staged+1024)
	for c.staged < stop && len(s.keys) < limit {
		w := g.writes.At(c.staged)
		c.staged++
		if !w.active {
			continue
		}
		k := t.ws.slice(w.key)
		if bytes.HasPrefix(k, prefix) {
			start := len(s.keyArena)
			s.keyArena = append(s.keyArena, k...)
			end := len(s.keyArena)
			s.keys = append(s.keys, s.keyArena[start:end:end])
		}
	}
	return s.keys, c.staged == g.writes.Len(), nil
}

// Insertion IDs keep the resume position valid across MVCC GC. The index
// shares key bytes with the group map and is compacted during explicit GC.
// The cursor also fixes an upper bound so concurrent appends cannot starve EOF.
type scanEntry struct {
	id  uint64
	key string
}

func (g *memoryGroupStore) indexKey(key string, ks *mvccKeyState) {
	g.keys[key] = ks
	g.scanID++
	g.scanIndex = append(g.scanIndex, scanEntry{g.scanID, key})
}

// ScanKeyPageInto borrows the caller's key arena. A sparse prefix examines
// at most 1024 entries per lock acquisition, even if none match.
func (m *MemoryParticipantStore) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, s *ScanScratch) ([][]byte, []byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if limit <= 0 || s == nil || after != nil && len(after) != 16 {
		return nil, nil, errInvalidPage
	}
	g := m.getGroup(groupID)
	if g == nil {
		return nil, nil, nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	idx, upper := 0, g.scanID
	if after != nil {
		upper = binary.BigEndian.Uint64(after[8:])
		idx = searchScanIndex(g.scanIndex, binary.BigEndian.Uint64(after))
	}
	clear(s.keys)
	s.keys = s.keys[:0]
	s.keyArena = s.keyArena[:0]
	stop := min(len(g.scanIndex), idx+1024)
	for idx < stop && len(s.keys) < limit {
		e := g.scanIndex[idx]
		if e.id > upper {
			break
		}
		idx++
		if strings.HasPrefix(e.key, string(prefix)) {
			start := len(s.keyArena)
			s.keyArena = append(s.keyArena, e.key...)
			end := len(s.keyArena)
			s.keys = append(s.keys, s.keyArena[start:end:end])
		}
	}
	if idx == len(g.scanIndex) || g.scanIndex[idx].id > upper {
		return s.keys, nil, nil
	}
	return s.keys, memoryScanToken(s.token[:], g.scanIndex[idx-1].id, upper), nil
}

// searchScanIndex returns the position of the first entry after id.
func searchScanIndex(index []scanEntry, id uint64) int {
	i, _ := slices.BinarySearchFunc(index, id, func(e scanEntry, id uint64) int {
		if e.id <= id {
			return -1
		}
		return 1
	})
	return i
}

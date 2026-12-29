package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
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

// ScanCursor belongs to one transaction and prefix. Start with a zero value.
// No participant lease needs closing when a caller stops early.
//
// The first page fixes the cursor's fence: the transaction-wide position of
// the next write-log entry at that moment. The scan then sees the write set exactly as it
// stood at the fence. Staged versions written later are invisible, both as
// rows and as shadows of participant keys, and a key the fence saw staged is
// read at its fenced version even if it was rewritten since. A statement can
// therefore stage writes between pages, including to the rows it is
// scanning, without revisiting them or reading its own output. NextGroup
// moves the same scan to another group and keeps the fence; Reset starts a
// new scan that fences afresh.
type ScanCursor struct {
	after      []byte
	staged     int
	remoteDone bool
	fenced     bool
	fence      int
	cuts       int // rollback cuts already checked against fence
}

// Reset starts a fresh scan while reusing small continuation buffers.
func (c *ScanCursor) Reset() {
	if cap(c.after) > 1024 {
		c.after = nil
	}
	*c = ScanCursor{after: c.after[:0]}
}

// NextGroup restarts the cursor on another group as part of the same scan,
// so every group is read at the fence the scan's first page fixed.
func (c *ScanCursor) NextGroup() {
	fenced, fence, cuts := c.fenced, c.fence, c.cuts
	c.Reset()
	c.fenced, c.fence, c.cuts = fenced, fence, cuts
}

// logPos is the transaction-wide position of the next write-log entry.
func (ws *txnWorkspace) logPos() int { return ws.logBase + ws.writeLog.Len() }

// noFence reads the write set as it is now.
const noFence = -1

var errScanFenceRolledBack = errors.New("distributedtxn: a rollback removed writes a scan in progress had fenced")

// fencedVersion returns the version of a staged write that a reader fenced
// at write-log position fence sees. Each step follows the log entry that
// staged the current version back to the version it replaced; a version
// created at or after the fence has none, and the key reads as unstaged.
func (ws *txnWorkspace) fencedVersion(w stagedWrite, fence int) (stagedWrite, bool) {
	for w.active && w.seq >= fence {
		if w.seq < ws.logBase {
			// The entry that held the older version is gone: it was
			// dropped when the outermost savepoint was released, or the
			// write ran outside any savepoint and was never logged. A
			// statement scan never gets here, because the gateway runs
			// every statement under a savepoint; a scan that outlives its
			// statement (a suspended portal) reads the current version,
			// as scans did before fences.
			return w, true
		}
		e := ws.writeLog.At(w.seq - ws.logBase)
		if !e.existed {
			return stagedWrite{}, false
		}
		w = e.prev
	}
	return w, w.active
}

// stagedVersion looks key up in g's staged writes as seen at fence.
func (ws *txnWorkspace) stagedVersion(g *txnGroupState, key []byte, fence int) (stagedWrite, bool) {
	widx := ws.findWrite(g, key)
	if widx < 0 {
		return stagedWrite{}, false
	}
	w := g.writes.At(widx)
	if fence == noFence {
		return w, true
	}
	return ws.fencedVersion(w, fence)
}

// ScanPrefixPage returns an unordered page of candidates. ReadBatchInto
// performs the normal MVCC and intent checks. Staged writes the cursor's
// fence saw shadow duplicate participant keys and are emitted exactly once
// in workspace order. The caller may change the write set between pages,
// but must read a page with ReadBatchInto, passing the returned keys and
// the same scratch, before staging writes that page's rows lead to.
// A page can be empty before EOF. Keys expire on the next scan with scratch.
type scanPagePrep struct {
	groupID uint64
	prefix  []byte
	after   []byte
	guard   bool
	fence   ScanFence
	readCut hlc.ReadCut
	txnID   uint64
}

func (t *InteractiveTxn) beginScanPage(ctx context.Context, groupID uint64, prefix []byte, c *ScanCursor, s *ScanScratch) (scanPagePrep, error) {
	if err := ctx.Err(); err != nil {
		return scanPagePrep{}, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return scanPagePrep{}, err
	}
	s.paged, s.covered = false, false
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return scanPagePrep{}, err
	}
	if !c.fenced {
		c.fenced, c.fence, c.cuts = true, 0, 0
		if t.ws != nil {
			c.fence, c.cuts = t.ws.logPos(), len(t.ws.logCuts)
		}
	} else if t.ws != nil {
		for _, cut := range t.ws.logCuts[c.cuts:] {
			if cut < c.fence {
				t.mu.Unlock()
				return scanPagePrep{}, errScanFenceRolledBack
			}
		}
		c.cuts = len(t.ws.logCuts)
	}
	t.touchActivityLocked()
	prep := scanPagePrep{
		groupID: groupID,
		prefix:  prefix,
		guard:   t.needsScanFenceLocked(groupID),
		readCut: t.readCut,
		txnID:   t.id,
	}
	spans := t.recordsSpans()
	t.mu.Unlock()
	if prep.guard {
		var err error
		prep.fence, err = t.coord.scanValidator.CaptureScanFence(ctx, groupID)
		if err != nil {
			return scanPagePrep{}, err
		}
	}
	if spans {
		// Mark before listing: an insert at or below readTS either
		// precedes the mark and is listed, or follows it and is refused.
		if err := t.coord.cfg.Participants.(ReadSpanValidator).MarkReadSpan(ctx, groupID, prefix, prep.readCut.ReadTS); err != nil {
			return scanPagePrep{}, err
		}
	}
	if len(c.after) > 0 {
		prep.after = c.after
	}
	return prep, nil
}

// finishScanPageLocked validates the returned page, records scan fences/spans,
// advances the cursor, and returns with t.mu held on success.
func (t *InteractiveTxn) finishScanPageLocked(ctx context.Context, prep scanPagePrep, c *ScanCursor, s *ScanScratch, keys [][]byte, next []byte, limit int) (*txnGroupState, error) {
	if len(keys) > limit || next != nil && (len(next) == 0 || bytes.Equal(c.after, next)) {
		return nil, errInvalidPage
	}
	for _, k := range keys {
		if !bytes.HasPrefix(k, prep.prefix) {
			return nil, errInvalidPage
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return nil, err
	}
	if prep.guard {
		if err := t.recordFenceLocked(prep.groupID, prep.fence); err != nil {
			t.mu.Unlock()
			return nil, err
		}
	}
	if t.recordsSpans() {
		// The page covers (after, next]; record it before any of its
		// keys is read so those reads need no per-key record.
		if err := t.recordSpanLocked(prep.groupID, prep.prefix, prep.after, next); err != nil {
			t.mu.Unlock()
			return nil, err
		}
		s.covered = true
	}
	c.remoteDone = next == nil
	c.after = append(c.after[:0], next...)
	if t.ws != nil {
		if idx := t.ws.findGroup(prep.groupID); idx >= 0 {
			return &t.ws.groups[idx], nil
		}
	}
	return nil, nil
}

func (t *InteractiveTxn) ScanPrefixPage(ctx context.Context, groupID uint64, prefix []byte, c *ScanCursor, limit int, s *ScanScratch) ([][]byte, bool, error) {
	defer t.exitOp(t.enterOp())
	if c == nil || s == nil || limit <= 0 {
		return nil, false, errInvalidPage
	}
	clear(s.keys)
	s.keys = s.keys[:0]
	s.keyArena = s.keyArena[:0]
	var remote [][]byte
	var g *txnGroupState
	if !c.remoteDone {
		prep, err := t.beginScanPage(ctx, groupID, prefix, c, s)
		if err != nil {
			return nil, false, err
		}
		var next []byte
		if pager := t.coord.pager; pager != nil {
			remote, next, err = pager.ScanKeyPageInto(ctx, groupID, prefix, prep.after, limit, s)
		} else {
			remote, next, err = ReadKeyPage(ctx, t.coord.cfg.Participants, groupID, prefix, prep.after, limit, s)
		}
		if err != nil {
			return nil, false, err
		}
		g, err = t.finishScanPageLocked(ctx, prep, c, s, remote, next, limit)
		if err != nil {
			return nil, false, err
		}
	} else {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := t.RenewRowLocksIfDue(ctx); err != nil {
			return nil, false, err
		}
		s.paged, s.covered = false, false
		t.mu.Lock()
		if err := t.checkActiveLocked(ctx); err != nil {
			t.mu.Unlock()
			return nil, false, err
		}
		t.touchActivityLocked()
		if t.ws != nil {
			if idx := t.ws.findGroup(groupID); idx >= 0 {
				g = &t.ws.groups[idx]
			}
		}
	}
	defer t.mu.Unlock()
	s.paged, s.pageGroup, s.fence = true, groupID, c.fence
	// The scratch pager can return s.keys itself. Compact only toward
	// the front, then clear stale references before appending staged keys.
	out := s.keys[:0]
	for _, k := range remote {
		if g == nil {
			out = append(out, k)
		} else if _, shadowed := t.ws.stagedVersion(g, k, c.fence); !shadowed {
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
	// A group appends writes in log order, and an undone entry keeps the
	// position that created it, so the first entry created at or after the
	// fence ends the walk: every later one is invisible too.
	stop := min(g.writes.Len(), c.staged+1024)
	for c.staged < stop && len(s.keys) < limit {
		w := g.writes.At(c.staged)
		if !w.active {
			if w.seq >= c.fence {
				c.staged = g.writes.Len()
				break
			}
			c.staged++
			continue
		}
		v, ok := t.ws.fencedVersion(w, c.fence)
		if !ok {
			c.staged = g.writes.Len()
			break
		}
		c.staged++
		k := t.ws.slice(v.key)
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
	id     uint64
	keyOff uint32
	keyLen uint32
}

func (g *memoryGroupStore) scanEntryKey(e scanEntry) []byte {
	end := e.keyOff + e.keyLen
	return g.scanKeyArena[e.keyOff:end:end]
}

func (g *memoryGroupStore) indexKey(key []byte, ks *mvccKeyState) {
	g.keys.Put(key, ks)
	g.scanID++
	off := uint32(len(g.scanKeyArena))
	g.scanKeyArena = append(g.scanKeyArena, key...)
	g.scanIndex = append(g.scanIndex, scanEntry{id: g.scanID, keyOff: off, keyLen: uint32(len(key))})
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
		k := g.scanEntryKey(e)
		if bytes.HasPrefix(k, prefix) {
			start := len(s.keyArena)
			s.keyArena = append(s.keyArena, k...)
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
	lo, hi := 0, len(index)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if index[mid].id <= id {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

package distributedtxn

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// ReadSpan is one scanned key range of a participant group: the keys with
// Prefix whose position in the participant's page order is after After
// and at or before Through. A nil After starts at the first key and a nil
// Through runs past the last, so a finished scan covers keys inserted
// after it began. Bounds are the participant's own page cursors, which
// compare as bytes in page order.
type ReadSpan struct {
	Prefix  []byte
	After   []byte
	Through []byte
}

// ReadSpanSet is one group's merged read spans at commit, with the same
// iteration contract as KeySet. Spans never overlap and never touch.
type ReadSpanSet interface {
	Len() int
	Range(fn func(ReadSpan) error) error
}

// ReadSpanValidator validates scanned ranges at commit, the range form of
// ValidateReads: no key inside a span may hold another transaction's
// intent or a version committed after readTS. A participant that pages
// keys and implements it gets phantom protection. Every key a span covers
// is validated by the span, so the coordinator keeps no per-key record for
// keys a page returned.
type ReadSpanValidator interface {
	// MarkReadSpan runs before each page of a scan at readTS. Afterwards
	// the participant refuses to commit a write into the prefix at or
	// below readTS, which validation, looking only above readTS, would
	// not see. It is the range form of the timestamp cache a point read
	// leaves.
	MarkReadSpan(ctx context.Context, groupID uint64, prefix []byte, readTS hlc.Timestamp) error
	ValidateReadSpans(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, spans ReadSpanSet) error
}

// SingleGroupSpanCommitter is the one-phase commit of a group whose reads
// include spans. Without it, such a group commits in two phases.
type SingleGroupSpanCommitter interface {
	CommitSingleGroupSpans(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, readKeys [][]byte, spans ReadSpanSet, intents []WriteIntent) error
}

// readSpanRec is a workspace span. Its bytes live in the workspace arena,
// which spills with the rest of the read set.
type readSpanRec struct {
	prefix, after, through arenaSpan
	// open bits: 1 when after is unbounded, 2 when through is unbounded.
	open uint8
}

const (
	spanOpenAfter   = 1
	spanOpenThrough = 2
)

func (readSpanRec) recordWidth() int { return 49 }

func (r readSpanRec) encodeRecord(dst []byte) {
	putSpan(dst[0:16], r.prefix)
	putSpan(dst[16:32], r.after)
	putSpan(dst[32:48], r.through)
	dst[48] = r.open
}

func (readSpanRec) decodeRecord(src []byte) readSpanRec {
	return readSpanRec{prefix: getSpan(src[0:16]), after: getSpan(src[16:32]), through: getSpan(src[32:48]), open: src[48]}
}

// spanBound is one side of a span; open means unbounded on that side.
type spanBound struct {
	b    []byte
	open bool
}

// startsBy reports whether a span starting after lo begins at or before
// the end hi of another, so the two overlap or touch.
func (lo spanBound) startsBy(hi spanBound) bool {
	if lo.open || hi.open {
		return true
	}
	return bytes.Compare(lo.b, hi.b) <= 0
}

func minAfter(a, b spanBound) spanBound {
	if a.open || b.open {
		return spanBound{open: true}
	}
	if bytes.Compare(a.b, b.b) <= 0 {
		return a
	}
	return b
}

func maxThrough(a, b spanBound) spanBound {
	if a.open || b.open {
		return spanBound{open: true}
	}
	if bytes.Compare(a.b, b.b) >= 0 {
		return a
	}
	return b
}

func (ws *txnWorkspace) spanAt(g *txnGroupState, i int) (prefix []byte, after, through spanBound) {
	r := g.spans.At(i)
	return ws.slice(r.prefix), spanBound{ws.slice(r.after), r.open&spanOpenAfter != 0},
		spanBound{ws.slice(r.through), r.open&spanOpenThrough != 0}
}

// storeSpan writes span i. A bound equal to prev's keeps its arena bytes,
// so extending a span copies only the bound that moved.
func (ws *txnWorkspace) storeSpan(g *txnGroupState, i int, prev readSpanRec, prefix arenaSpan, after, through spanBound) error {
	r := readSpanRec{prefix: prefix}
	var err error
	switch {
	case after.open:
		r.open |= spanOpenAfter
	case prev.open&spanOpenAfter == 0 && prev.after.length != 0 && bytes.Equal(ws.slice(prev.after), after.b):
		r.after = prev.after
	default:
		if r.after, err = ws.appendBytes(after.b); err != nil {
			return err
		}
	}
	switch {
	case through.open:
		r.open |= spanOpenThrough
	case prev.open&spanOpenThrough == 0 && prev.through.length != 0 && bytes.Equal(ws.slice(prev.through), through.b):
		r.through = prev.through
	default:
		if r.through, err = ws.appendBytes(through.b); err != nil {
			return err
		}
	}
	if i == g.spans.Len() {
		return g.spans.Append(ws, r)
	}
	return g.spans.Set(i, r)
}

// addSpan merges (after, through] of prefix into g's spans. A page that
// continues the last span extends it in place, so a scan of any length
// leaves one span. Merged bounds are copied into the arena, whose growth
// is bounded by the bytes of the cursors the scan returned.
func (ws *txnWorkspace) addSpan(g *txnGroupState, prefix []byte, after, through spanBound) (added bool, err error) {
	if n := g.spans.Len(); n > 0 {
		p, a, th := ws.spanAt(g, g.spanTail)
		if bytes.Equal(p, prefix) && after.startsBy(th) && a.startsBy(through) {
			return false, ws.mergeSpan(g, g.spanTail, prefix, after, through)
		}
		for i := 0; i < n; i++ {
			p, a, th := ws.spanAt(g, i)
			if bytes.Equal(p, prefix) && after.startsBy(th) && a.startsBy(through) {
				return false, ws.mergeSpan(g, i, prefix, after, through)
			}
		}
	}
	ps, err := ws.appendBytes(prefix)
	if err != nil {
		return false, err
	}
	g.spanTail = g.spans.Len()
	return true, ws.storeSpan(g, g.spanTail, readSpanRec{}, ps, after, through)
}

// mergeSpan widens span i to cover (after, through], then folds in every
// other span of the prefix the wider span now reaches.
func (ws *txnWorkspace) mergeSpan(g *txnGroupState, i int, prefix []byte, after, through spanBound) error {
	_, a, th := ws.spanAt(g, i)
	na, nt := minAfter(a, after), maxThrough(th, through)
	if na.open == a.open && bytes.Equal(na.b, a.b) && nt.open == th.open && bytes.Equal(nt.b, th.b) {
		g.spanTail = i
		return nil
	}
	for j := 0; j < g.spans.Len(); j++ {
		if j == i {
			continue
		}
		p, ja, jt := ws.spanAt(g, j)
		if !bytes.Equal(p, prefix) || !ja.startsBy(nt) || !na.startsBy(jt) {
			continue
		}
		na, nt = minAfter(na, ja), maxThrough(nt, jt)
		last := g.spans.Len() - 1
		if j != last {
			if err := g.spans.Set(j, g.spans.At(last)); err != nil {
				return err
			}
		}
		if i == last {
			i = j
		}
		g.spans.Truncate(last)
		j = -1
	}
	g.spanTail = i
	prev := g.spans.At(i)
	return ws.storeSpan(g, i, prev, prev.prefix, na, nt)
}

// groupSpanSet views one workspace group's spans in place.
type groupSpanSet struct {
	ws *txnWorkspace
	g  *txnGroupState
}

func (v groupSpanSet) Len() int { return v.g.spans.Len() }

func (v groupSpanSet) Range(fn func(ReadSpan) error) error {
	for i := 0; i < v.g.spans.Len(); i++ {
		p, a, th := v.ws.spanAt(v.g, i)
		s := ReadSpan{Prefix: p}
		if !a.open {
			s.After = a.b
		}
		if !th.open {
			s.Through = th.b
		}
		if err := fn(s); err != nil {
			return err
		}
	}
	return nil
}

// recordsSpans reports whether the transaction's scans are validated as
// spans: a serializable transaction that can write, over a participant
// that validates spans.
func (t *InteractiveTxn) recordsSpans() bool {
	if t.readOnly || t.isolation != IsolationSerializable {
		return false
	}
	return t.coord.spans
}

// CanValidateSpans reports whether p validates read spans. An adapter
// that forwards to another store reports that store's capability through
// SupportsReadSpans.
func CanValidateSpans(p ParticipantStore) bool {
	if _, ok := p.(ReadSpanValidator); !ok {
		return false
	}
	if provider, ok := p.(interface{ SupportsReadSpans() bool }); ok {
		return provider.SupportsReadSpans()
	}
	return true
}

// recordSpanLocked records the page (after, through] of a prefix scan. A
// new span counts as one read, which also stops a later uncertainty
// restart from moving the read timestamp under the scanned range.
func (t *InteractiveTxn) recordSpanLocked(groupID uint64, prefix, after, through []byte) error {
	if limit := t.coord.cfg.MaxGroups; limit > 0 && !t.hasGroupLocked(groupID) && t.groupCountLocked() >= limit {
		return ErrTxnLimitExceeded
	}
	ws := t.ensureWorkspaceLocked()
	g := &ws.groups[ws.getOrCreateGroup(groupID)]
	added, err := ws.addSpan(g, prefix, spanBound{after, after == nil}, spanBound{through, through == nil})
	if err != nil {
		return err
	}
	if added {
		if t.overKeyLimitLocked() {
			return ErrTxnLimitExceeded
		}
		t.readKeys++
	}
	return nil
}

func (ws *txnWorkspace) groupSpanCount(groupID uint64) int {
	if ws == nil {
		return 0
	}
	if g := ws.group(groupID); g != nil {
		return g.spans.Len()
	}
	return 0
}

// memoryScanToken is the memory participant's page cursor: the last
// examined insertion ID and the scan's fixed upper ID, big-endian so
// cursors compare as bytes in page order.
func memoryScanToken(dst []byte, last, upper uint64) []byte {
	binary.BigEndian.PutUint64(dst[:8], last)
	binary.BigEndian.PutUint64(dst[8:16], upper)
	return dst[:16]
}

// MarkReadSpan implements ReadSpanValidator with the group's absent-key
// read timestamp, the mark a point read of a missing key leaves: no new
// key commits at or below readTS. Existing keys of the page get their own
// mark when the page is read.
func (s *MemoryParticipantStore) MarkReadSpan(ctx context.Context, groupID uint64, prefix []byte, readTS hlc.Timestamp) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := s.getOrCreateGroup(groupID)
	g.mu.RLock()
	needUpdate := g.absentReadTS.Less(readTS)
	g.mu.RUnlock()
	if !needUpdate {
		return nil
	}
	g.mu.Lock()
	if g.absentReadTS.Less(readTS) {
		g.absentReadTS = readTS
	}
	g.mu.Unlock()
	return nil
}

// ValidateReadSpans implements ReadSpanValidator. A span covers the
// prefix's keys by insertion ID; a finished scan's open end also covers
// keys inserted after it, which are exactly the phantoms.
func (s *MemoryParticipantStore) ValidateReadSpans(ctx context.Context, groupID uint64, txnID uint64, readTS hlc.Timestamp, commitTS hlc.Timestamp, spans ReadSpanSet) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g := s.getGroup(groupID)
	if g == nil || spans.Len() == 0 {
		return nil
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	return spans.Range(func(sp ReadSpan) error {
		return g.validateSpanLocked(groupID, txnID, readTS, sp)
	})
}

func hasBytesPrefix(s string, prefix []byte) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == string(prefix)
}

func (g *memoryGroupStore) validateSpanLocked(groupID, txnID uint64, readTS hlc.Timestamp, sp ReadSpan) error {
	if sp.After != nil && len(sp.After) != 16 || sp.Through != nil && len(sp.Through) != 16 {
		return errInvalidPage
	}
	var after, through uint64
	if sp.After != nil {
		after = binary.BigEndian.Uint64(sp.After)
	}
	through = ^uint64(0)
	if sp.Through != nil {
		through = binary.BigEndian.Uint64(sp.Through)
	}
	idx := 0
	if sp.After != nil {
		idx = searchScanIndex(g.scanIndex, after)
	}
	for ; idx < len(g.scanIndex); idx++ {
		e := g.scanIndex[idx]
		if e.id > through {
			break
		}
		k := g.scanEntryKey(e)
		if !bytes.HasPrefix(k, sp.Prefix) {
			continue
		}
		ks, _ := g.keys.Get(k)
		if ks == nil {
			continue
		}
		if ks.activeIntentTxn != 0 && ks.activeIntentTxn != txnID {
			return &SerializationFailureError{GroupID: groupID, Key: bytes.Clone(k), ConflictTxnID: ks.activeIntentTxn, ConflictTS: ks.activeIntentTS}
		}
		if readTS.Less(ks.latestCommitted) {
			return &SerializationFailureError{GroupID: groupID, Key: bytes.Clone(k), ConflictTS: ks.latestCommitted}
		}
	}
	return nil
}

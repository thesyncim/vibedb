package distributedtxn

import (
	"bytes"
	"context"
	"errors"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// ErrColumnPageFallback asks ScanColumnPage to fall back to the established
// ScanPrefixPage + ReadBatchInto path for the current page (for example when
// local MVCC history overrides a key in the page range).
var ErrColumnPageFallback = errors.New("distributedtxn: column page requires key+batch fallback")

// ParticipantColumnPager returns one ordered page of primary keys together
// with the requested live columns in a single read round trip. Implementations
// write into dst's reusable slices and leave dst.NeedsRead[i] true for any row
// whose visibility must be resolved through ReadBatchInto. Returning
// ErrColumnPageFallback leaves the cursor unchanged so the caller falls back
// cleanly to ScanPrefixPage + ReadBatchInto.
type ParticipantColumnPager interface {
	ScanColumnPageInto(
		ctx context.Context,
		groupID uint64,
		prefix, after []byte,
		columns []string,
		cut hlc.ReadCut,
		readerTxnID uint64,
		limit int,
		dst *ColumnPage,
	) (next []byte, err error)
}

// ColumnPage holds the reusable caller-owned state of one paged column scan.
// Key slices borrow KeyArena and expire on the next ScanColumnPage call.
type ColumnPage struct {
	Keys         [][]byte
	KeyArena     []byte
	Skip         []bool
	NeedsRead    []bool
	FallbackKeys [][]byte
	RowCount     int
	// Payload holds the participant's reusable typed-column response state.
	Payload any
}

// Reset clears per-page state while keeping slice capacities for zero-alloc reuse.
func (p *ColumnPage) Reset() {
	clear(p.Keys)
	clear(p.FallbackKeys)
	p.Keys = p.Keys[:0]
	p.KeyArena = p.KeyArena[:0]
	p.Skip = p.Skip[:0]
	p.NeedsRead = p.NeedsRead[:0]
	p.FallbackKeys = p.FallbackKeys[:0]
	p.RowCount = 0
}

// Release drops oversized backing buffers and borrowed references.
func (p *ColumnPage) Release() {
	if cap(p.Keys) > 1024 || cap(p.KeyArena) > 64<<10 {
		p.Keys = nil
		p.KeyArena = nil
		p.Skip = nil
		p.NeedsRead = nil
		p.FallbackKeys = nil
	} else {
		p.Reset()
	}
	p.RowCount = 0
	p.Payload = nil
}

// SupportsColumnPages reports whether the transaction's participant supports
// single-round-trip paged column scans.
func (t *InteractiveTxn) SupportsColumnPages() bool {
	return t.coord.colPager != nil
}

// ScanColumnPage reads one ordered page of live projected columns together
// with their primary keys. It reports handled=false (leaving c untouched) when
// the participant does not implement ParticipantColumnPager, when remote rows
// are exhausted (so staged writes drain via ScanPrefixPage + ReadBatchInto),
// or when the participant requests ErrColumnPageFallback.
//
// When handled=true, rows with page.Skip[i] are shadowed by staged writes and
// must be omitted; rows with page.NeedsRead[i] correspond in order to
// page.FallbackKeys and must be resolved via ReadBatchInto.
func (t *InteractiveTxn) ScanColumnPage(
	ctx context.Context,
	groupID uint64,
	prefix []byte,
	columns []string,
	c *ScanCursor,
	limit int,
	page *ColumnPage,
	s *ScanScratch,
) (handled, done bool, err error) {
	colPager := t.coord.colPager
	if colPager == nil || len(columns) == 0 || c == nil || page == nil || s == nil || limit <= 0 {
		return false, false, nil
	}
	if c.remoteDone {
		return false, false, nil
	}
	defer t.exitOp(t.enterOp())
	if err := ctx.Err(); err != nil {
		return true, false, err
	}
	if err := t.RenewRowLocksIfDue(ctx); err != nil {
		return true, false, err
	}
	page.Reset()
	s.paged, s.covered = false, false

	t.mu.Lock()
	if err := t.checkActiveLocked(ctx); err != nil {
		t.mu.Unlock()
		return true, false, err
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
				return true, false, errScanFenceRolledBack
			}
		}
		c.cuts = len(t.ws.logCuts)
	}
	t.touchActivityLocked()
	p := t.coord.cfg.Participants
	spans, readTS, readCut, txnID := t.recordsSpans(), t.readCut.ReadTS, t.readCut, t.id
	guard := t.needsScanFenceLocked(groupID)
	t.mu.Unlock()

	var fence ScanFence
	if guard {
		var e error
		fence, e = t.coord.scanValidator.CaptureScanFence(ctx, groupID)
		if e != nil {
			return true, false, e
		}
	}
	if spans {
		if err := p.(ReadSpanValidator).MarkReadSpan(ctx, groupID, prefix, readTS); err != nil {
			return true, false, err
		}
	}
	after := c.after
	if len(after) == 0 {
		after = nil
	}
	next, err := colPager.ScanColumnPageInto(ctx, groupID, prefix, after, columns, readCut, txnID, limit, page)
	if err != nil {
		if errors.Is(err, ErrColumnPageFallback) {
			page.Reset()
			return false, false, nil
		}
		return true, false, err
	}
	if len(page.Keys) > limit || len(page.Keys) != page.RowCount ||
		len(page.Skip) != page.RowCount || len(page.NeedsRead) != page.RowCount ||
		next != nil && (len(next) == 0 || bytes.Equal(c.after, next)) {
		return true, false, errInvalidPage
	}
	for _, k := range page.Keys {
		if !bytes.HasPrefix(k, prefix) {
			return true, false, errInvalidPage
		}
	}
	if err := ctx.Err(); err != nil {
		return true, false, err
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkActiveLocked(ctx); err != nil {
		return true, false, err
	}
	if guard {
		if err := t.recordFenceLocked(groupID, fence); err != nil {
			return true, false, err
		}
	}
	if t.recordsSpans() {
		var lo []byte
		if len(c.after) > 0 {
			lo = c.after
		}
		if err := t.recordSpanLocked(groupID, prefix, lo, next); err != nil {
			return true, false, err
		}
		s.covered = true
	}
	c.remoteDone = next == nil
	c.after = append(c.after[:0], next...)

	var g *txnGroupState
	if t.ws != nil {
		if idx := t.ws.findGroup(groupID); idx >= 0 {
			g = &t.ws.groups[idx]
		}
	}
	for i, k := range page.Keys {
		if g != nil {
			if _, shadowed := t.ws.stagedVersion(g, k, c.fence); shadowed {
				page.Skip[i] = true
				continue
			}
		}
		if page.NeedsRead[i] {
			page.FallbackKeys = append(page.FallbackKeys, k)
		}
	}
	return true, c.remoteDone && g == nil, nil
}

package durable

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/pkg/storeio"
)

// pinDurableReadWindow returns a retained read-only mmap window covering the
// current durable prefix together with the highest durable generation whose
// pages are guaranteed immutable and synced on disk. Returns (nil, 0) when
// direct mmap reading is unavailable (synthetic/mock tables, direct-write
// mode, unsupported platforms, closed table, or no durable state yet); callers
// then fall back transparently to PageCache.
//
// Callers must call win.Release() when done if win != nil.
func (c *Table) pinDurableReadWindow() (*storeio.MmapReadWindow, uint64) {
	if c == nil || c.file == nil || c.directWrite {
		return nil, 0
	}
	durable := c.durableState.Load()
	if durable == nil || durable.fileEnd == 0 || durable.root.Generation == 0 {
		return nil, 0
	}
	needEnd := durable.fileEnd
	durableGen := durable.root.Generation

	c.readMapMu.RLock()
	if !c.readMapClosed {
		if cur := c.readMap.Load(); cur != nil && cur.FileEnd() >= needEnd {
			if retained := cur.Retain(); retained != nil {
				c.readMapMu.RUnlock()
				return retained, durableGen
			}
		}
	}
	c.readMapMu.RUnlock()

	c.readMapMu.Lock()
	defer c.readMapMu.Unlock()
	if c.readMapClosed {
		return nil, 0
	}
	durable = c.durableState.Load()
	if durable == nil || durable.fileEnd == 0 || durable.root.Generation == 0 {
		return nil, 0
	}
	needEnd = durable.fileEnd
	durableGen = durable.root.Generation
	if cur := c.readMap.Load(); cur != nil && cur.FileEnd() >= needEnd {
		if retained := cur.Retain(); retained != nil {
			return retained, durableGen
		}
	}
	next, err := storeio.OpenMmapReadWindow(c.file, needEnd)
	if err != nil || next == nil {
		// Fall back to an existing smaller window if available (pages past its
		// FileEnd fall back per-page to PageCache), otherwise PageCache only.
		if cur := c.readMap.Load(); cur != nil {
			if retained := cur.Retain(); retained != nil {
				return retained, durableGen
			}
		}
		return nil, 0
	}
	retained := next.Retain()
	if old := c.readMap.Swap(next); old != nil {
		old.Release()
	}
	return retained, durableGen
}

// closeReadWindow prevents new mmap mappings and drops the table's base
// reference. Active scans that already retained a window finish cleanly and
// unmap it on their final Release.
func (c *Table) closeReadWindow() {
	if c == nil {
		return
	}
	c.readMapMu.Lock()
	c.readMapClosed = true
	old := c.readMap.Swap(nil)
	c.readMapMu.Unlock()
	if old != nil {
		old.Release()
	}
}

// sliceDurableMmapPage returns a zero-copy slice for ref iff it refers to an
// immutable durable page strictly within win.FileEnd() and aligned to the
// table's page geometry. Any dirty page (ref.Generation > durableGen) or page
// outside the mapped prefix returns (nil, false) so the caller falls back to
// PageCache.
func (c *Table) sliceDurableMmapPage(
	win *storeio.MmapReadWindow,
	durableGen uint64,
	ref storeio.PageRef,
) ([]byte, bool) {
	if win == nil || ref.Length == 0 || ref.Generation == 0 || ref.Generation > durableGen {
		return nil, false
	}
	pageSize := uint64(c.options.PageSize)
	maxPageSize := uint64(c.options.MaxPageSize)
	length := uint64(ref.Length)
	if pageSize == 0 || length < pageSize || length > maxPageSize ||
		length&(pageSize-1) != 0 || ref.Offset&(pageSize-1) != 0 ||
		ref.LogicalID == 0 || ref.Offset > uint64(math.MaxInt64)-length {
		return nil, false
	}
	return win.Slice(ref.Offset, ref.Length)
}

// openMmapPageHeader verifies CRC32C, framing, and identity against ref
// without running payload-specific validators (so overflow callers can verify
// framing and decompress in a single pass via PeekAdmittedCachedOverflowPage).
func (c *Table) openMmapPageHeader(rawPage []byte, ref storeio.PageRef) (storeio.PageHeader, []byte, error) {
	header, payload, err := storeio.OpenPage(rawPage)
	if err != nil {
		return storeio.PageHeader{}, nil, err
	}
	if header.StoreID != c.storeID || header.LogicalID != ref.LogicalID ||
		header.Generation != ref.Generation || header.PageSize != ref.Length ||
		header.Kind != ref.Kind {
		return storeio.PageHeader{}, nil, fmt.Errorf("%w: page identity does not match reference", storeio.ErrPageCacheReference)
	}
	return header, payload, nil
}

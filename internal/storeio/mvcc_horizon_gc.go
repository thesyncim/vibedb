package storeio

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
)

// VMH1 identifies the per-table inline MVCC horizon and version-folding engine.
// All reclamation executes 100% inline on the writer path with zero background
// goroutines and zero global xmin pins.
const (
	VMH1Magic        = "VMH1"
	VMH1Version      = uint16(1)
	HorizonMaxSlots  = 64
	horizonSlotMask  = HorizonMaxSlots - 1
	horizonCacheLine = 64
)

var (
	// ErrInvalidHorizonTS reports a zero snapshot timestamp passed to Acquire.
	ErrInvalidHorizonTS = errors.New("storeio: horizon timestamp must be >= 1")
	// ErrInvalidVersionTS reports a zero commit timestamp passed to AppendAndFold.
	ErrInvalidVersionTS = errors.New("storeio: version timestamp must be >= 1")
	// ErrNonMonotonicTS reports an out-of-order version append timestamp.
	ErrNonMonotonicTS = errors.New("storeio: version timestamp must strictly increase")
)

// horizonSlot holds one reader's pinned snapshot timestamp isolated onto its
// own 64-byte cache line to avoid false sharing under concurrent readers.
// Value 0 indicates an inactive slot.
type horizonSlot struct {
	ts atomic.Uint64
	_  [horizonCacheLine - 8]byte
}

// HorizonToken represents one active reader pin obtained from TableHorizon.Acquire.
// It must be released via TableHorizon.Release exactly once.
type HorizonToken struct {
	slotIdx  int32 // >= 0 for inline cache-line slot; -1 for overflow list entry
	readTS   uint64
	overflow uint64 // unique ID when slotIdx == -1
	released bool
}

// ReadTS returns the pinned snapshot timestamp for this token.
func (t HorizonToken) ReadTS() uint64 { return t.readTS }

type overflowPin struct {
	id uint64
	ts uint64
}

// TableHorizon tracks active MVCC reader snapshot timestamps for a single table
// independently of every other table, ensuring a long-running analytical scan
// on one table never pins bloat on hot OLTP tables.
//
// Thread-safety: All methods are safe for concurrent use. The common path
// (<= HorizonMaxSlots concurrent readers) is completely lock-free and executes
// with 0 B/op, 0 allocs/op warm.
type TableHorizon struct {
	tableID       uint64
	slots         [HorizonMaxSlots]horizonSlot
	cursor        atomic.Uint64
	overflowCount atomic.Int64
	overflowSeq   atomic.Uint64
	overflowMu    sync.Mutex
	overflow      []overflowPin
}

// NewTableHorizon constructs an isolated reader horizon table for tableID.
func NewTableHorizon(tableID uint64) *TableHorizon {
	return &TableHorizon{tableID: tableID}
}

// TableID returns the table identifier owned by this horizon tracker.
func (h *TableHorizon) TableID() uint64 { return h.tableID }

// Acquire pins readTS for this table until the caller invokes Release(tok).
// Lock-free and zero-alloc whenever a cache-line slot is available.
//
// Linearizability invariant: callers must invoke Acquire(readTS) before
// reading any version chain, and writers assign commit timestamps strictly
// greater than any snapshot timestamp that may subsequently be acquired.
func (h *TableHorizon) Acquire(readTS uint64) (HorizonToken, error) {
	if readTS == 0 {
		return HorizonToken{}, ErrInvalidHorizonTS
	}
	start := h.cursor.Add(1) - 1
	for i := range uint64(HorizonMaxSlots) {
		idx := int((start + i) & horizonSlotMask)
		if h.slots[idx].ts.Load() == 0 && h.slots[idx].ts.CompareAndSwap(0, readTS) {
			return HorizonToken{slotIdx: int32(idx), readTS: readTS}, nil
		}
	}
	// Rare overflow fallback (> HorizonMaxSlots concurrent readers on one table).
	id := h.overflowSeq.Add(1)
	h.overflowMu.Lock()
	h.overflow = append(h.overflow, overflowPin{id: id, ts: readTS})
	h.overflowCount.Add(1)
	h.overflowMu.Unlock()
	return HorizonToken{slotIdx: -1, readTS: readTS, overflow: id}, nil
}

// Release unpins a previously acquired HorizonToken. Releasing an already
// released token is a safe no-op.
func (h *TableHorizon) Release(tok *HorizonToken) {
	if tok == nil || tok.released || tok.readTS == 0 {
		return
	}
	tok.released = true
	if tok.slotIdx >= 0 {
		h.slots[tok.slotIdx].ts.Store(0)
		return
	}
	h.overflowMu.Lock()
	for i := range h.overflow {
		if h.overflow[i].id == tok.overflow {
			last := len(h.overflow) - 1
			h.overflow[i] = h.overflow[last]
			h.overflow = h.overflow[:last]
			h.overflowCount.Add(-1)
			break
		}
	}
	h.overflowMu.Unlock()
}

// SnapshotHorizons collects all active reader snapshot timestamps for this
// table into dst[:0], sorted strictly ascending and deduplicated. Achieves
// 0 B/op, 0 allocs/op warm when dst has sufficient capacity.
func (h *TableHorizon) SnapshotHorizons(dst []uint64) []uint64 {
	out := dst[:0]
	for i := range HorizonMaxSlots {
		if ts := h.slots[i].ts.Load(); ts != 0 {
			out = append(out, ts)
		}
	}
	if h.overflowCount.Load() > 0 {
		h.overflowMu.Lock()
		for _, p := range h.overflow {
			out = append(out, p.ts)
		}
		h.overflowMu.Unlock()
	}
	if len(out) <= 1 {
		return out
	}
	if len(out) <= 16 {
		// Insertion sort avoids call overhead for typical small reader counts.
		for i := 1; i < len(out); i++ {
			v := out[i]
			j := i - 1
			for j >= 0 && out[j] > v {
				out[j+1] = out[j]
				j--
			}
			out[j+1] = v
		}
	} else {
		slices.Sort(out)
	}
	// Deduplicate in place.
	w := 1
	for i := 1; i < len(out); i++ {
		if out[i] != out[w-1] {
			out[w] = out[i]
			w++
		}
	}
	return out[:w]
}

// ActiveReaders returns an instantaneous count of active reader pins on this table.
func (h *TableHorizon) ActiveReaders() int {
	n := 0
	for i := range HorizonMaxSlots {
		if h.slots[i].ts.Load() != 0 {
			n++
		}
	}
	return n + int(h.overflowCount.Load())
}

// HorizonRegistry maps independent table IDs to isolated TableHorizon trackers.
// Thread-safety: Safe for concurrent use across all tables.
type HorizonRegistry struct {
	tables sync.Map // map[uint64]*TableHorizon
}

// Table returns the isolated TableHorizon for tableID, creating it on first use.
func (r *HorizonRegistry) Table(tableID uint64) *TableHorizon {
	if v, ok := r.tables.Load(tableID); ok {
		return v.(*TableHorizon)
	}
	created := NewTableHorizon(tableID)
	actual, _ := r.tables.LoadOrStore(tableID, created)
	return actual.(*TableHorizon)
}

// MVCCVersion stores one committed row version in a pointer-free (noscan)
// ascending timestamp chain.
type MVCCVersion struct {
	TS      uint64 // commit timestamp >= 1
	Value   int64  // inline scalar payload or arena record offset
	Deleted bool   // true marks a delete tombstone
}

// MVCCFoldStats reports cumulative inline version-folding metrics for a chain.
type MVCCFoldStats struct {
	Writes        uint64
	VersionsFolds uint64
	InPlaceWrites uint64
}

// MVCCVersionChain stores a single row's committed versions ordered strictly
// ascending by TS, folding unreachable intermediate versions inline on every
// write using only that table's active reader horizons.
//
// Invariant: After AppendAndFold returns, the number of retained versions is
// guaranteed to be <= len(distinctActiveHorizons) + 1 <= ActiveReaders + 1.
//
// Thread-safety: Safe for concurrent readers and writers via an embedded RWMutex.
// Hot warm paths execute with 0 B/op, 0 allocs/op.
type MVCCVersionChain struct {
	mu       sync.RWMutex
	versions []MVCCVersion
	stats    MVCCFoldStats
}

// AppendAndFold appends a new committed version (ts, value, deleted) and
// immediately folds/overwrites any intermediate versions strictly between
// consecutive active reader horizons of th.
//
// Caller supplies horizonBuf for 0 B/op, 0 allocs/op warm execution and receives
// the possibly grown slice back.
func (c *MVCCVersionChain) AppendAndFold(
	th *TableHorizon,
	ts uint64,
	value int64,
	deleted bool,
	horizonBuf []uint64,
) ([]uint64, error) {
	if ts == 0 {
		return horizonBuf, ErrInvalidVersionTS
	}
	horizons := horizonBuf[:0]
	if th != nil {
		horizons = th.SnapshotHorizons(horizons)
	}
	next := MVCCVersion{TS: ts, Value: value, Deleted: deleted}

	c.mu.Lock()
	defer c.mu.Unlock()
	m := len(c.versions)
	if m > 0 && ts <= c.versions[m-1].TS {
		return horizons, ErrNonMonotonicTS
	}
	c.stats.Writes++

	// Fast path 1: zero active readers -> keep only the newest version (or empty if tombstone).
	if len(horizons) == 0 {
		if m > 0 {
			c.stats.VersionsFolds += uint64(m)
			c.stats.InPlaceWrites++
		}
		if deleted {
			c.versions = c.versions[:0]
			return horizons, nil
		}
		if cap(c.versions) == 0 {
			c.versions = make([]MVCCVersion, 1)
		} else {
			c.versions = c.versions[:1]
		}
		c.versions[0] = next
		return horizons, nil
	}

	// Fast path 2: single pinned reader and 2 versions [pinned, head] where
	// head is strictly newer than the reader horizon -> overwrite head in place.
	if m == 2 && len(horizons) == 1 && c.versions[0].TS <= horizons[0] && c.versions[1].TS > horizons[0] {
		c.versions[1] = next
		c.stats.VersionsFolds++
		c.stats.InPlaceWrites++
		return horizons, nil
	}

	// Fast path 3: single active reader and 1 version strictly newer than
	// horizon -> overwrite in place (reader already sees "not present").
	if m == 1 && len(horizons) == 1 && c.versions[0].TS > horizons[0] {
		c.versions[0] = next
		c.stats.VersionsFolds++
		c.stats.InPlaceWrites++
		return horizons, nil
	}

	// General exact inline fold: retain only the newest version visible to each
	// distinct active horizon h_j plus the new head version (next).
	c.versions = append(c.versions, next)
	before := len(c.versions)
	w := 0
	lastIdx := before - 1
	// For each version i < lastIdx, keep it iff it is the greatest version with
	// TS <= some horizon h_j (i.e., the next version has TS > h_j).
	hi := 0
	for i := range lastIdx {
		vTS := c.versions[i].TS
		nextTS := c.versions[i+1].TS
		for hi < len(horizons) && horizons[hi] < vTS {
			hi++
		}
		if hi < len(horizons) && horizons[hi] < nextTS {
			// Skip leading tombstone: visible tombstone is identical to absent row.
			if w == 0 && c.versions[i].Deleted {
				continue
			}
			c.versions[w] = c.versions[i]
			w++
			for hi < len(horizons) && horizons[hi] < nextTS {
				hi++
			}
		}
	}
	// Always keep head (unless it is a tombstone and no earlier version is retained).
	if w == 0 && next.Deleted {
		c.versions = c.versions[:0]
	} else {
		c.versions[w] = next
		c.versions = c.versions[:w+1]
	}
	if dropped := before - len(c.versions); dropped > 0 {
		c.stats.VersionsFolds += uint64(dropped)
	}
	return horizons, nil
}

// ReadAt returns the exact version visible to snapshot timestamp readTS and
// whether a live (non-deleted) row exists at that snapshot.
func (c *MVCCVersionChain) ReadAt(readTS uint64) (MVCCVersion, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	// Binary search for the last version with TS <= readTS.
	lo, hi := 0, len(c.versions)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if c.versions[mid].TS <= readTS {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return MVCCVersion{}, false
	}
	v := c.versions[lo-1]
	if v.Deleted {
		return v, false
	}
	return v, true
}

// Len returns the number of currently retained versions in the chain.
func (c *MVCCVersionChain) Len() int {
	c.mu.RLock()
	n := len(c.versions)
	c.mu.RUnlock()
	return n
}

// Stats returns a snapshot of cumulative inline folding counters.
func (c *MVCCVersionChain) Stats() MVCCFoldStats {
	c.mu.RLock()
	s := c.stats
	c.mu.RUnlock()
	return s
}

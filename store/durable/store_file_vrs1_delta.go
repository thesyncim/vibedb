package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"sort"
	"strconv"
	"sync"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// VRS1MaxDeltaRows caps the number of distinct mutated keys tracked in an
// in-memory VRS1DeltaOverlay before reads fall back to rebuilding the base
// TableVRS1Index from a fresh snapshot.
const VRS1MaxDeltaRows = 2048

// VRS1PatchStatus classifies how a VRS1DeltaOverlay supersedes a base row.
type VRS1PatchStatus uint8

const (
	VRS1PatchNone VRS1PatchStatus = iota
	VRS1PatchUpdated
	VRS1PatchDeleted
)

type vrs1BaseKeyKind uint8

const (
	vrs1KeyUnknown vrs1BaseKeyKind = iota
	vrs1KeyInt64BE
	vrs1KeyOrderedInt64
	vrs1KeyInt64Decimal
)

const (
	vrs1KeyBitBE      uint8 = 1 << 0
	vrs1KeyBitOrdered uint8 = 1 << 1
	vrs1KeyBitDecimal uint8 = 1 << 2
)

type vrs1KeyTracker struct {
	possible uint8
	seen     bool
	tmp      [32]byte
}

func (kt *vrs1KeyTracker) reset() {
	kt.possible = vrs1KeyBitBE | vrs1KeyBitOrdered | vrs1KeyBitDecimal
	kt.seen = false
}

func (kt *vrs1KeyTracker) observe(key []byte, pk int64) {
	if kt.possible == 0 {
		return
	}
	kt.seen = true
	if (kt.possible & vrs1KeyBitBE) != 0 {
		if len(key) != 8 || int64(binary.BigEndian.Uint64(key)^0x8000000000000000) != pk {
			kt.possible &^= vrs1KeyBitBE
		}
	}
	if (kt.possible & vrs1KeyBitOrdered) != 0 {
		enc := orderedkey.AppendInt64Ascending(kt.tmp[:0], pk)
		if !bytes.Equal(key, enc) {
			kt.possible &^= vrs1KeyBitOrdered
		}
	}
	if (kt.possible & vrs1KeyBitDecimal) != 0 {
		enc := strconv.AppendInt(kt.tmp[:0], pk, 10)
		if !bytes.Equal(key, enc) {
			kt.possible &^= vrs1KeyBitDecimal
		}
	}
}

func (kt *vrs1KeyTracker) result() vrs1BaseKeyKind {
	if !kt.seen || kt.possible == 0 {
		return vrs1KeyUnknown
	}
	switch {
	case (kt.possible & vrs1KeyBitOrdered) != 0:
		return vrs1KeyOrderedInt64
	case (kt.possible & vrs1KeyBitBE) != 0:
		return vrs1KeyInt64BE
	case (kt.possible & vrs1KeyBitDecimal) != 0:
		return vrs1KeyInt64Decimal
	default:
		return vrs1KeyUnknown
	}
}

func decodeVRS1BaseKey(kind vrs1BaseKeyKind, key []byte) (int64, bool) {
	switch kind {
	case vrs1KeyInt64BE:
		if len(key) != 8 {
			return 0, false
		}
		return int64(binary.BigEndian.Uint64(key) ^ 0x8000000000000000), true
	case vrs1KeyOrderedInt64:
		var scratch [32]byte
		comp, out, next, err := orderedkey.DecodeComponent(scratch[:0], key, 0)
		if err != nil || next != len(key) || comp.Descending || comp.Kind != orderedkey.KindNumber {
			return 0, false
		}
		v, err := strconv.ParseInt(string(out[comp.PayloadStart:comp.PayloadEnd]), 10, 64)
		if err != nil {
			return 0, false
		}
		// Fail closed unless re-encoding reproduces key byte-for-byte.
		if !bytes.Equal(key, orderedkey.AppendInt64Ascending(scratch[:0], v)) {
			return 0, false
		}
		return v, true
	case vrs1KeyInt64Decimal:
		if len(key) == 0 || len(key) > 20 {
			return 0, false
		}
		v, err := strconv.ParseInt(string(key), 10, 64)
		if err != nil {
			return 0, false
		}
		var scratch [24]byte
		if !bytes.Equal(key, strconv.AppendInt(scratch[:0], v, 10)) {
			return 0, false
		}
		return v, true
	default:
		return 0, false
	}
}

// VRS1DeltaOverlay is an immutable, MVCC-exact typed column patch layer on top
// of a snapshot-pinned TableVRS1Index representing pending writes stored in
// Table.primaryUnifiedOverlay up to Generation.
//
// Once published onto TableVRS1Index.delta, every slice inside VRS1DeltaOverlay
// is strictly read-only and safe for lock-free concurrent readers.
type VRS1DeltaOverlay struct {
	BaseIdentity      SnapshotIdentity
	Generation        uint64
	RowCount          int // live patched + inserted rows in column arrays
	EffectiveRowCount int // base.RowCount - len(DeletedBase) + len(InsertedIdx)
	PKCol             int

	PKVals  []int64 // PK value for delta row [0..RowCount)
	BaseRow []int32 // base row index in TableVRS1Index, or -1 for inserts

	DeletedBase []int32 // sorted ascending base rows deleted in overlay
	PatchedBase []int32 // sorted ascending base rows updated in overlay
	PatchedIdx  []int32 // parallel to PatchedBase -> index into delta cols

	InsertedIdx   []int32 // indices into delta cols where BaseRow[i] == -1
	InsertedPKs   []int64 // sorted ascending PKs for inserted rows
	InsertedPKIdx []int32 // parallel to InsertedPKs -> index into delta cols

	Ints      [][]int64
	Floats    [][]float64
	Bools     [][]bool
	Texts     [][][]byte
	Nulls     [][]byte
	textArena []byte

	// Negative-cache sentinels stored on TableVRS1Index.delta so failed or
	// superseded cuts fail fast in ~1 ns with zero allocations instead of
	// repeatedly scanning and allocating overlay maps across reactor shards.
	failed    bool
	permanent bool
}

var vrs1DeltaBuildLocks [32]sync.Mutex

func vrs1DeltaLockShard(id SnapshotIdentity) int {
	h := id.Generation ^ id.FileEnd ^ id.PrimaryRoot.Offset ^ id.PrimaryRoot.LogicalID
	h ^= uint64(id.StoreID[0])<<8 | uint64(id.StoreID[1])
	return int((h ^ (h >> 16)) & uint64(len(vrs1DeltaBuildLocks)-1))
}

func publishVRS1DeltaFailed(idx *TableVRS1Index, gen uint64, permanent bool) {
	sentinel := &VRS1DeltaOverlay{
		BaseIdentity: idx.Identity,
		Generation:   gen,
		failed:       true,
		permanent:    permanent,
	}
	for {
		cur := idx.delta.Load()
		if cur != nil && cur.BaseIdentity == idx.Identity {
			if cur.permanent {
				return
			}
			if cur.failed && cur.Generation >= gen && !permanent {
				return
			}
			if !cur.failed && cur.Generation > gen && !permanent {
				return
			}
		}
		if idx.delta.CompareAndSwap(cur, sentinel) {
			return
		}
	}
}

// IsNull reports whether column col at delta row r is NULL.
func (d *VRS1DeltaOverlay) IsNull(col, r int) bool {
	if d == nil || col < 0 || col >= len(d.Nulls) {
		return true
	}
	bm := d.Nulls[col]
	return len(bm) != 0 && (bm[r>>3]&(1<<(uint(r)&7))) != 0
}

// LookupBasePatch reports whether baseRow in the base TableVRS1Index was
// updated or deleted by d. If status is VRS1PatchUpdated, deltaIdx indexes into
// d's typed column arrays.
func (d *VRS1DeltaOverlay) LookupBasePatch(baseRow int) (deltaIdx int, status VRS1PatchStatus) {
	if d == nil || (len(d.DeletedBase) == 0 && len(d.PatchedBase) == 0) {
		return -1, VRS1PatchNone
	}
	target := int32(baseRow)
	if len(d.PatchedBase) != 0 {
		pos := sort.Search(len(d.PatchedBase), func(i int) bool { return d.PatchedBase[i] >= target })
		if pos < len(d.PatchedBase) && d.PatchedBase[pos] == target {
			return int(d.PatchedIdx[pos]), VRS1PatchUpdated
		}
	}
	if len(d.DeletedBase) != 0 {
		pos := sort.Search(len(d.DeletedBase), func(i int) bool { return d.DeletedBase[i] >= target })
		if pos < len(d.DeletedBase) && d.DeletedBase[pos] == target {
			return -1, VRS1PatchDeleted
		}
	}
	return -1, VRS1PatchNone
}

// LookupInsertPK looks up target among newly inserted rows in d.
func (d *VRS1DeltaOverlay) LookupInsertPK(target int64) (deltaIdx int, ok bool) {
	if d == nil || len(d.InsertedPKs) == 0 {
		return -1, false
	}
	pos := sort.Search(len(d.InsertedPKs), func(i int) bool { return d.InsertedPKs[i] >= target })
	if pos < len(d.InsertedPKs) && d.InsertedPKs[pos] == target {
		return int(d.InsertedPKIdx[pos]), true
	}
	return -1, false
}

// LookupInsertRange returns the half-open slice [lo, hi) within InsertedPKs /
// InsertedPKIdx covering minPK <= pk <= maxPK.
func (d *VRS1DeltaOverlay) LookupInsertRange(minPK, maxPK int64) (lo, hi int) {
	if d == nil || len(d.InsertedPKs) == 0 || maxPK < minPK {
		return 0, 0
	}
	lo = sort.Search(len(d.InsertedPKs), func(i int) bool { return d.InsertedPKs[i] >= minPK })
	hi = sort.Search(len(d.InsertedPKs), func(i int) bool { return d.InsertedPKs[i] > maxPK })
	return lo, hi
}

// AttachedVRS1LiveWithDelta returns c's attached TableVRS1Index together with an
// optional immutable VRS1DeltaOverlay matching c's current visible logical
// generation.
//
// Unlike AttachedVRS1Live (which requires zero pending overlay records), this
// method keeps VRS1 serving live MVCC-exact reads across bounded buffered writes
// in c.primaryUnifiedOverlay without rebuilding the full base stripe.
// Returns (nil, nil, false) whenever no live base matches, the overlay folded
// past idx, the key bijection is unproven, or distinct mutations exceed
// VRS1MaxDeltaRows.
func (c *Table) AttachedVRS1LiveWithDelta() (*TableVRS1Index, *VRS1DeltaOverlay, bool) {
	if c == nil {
		return nil, nil, false
	}
	idx := c.attachedVRS1.Load()
	if idx == nil || !idx.MatchesBaseState(c) {
		return nil, nil, false
	}
	// Fast path: clean table with zero pending overlay records (wait-free, 0 allocs).
	if !c.primaryUnifiedOverlay.hasPending() {
		if c.observeLogicalView(true).generation == idx.Identity.Generation {
			return idx, nil, true
		}
		return nil, nil, false
	}
	view := c.observeLogicalView(true)
	if view.generation < idx.Identity.Generation {
		return nil, nil, false
	}
	if view.generation == idx.Identity.Generation {
		return idx, nil, true
	}
	// Wait-free hit on previously materialized delta overlay or negative-cache
	// sentinel for this base snapshot (0 B / 0 allocs).
	if d := idx.delta.Load(); d != nil && d.BaseIdentity == idx.Identity {
		if d.failed {
			if d.permanent || d.Generation == view.generation {
				return nil, nil, false
			}
		} else if d.Generation == view.generation {
			return idx, d, true
		}
	}
	// Fail fast before touching snapshotGate or allocating scratch maps when
	// the base index or overlay is permanently ineligible for delta overlays.
	if idx.schema == nil || idx.PKCol < 0 || idx.baseKeyKind == vrs1KeyUnknown {
		publishVRS1DeltaFailed(idx, view.generation, true)
		return nil, nil, false
	}
	o := c.primaryUnifiedOverlay
	if o == nil || !o.directoryReady.Load() {
		return nil, nil, false
	}
	if o.hasBucketFold.Load() || o.folded.Load() > idx.Identity.Generation {
		publishVRS1DeltaFailed(idx, view.generation, true)
		return nil, nil, false
	}
	// Prevent a thundering herd of concurrent readers from allocating and
	// scanning duplicate delta overlays for the same base snapshot.
	mu := &vrs1DeltaBuildLocks[vrs1DeltaLockShard(idx.Identity)]
	if !mu.TryLock() {
		return nil, nil, false
	}
	defer mu.Unlock()
	// Re-check after acquiring the build token.
	if d := idx.delta.Load(); d != nil && d.BaseIdentity == idx.Identity {
		if d.failed {
			if d.permanent || d.Generation == view.generation {
				return nil, nil, false
			}
		} else if d.Generation == view.generation {
			return idx, d, true
		}
	}
	d, permanentFail, ok := buildVRS1DeltaOverlay(c, idx, view.generation)
	if !ok {
		publishVRS1DeltaFailed(idx, view.generation, permanentFail)
		return nil, nil, false
	}
	if d == nil {
		return idx, nil, true
	}
	// Publish newest immutable delta; never overwrite a permanent failure
	// sentinel or a higher generation if racing.
	for {
		cur := idx.delta.Load()
		if cur != nil && cur.BaseIdentity == d.BaseIdentity {
			if cur.permanent {
				return nil, nil, false
			}
			if !cur.failed && cur.Generation >= d.Generation {
				if cur.Generation == d.Generation {
					return idx, cur, true
				}
				// Return the exact delta matching our observed view so callers never
				// observe a cut newer than view.generation inconsistently.
				return idx, d, true
			}
		}
		if idx.delta.CompareAndSwap(cur, d) {
			return idx, d, true
		}
	}
}

type vrs1RawDeltaEntry struct {
	key  []byte
	val  []byte
	kind uint8
	gen  uint64
}

func buildVRS1DeltaOverlay(c *Table, idx *TableVRS1Index, wantGen uint64) (overlay *VRS1DeltaOverlay, permanentFail bool, ok bool) {
	if c == nil || idx == nil || idx.schema == nil || idx.PKCol < 0 || idx.baseKeyKind == vrs1KeyUnknown {
		return nil, true, false
	}
	if wantGen <= idx.Identity.Generation {
		return nil, false, true
	}

	// Hold snapshotGate.RLock to prevent destructive same-size arena reuse or
	// overlay recycle while copying dirty record payloads out of overlay.arena.
	c.snapshotGate.RLock()
	st := c.visibleState.Load()
	if st == nil ||
		idx.Identity.StoreID != c.storeID ||
		idx.Identity.Generation != st.root.Generation ||
		idx.Identity.PrimaryRoot != st.root.PrimaryRoot ||
		idx.Identity.FileEnd != st.fileEnd {
		c.snapshotGate.RUnlock()
		return nil, true, false
	}
	view, err := c.visibleLogicalView()
	if err != nil || view.generation < idx.Identity.Generation {
		c.snapshotGate.RUnlock()
		return nil, false, false
	}
	if view.generation == idx.Identity.Generation {
		c.snapshotGate.RUnlock()
		return nil, false, true
	}
	targetGen := view.generation
	o := c.primaryUnifiedOverlay
	if o == nil || !o.directoryReady.Load() {
		c.snapshotGate.RUnlock()
		return nil, false, false
	}
	// If any fold modified leaf pages since idx was built, fail closed so the
	// caller rebuilds a fresh base VRS1 stripe.
	if o.hasBucketFold.Load() || o.folded.Load() > idx.Identity.Generation {
		c.snapshotGate.RUnlock()
		return nil, true, false
	}

	records := o.records
	recLen := uint32(len(records))
	arena := o.arena
	arenaLen := uint64(len(arena))
	baseGen := idx.Identity.Generation

	var rawEntries []vrs1RawDeltaEntry
	seen := make(map[string]int)
	var keyArena []byte
	var valArena []byte
	type keySpan struct{ off, n uint32 }
	type valSpan struct{ off, n uint32 }
	var kSpans []keySpan
	var vSpans []valSpan

	for i := range o.buckets {
		head := o.buckets[i].head.Load()
		if head == 0 {
			continue
		}
		if head > recLen {
			c.snapshotGate.RUnlock()
			return nil, false, false
		}
		bkt := records[head-1].bucket
		for head != 0 {
			if head > recLen {
				c.snapshotGate.RUnlock()
				return nil, false, false
			}
			rec := &records[head-1]
			if rec.bucket != bkt {
				c.snapshotGate.RUnlock()
				return nil, false, false
			}
			if rec.generation <= baseGen {
				break
			}
			if rec.generation <= targetGen {
				kEnd := uint64(rec.keyOffset) + uint64(rec.keyLen)
				if kEnd > arenaLen {
					c.snapshotGate.RUnlock()
					return nil, false, false
				}
				key := arena[rec.keyOffset:kEnd:kEnd]
				// Bucket chains walk strictly newest-to-oldest, so keep only the
				// newest visible record per key (or replace if an out-of-order
				// record carries a strictly higher generation <= targetGen).
				if existingIdx, dup := seen[string(key)]; dup {
					if rec.generation <= rawEntries[existingIdx].gen {
						prev := rec.bucketPrevious
						if prev >= head {
							c.snapshotGate.RUnlock()
							return nil, false, false
						}
						head = prev
						continue
					}
					var vs valSpan
					if rec.kind == primaryUnifiedOverlayPut {
						vEnd := uint64(rec.valueOff) + uint64(rec.valueLen)
						if rec.valueLen == 0 || vEnd > arenaLen {
							c.snapshotGate.RUnlock()
							return nil, false, false
						}
						vs = valSpan{off: uint32(len(valArena)), n: rec.valueLen}
						valArena = append(valArena, arena[rec.valueOff:vEnd:vEnd]...)
					} else if rec.kind != primaryUnifiedOverlayDelete {
						c.snapshotGate.RUnlock()
						return nil, false, false
					}
					vSpans[existingIdx] = vs
					rawEntries[existingIdx].kind = rec.kind
					rawEntries[existingIdx].gen = rec.generation
				} else {
					if len(rawEntries) >= VRS1MaxDeltaRows {
						c.snapshotGate.RUnlock()
						return nil, true, false
					}
					ks := keySpan{off: uint32(len(keyArena)), n: uint32(rec.keyLen)}
					keyArena = append(keyArena, key...)
					var vs valSpan
					if rec.kind == primaryUnifiedOverlayPut {
						vEnd := uint64(rec.valueOff) + uint64(rec.valueLen)
						if rec.valueLen == 0 || vEnd > arenaLen {
							c.snapshotGate.RUnlock()
							return nil, false, false
						}
						vs = valSpan{off: uint32(len(valArena)), n: rec.valueLen}
						valArena = append(valArena, arena[rec.valueOff:vEnd:vEnd]...)
					} else if rec.kind != primaryUnifiedOverlayDelete {
						c.snapshotGate.RUnlock()
						return nil, false, false
					}
					entryIdx := len(rawEntries)
					seen[string(keyArena[ks.off:ks.off+ks.n])] = entryIdx
					kSpans = append(kSpans, ks)
					vSpans = append(vSpans, vs)
					rawEntries = append(rawEntries, vrs1RawDeltaEntry{
						kind: rec.kind,
						gen:  rec.generation,
					})
				}
			}
			prev := rec.bucketPrevious
			if prev >= head {
				c.snapshotGate.RUnlock()
				return nil, false, false
			}
			head = prev
		}
	}
	c.snapshotGate.RUnlock()

	if len(rawEntries) == 0 {
		return nil, false, true
	}

	// Materialize copied spans now that arenas stopped growing.
	for i := range rawEntries {
		rawEntries[i].key = keyArena[kSpans[i].off : kSpans[i].off+kSpans[i].n]
		if rawEntries[i].kind == primaryUnifiedOverlayPut {
			rawEntries[i].val = valArena[vSpans[i].off : vSpans[i].off+vSpans[i].n]
		}
	}

	d, ok := compileVRS1DeltaEntries(idx, targetGen, rawEntries)
	if !ok {
		return nil, false, false
	}
	return d, false, true
}

func compileVRS1DeltaEntries(idx *TableVRS1Index, targetGen uint64, entries []vrs1RawDeltaEntry) (*VRS1DeltaOverlay, bool) {
	schema := idx.schema
	ncols := len(schema.cols)

	putCount := 0
	for i := range entries {
		if entries[i].kind == primaryUnifiedOverlayPut {
			putCount++
		}
	}

	d := &VRS1DeltaOverlay{
		BaseIdentity: idx.Identity,
		Generation:   targetGen,
		PKCol:        idx.PKCol,
		PKVals:       make([]int64, 0, putCount),
		BaseRow:      make([]int32, 0, putCount),
		Ints:         make([][]int64, ncols),
		Floats:       make([][]float64, ncols),
		Bools:        make([][]bool, ncols),
		Texts:        make([][][]byte, ncols),
		Nulls:        make([][]byte, ncols),
	}
	for ci, c := range schema.cols {
		switch c.kind {
		case TypedColInt64, TypedColTimestamp:
			d.Ints[ci] = make([]int64, 0, putCount)
		case TypedColFloat64:
			d.Floats[ci] = make([]float64, 0, putCount)
		case TypedColBool:
			d.Bools[ci] = make([]bool, 0, putCount)
		case TypedColText:
			d.Texts[ci] = make([][]byte, 0, putCount)
		default:
			return nil, false
		}
	}

	var parsedIdx [32]vibejson.IndexEntry
	var unescBuf []byte
	type deltaTextSpan struct {
		col, row, off, n uint32
	}
	var textSpans []deltaTextSpan
	hasNull := make([]bool, ncols)
	var nullBits [][]byte
	if putCount > 0 {
		nb := (putCount + 7) / 8
		nullBits = make([][]byte, ncols)
		for ci := range ncols {
			nullBits[ci] = make([]byte, nb)
		}
	}

	type basePatchPair struct {
		baseRow  int32
		deltaIdx int32
	}
	type insPKPair struct {
		pk       int64
		deltaIdx int32
	}
	var patches []basePatchPair
	var inserts []insPKPair
	var deletedBase []int32
	seenBaseRow := make(map[int32]struct{}, len(entries))

	for i := range entries {
		e := &entries[i]
		keyPK, ok := decodeVRS1BaseKey(idx.baseKeyKind, e.key)
		if !ok {
			return nil, false
		}
		if e.kind == primaryUnifiedOverlayDelete {
			baseRow, found, lerr := idx.LookupInt64Key(keyPK)
			if lerr != nil {
				return nil, false
			}
			if !found {
				// Insert-then-delete inside the same overlay window: net no-op.
				continue
			}
			if _, dup := seenBaseRow[int32(baseRow)]; dup {
				return nil, false
			}
			seenBaseRow[int32(baseRow)] = struct{}{}
			deletedBase = append(deletedBase, int32(baseRow))
			continue
		}

		// Parse Put JSON document using stack-backed vibejson index.
		jidx, err := vibejson.BuildIndex(e.val, parsedIdx[:])
		var root vibejson.Node
		if errors.Is(err, document.ErrIndexFull) {
			parsed, parseErr := vibejson.ParseOptions(e.val, vibejson.Options{ZeroCopy: true})
			if parseErr != nil {
				return nil, false
			}
			root = parsed.Node()
		} else if err != nil {
			return nil, false
		} else {
			root = jidx.Root()
		}

		deltaRow := len(d.PKVals)
		var rowPK int64
		gotPK := false
		for ci, c := range schema.cols {
			node, exists := root.Get(schema.names[ci])
			if !exists || node.Kind() == document.Null {
				if ci == idx.PKCol {
					return nil, false
				}
				nullBits[ci][deltaRow>>3] |= 1 << (uint(deltaRow) & 7)
				hasNull[ci] = true
				switch c.kind {
				case TypedColInt64, TypedColTimestamp:
					d.Ints[ci] = append(d.Ints[ci], 0)
				case TypedColFloat64:
					d.Floats[ci] = append(d.Floats[ci], 0)
				case TypedColBool:
					d.Bools[ci] = append(d.Bools[ci], false)
				case TypedColText:
					d.Texts[ci] = append(d.Texts[ci], nil)
				}
				continue
			}
			switch c.kind {
			case TypedColInt64, TypedColTimestamp:
				if node.Kind() != document.Number {
					return nil, false
				}
				v, ok := node.Int64()
				if !ok {
					return nil, false
				}
				d.Ints[ci] = append(d.Ints[ci], v)
				if ci == idx.PKCol {
					rowPK = v
					gotPK = true
				}
			case TypedColFloat64:
				if node.Kind() != document.Number {
					return nil, false
				}
				f, ok := node.Float64()
				if !ok {
					return nil, false
				}
				d.Floats[ci] = append(d.Floats[ci], f)
			case TypedColBool:
				if node.Kind() != document.Bool {
					return nil, false
				}
				b, ok := node.Bool()
				if !ok {
					return nil, false
				}
				d.Bools[ci] = append(d.Bools[ci], b)
			case TypedColText:
				if node.Kind() != document.String {
					return nil, false
				}
				var raw []byte
				if cleanRaw, clean := node.StringBytes(); clean {
					raw = cleanRaw
				} else {
					var ok bool
					unescBuf, ok = node.AppendText(unescBuf[:0])
					if !ok {
						return nil, false
					}
					raw = unescBuf
				}
				off := len(d.textArena)
				if uint64(off)+uint64(len(raw)) > math.MaxUint32 {
					return nil, false
				}
				d.textArena = append(d.textArena, raw...)
				textSpans = append(textSpans, deltaTextSpan{
					col: uint32(ci), row: uint32(deltaRow),
					off: uint32(off), n: uint32(len(raw)),
				})
				d.Texts[ci] = append(d.Texts[ci], nil)
			}
		}
		if !gotPK || rowPK != keyPK {
			return nil, false
		}
		baseRow, found, lerr := idx.LookupInt64Key(rowPK)
		if lerr != nil {
			return nil, false
		}
		d.PKVals = append(d.PKVals, rowPK)
		if found {
			br := int32(baseRow)
			if _, dup := seenBaseRow[br]; dup {
				return nil, false
			}
			seenBaseRow[br] = struct{}{}
			d.BaseRow = append(d.BaseRow, br)
			patches = append(patches, basePatchPair{baseRow: br, deltaIdx: int32(deltaRow)})
		} else {
			d.BaseRow = append(d.BaseRow, -1)
			inserts = append(inserts, insPKPair{pk: rowPK, deltaIdx: int32(deltaRow)})
		}
	}

	// Materialize borrowed text slices after textArena stops growing.
	for _, sp := range textSpans {
		d.Texts[sp.col][sp.row] = d.textArena[sp.off : sp.off+sp.n : sp.off+sp.n]
	}
	for ci := range ncols {
		if hasNull[ci] {
			d.Nulls[ci] = nullBits[ci]
		}
	}

	sort.Slice(deletedBase, func(i, j int) bool { return deletedBase[i] < deletedBase[j] })
	sort.Slice(patches, func(i, j int) bool { return patches[i].baseRow < patches[j].baseRow })
	sort.Slice(inserts, func(i, j int) bool { return inserts[i].pk < inserts[j].pk })

	d.RowCount = len(d.PKVals)
	d.DeletedBase = deletedBase
	if len(patches) > 0 {
		d.PatchedBase = make([]int32, len(patches))
		d.PatchedIdx = make([]int32, len(patches))
		for i, p := range patches {
			d.PatchedBase[i] = p.baseRow
			d.PatchedIdx[i] = p.deltaIdx
		}
	}
	if len(inserts) > 0 {
		d.InsertedIdx = make([]int32, len(inserts))
		d.InsertedPKs = make([]int64, len(inserts))
		d.InsertedPKIdx = make([]int32, len(inserts))
		for i, ins := range inserts {
			d.InsertedIdx[i] = ins.deltaIdx
			d.InsertedPKs[i] = ins.pk
			d.InsertedPKIdx[i] = ins.deltaIdx
		}
	}
	d.EffectiveRowCount = idx.RowCount - len(d.DeletedBase) + len(d.InsertedIdx)
	if d.EffectiveRowCount < 0 {
		return nil, false
	}
	return d, true
}

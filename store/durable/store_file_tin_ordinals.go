package durable

import (
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// tinKeySlab stores an ordered sequence of keys in a flat byte arena with a
// packed span table (0 = nil tombstone; non-zero packs
// ((off + 1) << tinKeyLenBits) | len), so Go's GC scans zero pointers
// regardless of key count. Supports keys up to 16 MiB - 1 and arenas up to
// 1 TiB.
const (
	tinKeyLenBits = 24
	tinKeyLenMask = (1 << tinKeyLenBits) - 1
	tinKeyMaxOff  = (uint64(1) << (64 - tinKeyLenBits)) - 2
)

type tinKeySlab struct {
	arena []byte
	spans []uint64
}

func makeTinKeySlab(countCap, byteCap int) tinKeySlab {
	var s tinKeySlab
	if countCap > 0 {
		s.spans = make([]uint64, 0, countCap)
	}
	if byteCap > 0 {
		s.arena = make([]byte, 0, byteCap)
	}
	return s
}

func (s *tinKeySlab) len() int {
	return len(s.spans)
}

func (s *tinKeySlab) at(i int) []byte {
	if i < 0 || i >= len(s.spans) {
		return nil
	}
	span := s.spans[i]
	if span == 0 {
		return nil
	}
	off := (span >> tinKeyLenBits) - 1
	n := span & tinKeyLenMask
	end := off + n
	return s.arena[off:end:end]
}

func (s *tinKeySlab) appendNil() {
	s.spans = append(s.spans, 0)
}

func (s *tinKeySlab) appendKey(key []byte) {
	if len(key) == 0 {
		s.spans = append(s.spans, 0)
		return
	}
	off := uint64(len(s.arena))
	if len(key) > tinKeyLenMask || off > tinKeyMaxOff {
		panic("vibedb: tin key slab span overflow")
	}
	s.arena = append(s.arena, key...)
	s.spans = append(s.spans, ((off+1)<<tinKeyLenBits)|uint64(len(key)))
}

func (s *tinKeySlab) clearAt(i int) {
	s.spans[i] = 0
}

func (s *tinKeySlab) cloneWithExtra(extra int) tinKeySlab {
	var cp tinKeySlab
	if len(s.spans) > 0 || extra > 0 {
		cp.spans = make([]uint64, len(s.spans), len(s.spans)+extra)
		copy(cp.spans, s.spans)
	}
	if len(s.arena) > 0 || extra > 0 {
		cp.arena = make([]byte, len(s.arena), len(s.arena)+extra*16)
		copy(cp.arena, s.arena)
	}
	return cp
}

func (s *tinKeySlab) seal() {
	if len(s.spans) == 0 {
		s.spans = nil
		s.arena = nil
		return
	}
	s.spans = s.spans[:len(s.spans):len(s.spans)]
	if len(s.arena) > 0 {
		s.arena = s.arena[:len(s.arena):len(s.arena)]
	}
}

// tinOrdinalTable is a derivation's copy-on-write view of the ordinal metadata:
// baseKeys, baseSlots, baseKeyToOrdinal, baseLeafRefs, and baseBucketKeys are
// shared read-only with the ancestor build, while sparse modifications and
// appends live in per-derivation overlay tables (O(delta)).
type tinOrdinalTable struct {
	baseKeys            tinKeySlab
	keyOverrides        map[uint64]struct{}
	keyOverridesShared  bool
	keyAppended         tinKeySlab
	keyAppendedShared   bool
	baseSlots           []TinSlotHit
	slotOverrides       map[uint64]TinSlotHit
	slotOverridesShared bool
	slotAppended        []TinSlotHit
	slotAppendedShared  bool
	baseKeyToOrdinal    *bytemap.Table[uint64]
	deltaKeyToOrdinal   *bytemap.Table[uint64]
	deltaKeyToOrdShared bool
	baseLeafRefs        map[storeio.BucketID]storeio.PageRef
	deltaLeafRefs       map[storeio.BucketID]tinLeafRefDelta
	deltaLeafRefsShared bool
	leafRefCount        int
	baseBucketKeys      map[storeio.BucketID][][]byte
	deltaBucketKeys     map[storeio.BucketID][][]byte
	deltaBucketShared   bool
	liveRows            int
}

// copyOrdinals creates a COW derivation table sharing base's immutable key,
// slot, key-to-ordinal, leaf-ref, and bucket-key base tables without copying
// O(N) structures. When an uncompacted delta grows past half its base plus a
// small floor, it flattens once to keep amortized derivation cost O(1).
func (base *tinSnapshotBuild) copyOrdinals() *tinOrdinalTable {
	t := &tinOrdinalTable{
		liveRows: base.liveRows,
	}
	flattenOrdinals := tinTableLen(base.deltaKeyToOrdinal) > tinTableLen(base.baseKeyToOrdinal)/2+1024 ||
		base.keyAppended.len() > base.keys.len()/2+1024 ||
		len(base.keyOverrides) > base.keys.len()/2+1024 ||
		len(base.slots.overrides) > len(base.slots.slots)/2+1024
	if !flattenOrdinals {
		t.baseKeys = base.keys
		t.keyOverrides = base.keyOverrides
		t.keyOverridesShared = len(base.keyOverrides) > 0
		t.keyAppended = base.keyAppended
		t.keyAppendedShared = base.keyAppended.len() > 0
		t.baseSlots = base.slots.slots
		t.slotOverrides = base.slots.overrides
		t.slotOverridesShared = len(base.slots.overrides) > 0
		t.slotAppended = base.slots.appended
		t.slotAppendedShared = len(base.slots.appended) > 0
		t.baseKeyToOrdinal = base.baseKeyToOrdinal
		t.deltaKeyToOrdinal = base.deltaKeyToOrdinal
		t.deltaKeyToOrdShared = tinTableLen(base.deltaKeyToOrdinal) > 0
	} else {
		flatKeys := base.flattenKeys()
		t.baseKeys = flatKeys
		t.baseSlots = base.slots.flatten()
		if tinTableLen(base.deltaKeyToOrdinal) == 0 {
			t.baseKeyToOrdinal = base.baseKeyToOrdinal
		} else {
			flatKeyToOrd := bytemap.NewTable[uint64](base.liveRows)
			for o := 0; o < flatKeys.len(); o++ {
				if k := flatKeys.at(o); k != nil {
					flatKeyToOrd.Put(k, uint64(o))
				}
			}
			t.baseKeyToOrdinal = flatKeyToOrd
		}
	}

	flattenBuckets := len(base.deltaBucketKeys) > len(base.baseBucketKeys)/2+256 ||
		len(base.deltaLeafRefs) > len(base.leafRefs)/2+256
	if !flattenBuckets {
		t.baseLeafRefs = base.leafRefs
		t.deltaLeafRefs = base.deltaLeafRefs
		t.deltaLeafRefsShared = len(base.deltaLeafRefs) > 0
		t.leafRefCount = base.numLeafRefs()
		t.baseBucketKeys = base.baseBucketKeys
		t.deltaBucketKeys = base.deltaBucketKeys
		t.deltaBucketShared = len(base.deltaBucketKeys) > 0
	} else {
		flatLeafRefs := base.leafRefs
		if len(base.deltaLeafRefs) > 0 {
			flatLeafRefs = make(map[storeio.BucketID]storeio.PageRef, base.numLeafRefs())
			base.forEachLeafRef(func(b storeio.BucketID, ref storeio.PageRef) {
				flatLeafRefs[b] = ref
			})
		}
		flatBucketKeys := base.baseBucketKeys
		if len(base.deltaBucketKeys) > 0 {
			flatBucketKeys = make(map[storeio.BucketID][][]byte, len(flatLeafRefs))
			for b := range flatLeafRefs {
				flatBucketKeys[b] = base.bucketKeysAt(b)
			}
		}
		t.baseLeafRefs = flatLeafRefs
		t.leafRefCount = len(flatLeafRefs)
		t.baseBucketKeys = flatBucketKeys
	}
	return t
}

func (t *tinOrdinalTable) numOrdinals() int {
	return t.baseKeys.len() + t.keyAppended.len()
}

func (t *tinOrdinalTable) slotAt(ord uint64) (TinSlotHit, bool) {
	baseLen := uint64(len(t.baseSlots))
	if ord < baseLen {
		if t.slotOverrides != nil {
			if hit, ok := t.slotOverrides[ord]; ok {
				return hit, true
			}
		}
		return t.baseSlots[ord], true
	}
	idx := ord - baseLen
	if idx >= uint64(len(t.slotAppended)) {
		return TinSlotHit{}, false
	}
	return t.slotAppended[idx], true
}

func (t *tinOrdinalTable) ordinalOf(key []byte) (uint64, bool) {
	if t.deltaKeyToOrdinal != nil {
		if ord, ok := t.deltaKeyToOrdinal.Get(key); ok {
			if ord == tinOrdinalDeleted {
				return 0, false
			}
			return ord, true
		}
	}
	if t.baseKeyToOrdinal == nil {
		return 0, false
	}
	return t.baseKeyToOrdinal.Get(key)
}

func (t *tinOrdinalTable) unshareKeyOverrides(extra int) {
	if !t.keyOverridesShared && t.keyOverrides != nil {
		return
	}
	if len(t.keyOverrides)+extra == 0 {
		t.keyOverrides = nil
		t.keyOverridesShared = false
		return
	}
	cp := make(map[uint64]struct{}, len(t.keyOverrides)+extra)
	for ord := range t.keyOverrides {
		cp[ord] = struct{}{}
	}
	t.keyOverrides = cp
	t.keyOverridesShared = false
}

func (t *tinOrdinalTable) unshareKeyAppended(extra int) {
	if !t.keyAppendedShared {
		return
	}
	t.keyAppended = t.keyAppended.cloneWithExtra(extra)
	t.keyAppendedShared = false
}

func (t *tinOrdinalTable) unshareSlotOverrides(extra int) {
	if !t.slotOverridesShared && t.slotOverrides != nil {
		return
	}
	if len(t.slotOverrides)+extra == 0 {
		t.slotOverrides = nil
		t.slotOverridesShared = false
		return
	}
	cp := make(map[uint64]TinSlotHit, len(t.slotOverrides)+extra)
	for ord, hit := range t.slotOverrides {
		cp[ord] = hit
	}
	t.slotOverrides = cp
	t.slotOverridesShared = false
}

func (t *tinOrdinalTable) unshareSlotAppended(extra int) {
	if !t.slotAppendedShared {
		return
	}
	cp := make([]TinSlotHit, len(t.slotAppended), len(t.slotAppended)+extra)
	copy(cp, t.slotAppended)
	t.slotAppended = cp
	t.slotAppendedShared = false
}

func (t *tinOrdinalTable) unshareDeltaKeyToOrdinal(extra int) {
	if !t.deltaKeyToOrdShared && t.deltaKeyToOrdinal != nil {
		return
	}
	cp := bytemap.NewTable[uint64](tinTableLen(t.deltaKeyToOrdinal) + extra)
	if t.deltaKeyToOrdinal != nil {
		t.deltaKeyToOrdinal.Iterate(func(key []byte, ord uint64) bool {
			cp.Put(key, ord)
			return true
		})
	}
	t.deltaKeyToOrdinal = cp
	t.deltaKeyToOrdShared = false
}

func (t *tinOrdinalTable) unshareDeltaLeafRefs(extra int) {
	if !t.deltaLeafRefsShared && t.deltaLeafRefs != nil {
		return
	}
	if len(t.deltaLeafRefs)+extra == 0 {
		t.deltaLeafRefs = nil
		t.deltaLeafRefsShared = false
		return
	}
	cp := make(map[storeio.BucketID]tinLeafRefDelta, len(t.deltaLeafRefs)+extra)
	for b, d := range t.deltaLeafRefs {
		cp[b] = d
	}
	t.deltaLeafRefs = cp
	t.deltaLeafRefsShared = false
}

func (t *tinOrdinalTable) unshareDeltaBucketKeys(extra int) {
	if !t.deltaBucketShared && t.deltaBucketKeys != nil {
		return
	}
	if len(t.deltaBucketKeys)+extra == 0 {
		t.deltaBucketKeys = nil
		t.deltaBucketShared = false
		return
	}
	cp := make(map[storeio.BucketID][][]byte, len(t.deltaBucketKeys)+extra)
	for b, ks := range t.deltaBucketKeys {
		cp[b] = ks
	}
	t.deltaBucketKeys = cp
	t.deltaBucketShared = false
}

func (t *tinOrdinalTable) deleteOrdinal(key []byte) {
	if t.baseKeyToOrdinal != nil && t.baseKeyToOrdinal.Has(key) {
		t.unshareDeltaKeyToOrdinal(1)
		t.deltaKeyToOrdinal.Put(key, tinOrdinalDeleted)
		return
	}
	if t.deltaKeyToOrdinal != nil && t.deltaKeyToOrdinal.Has(key) {
		t.unshareDeltaKeyToOrdinal(0)
		t.deltaKeyToOrdinal.Delete(key)
	}
}

func (t *tinOrdinalTable) setOrdinal(key []byte, ord uint64) {
	t.unshareDeltaKeyToOrdinal(1)
	t.deltaKeyToOrdinal.Put(key, ord)
}

func (t *tinOrdinalTable) finalize() {
	if !t.keyOverridesShared && len(t.keyOverrides) == 0 {
		t.keyOverrides = nil
	}
	if !t.slotOverridesShared && len(t.slotOverrides) == 0 {
		t.slotOverrides = nil
	}
	if !t.deltaKeyToOrdShared && t.deltaKeyToOrdinal != nil && t.deltaKeyToOrdinal.Len() == 0 {
		_ = t.deltaKeyToOrdinal.Close()
		t.deltaKeyToOrdinal = nil
	}
	if !t.deltaLeafRefsShared && len(t.deltaLeafRefs) == 0 {
		t.deltaLeafRefs = nil
	}
	if !t.deltaBucketShared && len(t.deltaBucketKeys) == 0 {
		t.deltaBucketKeys = nil
	}
	if !t.keyAppendedShared && t.keyAppended.len() > 0 {
		t.keyAppended.seal()
	}
	if !t.slotAppendedShared && len(t.slotAppended) > 0 {
		t.slotAppended = t.slotAppended[:len(t.slotAppended):len(t.slotAppended)]
	}
}

func (t *tinOrdinalTable) slotMap() *tinSlotMap {
	return &tinSlotMap{
		slots:     t.baseSlots,
		overrides: t.slotOverrides,
		appended:  t.slotAppended,
		rows:      t.liveRows,
	}
}

// applyKeys walks the diff's key changes over t: every key of a removed or
// changed bucket that did not relocate into another changed bucket is
// removed (kill releases its postings), each changed bucket takes its new
// key set, and every live row of a changed leaf is upserted — an existing
// key keeps its ordinal and moves to its new slot, a new key appends one.
// upsert receives the row with its ordinal and whether the ordinal held a
// document before.
func (t *tinOrdinalTable) applyKeys(
	base *tinSnapshotBuild,
	diff *tinLeafDiff,
	kill func(ord uint64),
	upsert func(row *tinUpdatedRow, ord uint64, existed bool) error,
) error {
	baseLen := uint64(t.baseKeys.len())
	removeKey := func(k []byte) {
		if diff.newKeySet != nil && diff.newKeySet.Has(k) {
			return
		}
		ord, ok := t.ordinalOf(k)
		if !ok {
			return
		}
		t.deleteOrdinal(k)
		if ord < baseLen {
			t.unshareKeyOverrides(1)
			t.keyOverrides[ord] = struct{}{}
		} else if idx := ord - baseLen; idx < uint64(t.keyAppended.len()) {
			t.unshareKeyAppended(0)
			t.keyAppended.clearAt(int(idx))
		}
		t.liveRows--
		kill(ord)
	}
	if len(diff.removedBuckets) > 0 || len(diff.changedRoutes) > 0 {
		t.unshareDeltaBucketKeys(len(diff.removedBuckets) + len(diff.changedRoutes))
		t.unshareDeltaLeafRefs(len(diff.removedBuckets) + len(diff.changedRoutes))
	}
	for _, bucket := range diff.removedBuckets {
		for _, k := range base.bucketKeysAt(bucket) {
			removeKey(k)
		}
		if _, inBase := t.baseBucketKeys[bucket]; inBase {
			t.deltaBucketKeys[bucket] = nil
		} else {
			delete(t.deltaBucketKeys, bucket)
		}
		if _, inBase := t.baseLeafRefs[bucket]; inBase {
			t.deltaLeafRefs[bucket] = tinLeafRefDelta{deleted: true}
		} else {
			delete(t.deltaLeafRefs, bucket)
		}
	}
	for _, route := range diff.changedRoutes {
		for _, k := range base.bucketKeysAt(route.Bucket) {
			removeKey(k)
		}
		t.deltaBucketKeys[route.Bucket] = diff.newBucketKeys[route.Bucket]
		if baseRef, inBase := t.baseLeafRefs[route.Bucket]; inBase && baseRef == route.Ref {
			delete(t.deltaLeafRefs, route.Bucket)
		} else {
			t.deltaLeafRefs[route.Bucket] = tinLeafRefDelta{ref: route.Ref}
		}
	}
	if len(diff.removedBuckets) > 0 || len(diff.changedRoutes) > 0 {
		t.leafRefCount = diff.curLeafCount
	}
	for i := range diff.updatedRows {
		row := &diff.updatedRows[i]
		ord, existed := t.ordinalOf(row.key)
		if !existed {
			ord = uint64(t.numOrdinals())
			t.unshareKeyAppended(1)
			t.keyAppended.appendKey(row.key)
			t.unshareSlotAppended(1)
			t.slotAppended = append(t.slotAppended, row.slot)
			t.setOrdinal(row.key, ord)
			t.liveRows++
		} else if curSlot, _ := t.slotAt(ord); curSlot != row.slot {
			if ord < baseLen {
				if t.baseSlots[ord] == row.slot {
					if _, inOverrides := t.slotOverrides[ord]; inOverrides {
						t.unshareSlotOverrides(0)
						delete(t.slotOverrides, ord)
					}
				} else {
					t.unshareSlotOverrides(1)
					t.slotOverrides[ord] = row.slot
				}
			} else if idx := ord - baseLen; idx < uint64(len(t.slotAppended)) {
				t.unshareSlotAppended(0)
				t.slotAppended[idx] = row.slot
			}
		}
		if err := upsert(row, ord, existed); err != nil {
			return err
		}
	}
	t.finalize()
	return nil
}

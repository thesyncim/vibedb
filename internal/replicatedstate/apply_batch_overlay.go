package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"hash/maphash"
	"slices"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	// A large base document is useful only while planning the current run. Keep
	// the warmed small-command shape, but do not pin command-independent table
	// bytes in every Machine after one cold large-row transition.
	maxNormalBatchRetainedBufferBytes = 64 << 10
	// Structural scratch is independent of the final durable mutation count: a
	// hostile run can churn thousands of logical keys back to their base values.
	// Retain enough for ordinary warmed batches, but do not permanently charge a
	// shard for a one-off maximum command run.
	// The logical bound is 2*MaxNormalApplyBatchEntries+1. Go's slice growth
	// rounds that ordinary 257-entry system shape to a 512-entry backing array,
	// so the retention gate is expressed in capacity classes.
	maxNormalBatchRetainedOverlayEntries = 4 * raftmodel.MaxNormalApplyBatchEntries
	maxNormalBatchRetainedOverlaySlots   = 4 * raftmodel.MaxNormalApplyBatchEntries
)

// One process-secret seed protects every binary overlay from adversarial
// replicated keys constructing deterministic probe chains. Fingerprint
// collisions are still resolved by exact binary-key comparison.
var logicalOverlayHashSeed = maphash.MakeSeed()

// logicalOverlay is the bounded binary-key planning view for one committed
// apply run. It uses open addressing over offsets into one reusable byte arena:
// no []byte-to-string conversion participates in lookup or ownership. The
// first mutation of a key retains base existence plus equality metadata. One
// reusable probe compares a final put with the pinned base so the durable batch
// can omit a sequence of logical writes whose net image equals that base.
type logicalOverlay struct {
	base    *durable.Snapshot
	live    *durable.Table
	slots   []uint32
	entries []logicalOverlayEntry
	arena   []byte
	probe   []byte
	order   []int
	// ranked is every entry in key order, built on the first ranged read
	// after the entry set changes and reused until the next change, so a
	// command's many range checks seek it by binary search instead of each
	// sorting the overlay.
	ranked      []int
	rankedValid bool
	undo        []logicalOverlayUndo

	netDocuments int
	netBytes     int
}

type logicalOverlayEntry struct {
	hash uint64

	keyOffset int
	keyLength int

	baseFound  bool
	baseEqual  bool
	baseDigest [sha256.Size]byte
	baseLength uint64

	valueOffset int
	valueLength int
	deleted     bool
}

type logicalOverlayUndo struct {
	index int
	entry logicalOverlayEntry
}

type logicalOverlayMark struct {
	entries      int
	arena        int
	undo         int
	netDocuments int
	netBytes     int
}

func overlayKeyHash(key []byte) uint64 {
	return maphash.Bytes(logicalOverlayHashSeed, key)
}

func (o *logicalOverlay) reset(base *durable.Snapshot) {
	o.base = base
	o.live = nil
	o.resetContents()
}

func (o *logicalOverlay) resetPoint(base pointSnapshot) {
	o.base = base.value
	o.live = base.live
	o.resetContents()
}

func (o *logicalOverlay) resetContents() {
	// Only slots requires zeroing (0 is the open-addressing empty sentinel),
	// and only when at least one entry was inserted into the table. The other
	// slices hold pure non-pointer value types, so length reset avoids
	// redundant memsets across warm batches.
	if len(o.entries) != 0 {
		clear(o.slots)
	}
	o.entries = o.entries[:0]
	o.arena = o.arena[:0]
	o.probe = o.probe[:0]
	o.order = o.order[:0]
	o.ranked, o.rankedValid = o.ranked[:0], false
	o.undo = o.undo[:0]
	o.netDocuments = 0
	o.netBytes = 0
}

func (o *logicalOverlay) release() {
	if cap(o.slots) > maxNormalBatchRetainedOverlaySlots {
		o.slots = nil
	}
	o.reset(nil)
	o.entries = memlife.ReuseCap(o.entries, maxNormalBatchRetainedOverlayEntries)
	o.order = memlife.ReuseCap(o.order, maxNormalBatchRetainedOverlayEntries)
	o.ranked = memlife.ReuseCap(o.ranked, maxNormalBatchRetainedOverlayEntries)
	o.undo = memlife.ReuseCap(o.undo, maxNormalBatchRetainedOverlayEntries)
	o.arena = memlife.ReuseBytes(o.arena, maxNormalBatchRetainedBufferBytes)
	o.probe = memlife.ReuseBytes(o.probe, maxNormalBatchRetainedBufferBytes)
}

func (o *logicalOverlay) mark() logicalOverlayMark {
	return logicalOverlayMark{
		entries: len(o.entries), arena: len(o.arena), undo: len(o.undo),
		netDocuments: o.netDocuments, netBytes: o.netBytes,
	}
}

func (o *logicalOverlay) commit(mark logicalOverlayMark) {
	if mark.undo <= len(o.undo) {
		o.undo = o.undo[:mark.undo]
	}
}

func (o *logicalOverlay) rollback(mark logicalOverlayMark) {
	for i := len(o.undo) - 1; i >= mark.undo; i-- {
		undo := o.undo[i]
		o.entries[undo.index] = undo.entry
	}
	o.undo = o.undo[:mark.undo]
	o.entries = o.entries[:mark.entries]
	o.rankedValid = false
	o.arena = o.arena[:mark.arena]
	o.netDocuments = mark.netDocuments
	o.netBytes = mark.netBytes
	o.rebuildSlots()
}

func (o *logicalOverlay) rebuildSlots() {
	clear(o.slots)
	for index := range o.entries {
		entry := &o.entries[index]
		slot := int(entry.hash & uint64(len(o.slots)-1))
		for o.slots[slot] != 0 {
			slot = (slot + 1) & (len(o.slots) - 1)
		}
		o.slots[slot] = uint32(index + 1)
	}
}

func (o *logicalOverlay) ensureInsertRoom() bool {
	if len(o.slots) != 0 && (len(o.entries)+1)*4 <= len(o.slots)*3 {
		return false
	}
	size := 8
	if len(o.slots) != 0 {
		size = len(o.slots) * 2
	}
	for (len(o.entries)+1)*4 > size*3 {
		size *= 2
	}
	if cap(o.slots) >= size {
		o.slots = o.slots[:size]
	} else {
		o.slots = make([]uint32, size)
	}
	o.rebuildSlots()
	return true
}

func (o *logicalOverlay) find(key []byte, hash uint64) (index, slot int, found bool) {
	if len(o.slots) == 0 {
		return 0, 0, false
	}
	slot = int(hash & uint64(len(o.slots)-1))
	for {
		encoded := o.slots[slot]
		if encoded == 0 {
			return 0, slot, false
		}
		index = int(encoded - 1)
		entry := &o.entries[index]
		if entry.hash == hash && entry.keyLength == len(key) &&
			bytes.Equal(o.key(entry), key) {
			return index, slot, true
		}
		slot = (slot + 1) & (len(o.slots) - 1)
	}
}

func (o *logicalOverlay) key(entry *logicalOverlayEntry) []byte {
	return o.arena[entry.keyOffset : entry.keyOffset+entry.keyLength]
}

func (o *logicalOverlay) value(entry *logicalOverlayEntry) []byte {
	return o.arena[entry.valueOffset : entry.valueOffset+entry.valueLength]
}

func (o *logicalOverlay) contributes(entry *logicalOverlayEntry) bool {
	if entry.deleted {
		return entry.baseFound
	}
	return !entry.baseFound || !entry.baseEqual
}

func (o *logicalOverlay) contribution(entry *logicalOverlayEntry) (documents, bytes int) {
	if !o.contributes(entry) {
		return 0, 0
	}
	return 1, entry.keyLength + entry.valueLength
}

func (o *logicalOverlay) record(key, value []byte, deleted bool) error {
	return o.recordResolved(
		key, value, deleted, false, false, 0, [sha256.Size]byte{},
		false, 0, [sha256.Size]byte{},
	)
}

// recordMutation consumes descriptors produced by the single logical planning
// read. The first mutation of a key necessarily read the base snapshot because
// no overlay entry existed yet. Subsequent mutations reuse the original base
// descriptor retained in the entry. No user snapshot read or value hash occurs
// here, including when a later command restores the original base value.
func (o *logicalOverlay) recordMutation(
	mutation finalMutation,
	descriptors []mutationValueDescriptor,
) error {
	if !mutation.isDescribed() || int(mutation.descriptorIndex) >= len(descriptors) {
		return ErrInvalidTable
	}
	descriptor := &descriptors[mutation.descriptorIndex]
	if !mutation.isBeforeFound() && (descriptor.beforeLength != 0 ||
		descriptor.beforeDigest != ([sha256.Size]byte{})) ||
		mutation.isDelete() && (descriptor.afterLength != 0 ||
			descriptor.afterDigest != ([sha256.Size]byte{})) {
		return ErrInvalidTable
	}
	return o.recordResolved(
		mutation.key, mutation.value, mutation.isDelete(),
		true, mutation.isBeforeFound(), descriptor.beforeLength, descriptor.beforeDigest,
		!mutation.isDelete(), descriptor.afterLength, descriptor.afterDigest,
	)
}

func (o *logicalOverlay) ensureArenaRoom(extra int) {
	need := len(o.arena) + extra
	if need <= cap(o.arena) {
		return
	}
	newCap := cap(o.arena) * 2
	if newCap < need {
		newCap = need
	}
	if newCap < 1024 {
		newCap = 1024
	}
	// Never overshoot maxNormalBatchRetainedBufferBytes via doubling when the
	// batch actually fits inside the retention budget; otherwise release() drops
	// the arena to nil and forces full cold reallocation on every batch.
	if need <= maxNormalBatchRetainedBufferBytes && newCap > maxNormalBatchRetainedBufferBytes {
		newCap = maxNormalBatchRetainedBufferBytes
	}
	grown := make([]byte, len(o.arena), newCap)
	copy(grown, o.arena)
	o.arena = grown
}

func (o *logicalOverlay) recordResolved(
	key, value []byte,
	deleted bool,
	baseKnown, knownBaseFound bool,
	knownBaseLength uint64,
	knownBaseDigest [sha256.Size]byte,
	afterKnown bool,
	afterLength uint64,
	afterDigest [sha256.Size]byte,
) error {
	hash := overlayKeyHash(key)
	index, slot, found := o.find(key, hash)
	baseLoaded := false
	if !found {
		if o.ensureInsertRoom() {
			_, slot, _ = o.find(key, hash)
		}
		entry := logicalOverlayEntry{
			hash: hash, keyOffset: len(o.arena), keyLength: len(key),
		}
		o.ensureArenaRoom(len(key) + len(value))
		o.arena = append(o.arena, key...)
		if baseKnown {
			entry.baseFound = knownBaseFound
			entry.baseLength = knownBaseLength
			entry.baseDigest = knownBaseDigest
		} else if o.base != nil || o.live != nil {
			var err error
			if deleted {
				if o.live != nil {
					entry.baseFound, err = o.live.ContainsKey(key)
				} else {
					entry.baseFound, err = o.base.ContainsKey(key)
				}
			} else {
				o.probe, entry.baseFound, err = (pointSnapshot{value: o.base, live: o.live}).appendRaw(o.probe[:0], key)
				baseLoaded = err == nil
			}
			if err != nil {
				return err
			}
		}
		o.entries = append(o.entries, entry)
		o.rankedValid = false
		index = len(o.entries) - 1
		o.slots[slot] = uint32(index + 1)
	} else {
		oldDocuments, oldBytes := o.contribution(&o.entries[index])
		o.netDocuments -= oldDocuments
		o.netBytes -= oldBytes
		o.undo = append(o.undo, logicalOverlayUndo{index: index, entry: o.entries[index]})
	}
	entry := &o.entries[index]
	entry.baseEqual = false
	if !deleted && entry.baseFound {
		if afterKnown && (baseKnown || entry.baseDigest != ([sha256.Size]byte{})) {
			entry.baseEqual = entry.baseLength == afterLength &&
				entry.baseDigest == afterDigest
		} else {
			var baseFound bool
			var err error
			if baseLoaded {
				baseFound = entry.baseFound
			} else {
				o.probe, baseFound, err = (pointSnapshot{value: o.base, live: o.live}).appendRaw(o.probe[:0], key)
				if err != nil {
					return err
				}
			}
			if !baseFound {
				return ErrInconsistentSnapshot
			}
			entry.baseEqual = bytes.Equal(o.probe, value)
		}
	}
	entry.valueOffset = len(o.arena)
	entry.valueLength = len(value)
	entry.deleted = deleted
	if len(value) != 0 {
		o.ensureArenaRoom(len(value))
		o.arena = append(o.arena, value...)
	}
	documents, bytes := o.contribution(entry)
	o.netDocuments += documents
	o.netBytes += bytes
	return nil
}

func (o *logicalOverlay) containsKey(key []byte) (bool, error) {
	hash := overlayKeyHash(key)
	if index, _, found := o.find(key, hash); found {
		return !o.entries[index].deleted, nil
	}
	if o.live != nil {
		return o.live.ContainsKey(key)
	}
	if o.base != nil {
		return o.base.ContainsKey(key)
	}
	return false, nil
}

func (o *logicalOverlay) appendRaw(dst, key []byte) ([]byte, bool, error) {
	return o.appendRawTracked(dst, key, nil)
}

func (o *logicalOverlay) appendRawTracked(
	dst, key []byte,
	physicalBaseReads *uint32,
) ([]byte, bool, error) {
	hash := overlayKeyHash(key)
	if index, _, found := o.find(key, hash); found {
		entry := &o.entries[index]
		if entry.deleted {
			return dst, false, nil
		}
		return append(dst, o.value(entry)...), true, nil
	}
	if o.base == nil && o.live == nil {
		return dst, false, nil
	}
	if physicalBaseReads != nil {
		*physicalBaseReads++
	}
	if o.live != nil {
		return o.live.AppendDocument(dst, key)
	}
	return o.base.AppendDocument(dst, key)
}

func (o *logicalOverlay) sorted(matching func(*logicalOverlayEntry) bool) []int {
	o.order = o.order[:0]
	for index := range o.entries {
		if matching == nil || matching(&o.entries[index]) {
			o.order = append(o.order, index)
		}
	}
	slices.SortFunc(o.order, func(left, right int) int {
		return bytes.Compare(o.key(&o.entries[left]), o.key(&o.entries[right]))
	})
	return o.order
}

// rankedFrom returns the entries at or above lower in key order. The slice
// is valid until the entry set next changes.
func (o *logicalOverlay) rankedFrom(lower []byte) []int {
	if !o.rankedValid {
		o.ranked = o.ranked[:0]
		for index := range o.entries {
			o.ranked = append(o.ranked, index)
		}
		slices.SortFunc(o.ranked, func(left, right int) int {
			return bytes.Compare(o.key(&o.entries[left]), o.key(&o.entries[right]))
		})
		o.rankedValid = true
	}
	start, _ := slices.BinarySearchFunc(o.ranked, lower, func(index int, target []byte) int {
		return bytes.Compare(o.key(&o.entries[index]), target)
	})
	return o.ranked[start:]
}

func (o *logicalOverlay) mergeRange(
	ordered []int,
	scan func(visit func(key, value []byte) error) error,
	visit func(key, value []byte) error,
) error {
	next := 0
	emit := func(index int) error {
		entry := &o.entries[index]
		if entry.deleted {
			return nil
		}
		return visit(o.key(entry), o.value(entry))
	}
	if o.base != nil || o.live != nil {
		if err := scan(func(key, value []byte) error {
			for next < len(ordered) {
				comparison := bytes.Compare(o.key(&o.entries[ordered[next]]), key)
				if comparison > 0 {
					break
				}
				next++
				if err := emit(ordered[next-1]); err != nil {
					return err
				}
				if comparison == 0 {
					return nil
				}
			}
			return visit(key, value)
		}); err != nil {
			return err
		}
	}
	for ; next < len(ordered); next++ {
		if err := emit(ordered[next]); err != nil {
			return err
		}
	}
	return nil
}

func (o *logicalOverlay) rangePrefixRaw(
	prefix []byte,
	visit func(key, value []byte) error,
) error {
	ordered := o.sorted(func(entry *logicalOverlayEntry) bool {
		return bytes.HasPrefix(o.key(entry), prefix)
	})
	return o.mergeRange(ordered, func(v func(key, value []byte) error) error {
		return pointSnapshot{value: o.base, live: o.live}.rangePrefixRaw(prefix, v)
	}, visit)
}

func (o *logicalOverlay) writeNet(batch *durable.WriteBatch) error {
	if batch == nil {
		return durable.ErrBatchClosed
	}
	ordered := o.sorted(o.contributes)
	for _, index := range ordered {
		entry := &o.entries[index]
		var err error
		if entry.deleted {
			err = batch.Delete(o.key(entry))
		} else {
			err = batch.Put(o.key(entry), o.value(entry))
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *logicalOverlay) appendAttempted(dst []finalMutation) []finalMutation {
	ordered := o.sorted(nil)
	for _, index := range ordered {
		dst = append(dst, finalMutation{key: o.key(&o.entries[index])})
	}
	return dst
}

package storeio

import (
	"fmt"
	"math/bits"
	"unsafe"
)

// residentBucketIndex maps stable IDs to immutable entries. Singletons and
// consecutive single blocks use direct lookup. Other layouts use a fixed-depth
// radix tree whose path-copy edits share untouched nodes and route entries.
type residentBucketIndex struct {
	root    *residentBucketBranch
	single  *residentSingleBucket
	dense   *residentDenseBuckets
	count   int
	maximum BucketID
	hasMax  bool
}

// A single route block with IDs 0..n-1 in lexical order already is
// the bucket directory. Borrow its immutable entries for the same lifetime.
// Never retain a larger tree through a bucket edit.
type residentDenseBuckets struct {
	index   residentBucketIndex
	entries []residentRouteEntry
	locals  residentTabletLocalSet
}

func denseRouteBuckets(root *residentRouteNode) *residentBucketIndex {
	if root == nil || len(root.leaves) < 2 || len(root.leaves) > residentRouteBlockSize {
		return nil
	}
	for i, entry := range root.leaves {
		if entry.cell == nil || mustResidentCellBucket(entry.cell) != BucketID(i) {
			return nil
		}
	}
	n := len(root.leaves)
	d := &residentDenseBuckets{entries: root.leaves}
	d.index = residentBucketIndex{dense: d, count: n, maximum: BucketID(n - 1), hasMax: true}
	for i := 0; i < n; i += 64 {
		d.locals.words[i/64] = ^uint64(0) >> max(0, i+64-n)
	}
	return &d.index
}

// Seed a private radix batch in 16-entry chunks when an edit leaves
// the dense representation. Tag the new nodes so the edit can update
// them directly, without copying a second path.
func (d *residentDenseBuckets) seed(batch *residentBucketBatch) *residentBucketBranch {
	image := new(struct {
		spine  [6]residentBucketBranch
		locals residentTabletLocalSet
	})
	image.locals = d.locals
	for i := range image.spine {
		image.spine[i].owner = batch
		if i > 0 {
			image.spine[i-1].child[0] = &image.spine[i]
		}
	}
	image.spine[5].locals = &image.locals
	parent := &residentBucketBranch{owner: batch}
	image.spine[5].child[0] = parent
	for i := 0; i < len(d.entries); i += 16 {
		node := newResidentBucketTerminal(nil)
		node.owner = batch
		n := copy(node.leaf.entry[:], d.entries[i:])
		node.leaf.present = ^uint16(0) >> (16 - n)
		parent.child[i/16] = node
	}
	return &image.spine[0]
}

// A single leaf needs no radix path. Keep the membership bitmap immutable
// just like the radix image. The common first local ID shares one bitmap.
type residentSingleBucket struct {
	entries [1]residentRouteEntry
	locals  *residentTabletLocalSet
}

var firstResidentLocal = func() residentTabletLocalSet {
	var set residentTabletLocalSet
	set.words[0] = 1
	return set
}()

type residentSingleIndex struct {
	index residentBucketIndex
	one   residentSingleBucket
}

func singleResidentBucket(bucket BucketID, entry residentRouteEntry) *residentBucketIndex {
	return new(residentSingleIndex).init(bucket, entry)
}

func (image *residentSingleIndex) init(bucket BucketID, entry residentRouteEntry) *residentBucketIndex {
	image.index = residentBucketIndex{single: &image.one, count: 1, maximum: bucket, hasMax: true}
	image.one.entries[0] = entry
	_, local, _ := SplitTabletLocalIdentityBucket(uint32(bucket))
	image.one.locals = &firstResidentLocal
	if local != 0 {
		image.one.locals = new(residentTabletLocalSet)
		image.one.locals.words[local>>6] = uint64(1) << (local & 63)
	}
	return &image.index
}

type residentBucketBranch struct {
	child  [16]*residentBucketBranch
	leaf   *residentBucketLeaf     // populated only after seven radix nibbles
	locals *residentTabletLocalSet // populated at the 20-bit tablet prefix
	bytes  int                     // owned bytes in this immutable subtree
	// owner marks a node private to one replaceMany batch, which edits it
	// in place until the batch publishes. Published nodes are never edited.
	owner *residentBucketBatch
}

// residentBucketBatch is the identity of one replaceMany edit.
type residentBucketBatch struct{ _ byte }

type residentBucketLeaf struct {
	present uint16
	entry   [16]residentRouteEntry
}

type residentTabletLocalSet struct {
	words [TabletLocalIdentityLocalCount / 64]uint64
}

func (s *residentTabletLocalSet) contains(localID uint32) bool {
	return s != nil && localID < TabletLocalIdentityLocalCount &&
		s.words[localID>>6]&(uint64(1)<<(localID&63)) != 0
}

func residentBucketEntryID(entry residentRouteEntry) (BucketID, bool) {
	if entry.cell == nil {
		return 0, false
	}
	bucket := BucketID(uint32(entry.cell.meta.Load() >> 32))
	_, _, ok := SplitTabletLocalIdentityBucket(uint32(bucket))
	return bucket, ok
}

func residentBucketNibble(bucket BucketID, depth uint8) uint8 {
	return uint8(uint32(bucket) >> (28 - 4*depth) & 15)
}

// residentBucketBuild constructs mutable private nodes once, then publishes
// the completed immutable image. Input order is irrelevant and duplicates are
// rejected rather than silently replacing an entry.
func residentBucketBuild(entries []residentRouteEntry) (*residentBucketIndex, error) {
	if len(entries) == 1 {
		bucket, ok := residentBucketEntryID(entries[0])
		if !ok {
			return nil, fmt.Errorf("%w: resident bucket entry", ErrInvalidWrite)
		}
		return singleResidentBucket(bucket, entries[0]), nil
	}
	index := &residentBucketIndex{}
	if len(entries) == 0 {
		return index, nil
	}
	index.root = &residentBucketBranch{}
	for _, entry := range entries {
		bucket, ok := residentBucketEntryID(entry)
		if !ok {
			return nil, fmt.Errorf("%w: resident bucket entry", ErrInvalidWrite)
		}
		node := index.root
		for depth := uint8(0); depth < 7; depth++ {
			nibble := residentBucketNibble(bucket, depth)
			if node.child[nibble] == nil {
				node.child[nibble] = &residentBucketBranch{}
			}
			node = node.child[nibble]
			if depth == 4 {
				if node.locals == nil {
					node.locals = &residentTabletLocalSet{}
				}
				_, localID, _ := SplitTabletLocalIdentityBucket(uint32(bucket))
				node.locals.words[localID>>6] |= uint64(1) << (localID & 63)
			}
		}
		if node.leaf == nil {
			node.leaf = &residentBucketLeaf{}
		}
		slot := residentBucketNibble(bucket, 7)
		bit := uint16(1) << slot
		if node.leaf.present&bit != 0 {
			return nil, fmt.Errorf("%w: duplicate resident bucket %d", ErrInvalidWrite, bucket)
		}
		node.leaf.present |= bit
		node.leaf.entry[slot] = entry
		index.count++
		if !index.hasMax || bucket > index.maximum {
			index.maximum, index.hasMax = bucket, true
		}
	}
	residentBucketFinalizeBytes(index.root)
	return index, nil
}

func (index *residentBucketIndex) lookup(bucket BucketID) (residentRouteEntry, bool) {
	if index != nil && index.dense != nil {
		if bucket > index.maximum {
			return residentRouteEntry{}, false
		}
		return index.dense.entries[bucket], true
	}
	if index != nil && index.single != nil {
		if bucket == index.maximum {
			return index.single.entries[0], true
		}
		return residentRouteEntry{}, false
	}
	if index == nil || index.root == nil {
		return residentRouteEntry{}, false
	}
	id := uint32(bucket)
	node := index.root
	if node = node.child[(id>>28)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>24)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>20)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>16)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>12)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>8)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	if node = node.child[(id>>4)&15]; node == nil {
		return residentRouteEntry{}, false
	}
	leaf := node.leaf
	if leaf == nil {
		return residentRouteEntry{}, false
	}
	slot := id & 15
	if leaf.present&(uint16(1)<<slot) == 0 {
		return residentRouteEntry{}, false
	}
	return leaf.entry[slot], true
}

func (index *residentBucketIndex) tabletLocals(tabletID uint32) (*residentTabletLocalSet, bool) {
	if index != nil && index.dense != nil {
		if tabletID != 0 {
			return nil, false
		}
		return &index.dense.locals, true
	}
	if index != nil && index.single != nil {
		if uint32(index.maximum)>>TabletLocalIdentityLocalBits == tabletID {
			return index.single.locals, true
		}
		return nil, false
	}
	if index == nil || index.root == nil || tabletID >= TabletLocalIdentityTabletCount {
		return nil, false
	}
	node := index.root
	prefix := BucketID(tabletID << TabletLocalIdentityLocalBits)
	for depth := uint8(0); depth < 5; depth++ {
		node = node.child[residentBucketNibble(prefix, depth)]
		if node == nil {
			return nil, false
		}
	}
	return node.locals, node.locals != nil
}

// replaceBucket path-copies once for a split within the same radix leaf.
// set creates a private branch at every level, including the terminal leaf.
// Only replace an existing entry with the same fence size so subtree byte
// accounting and the tablet-local membership bitmap stay unchanged.
func (index *residentBucketIndex) replaceBucket(old BucketID, repl []residentRouteEntry) *residentBucketIndex {
	if index != nil && index.dense != nil {
		if prev, ok := index.lookup(old); ok {
			return index.replaceMany([]residentRouteEntry{prev}, repl)
		}
		return index.replaceMany(nil, repl)
	}
	if len(repl) > 0 && mustResidentCellBucket(repl[0].cell) == old {
		if len(repl) == 2 && index != nil && index.single == nil {
			right := mustResidentCellBucket(repl[1].cell)
			if right != old && right>>4 == old>>4 {
				if prev, ok := index.lookup(old); ok && len(prev.fence) == len(repl[0].fence) {
					next, err := index.set(right, repl[1])
					if err == nil {
						branch := next.root
						for depth := uint8(0); depth < 7; depth++ {
							branch = branch.child[residentBucketNibble(old, depth)]
						}
						branch.leaf.entry[residentBucketNibble(old, 7)] = repl[0]
						return next
					}
				}
			}
		}
	} else {
		index, _ = index.delete(old)
	}
	for _, entry := range repl {
		index, _ = index.set(mustResidentCellBucket(entry.cell), entry)
	}
	return index
}

func (index *residentBucketIndex) set(bucket BucketID, entry residentRouteEntry) (*residentBucketIndex, error) {
	entryBucket, ok := residentBucketEntryID(entry)
	if !ok || entryBucket != bucket {
		return nil, fmt.Errorf("%w: resident bucket set identity", ErrInvalidWrite)
	}
	if indexCount(index) == 0 || index.count == 1 && index.maximum == bucket {
		return singleResidentBucket(bucket, entry), nil
	}
	if index.dense != nil {
		return index.replaceMany(nil, []residentRouteEntry{entry}), nil
	}
	if index.single != nil {
		return residentBucketBuild([]residentRouteEntry{index.single.entries[0], entry})
	}
	_, existed := index.lookup(bucket)
	// Within tablet zero the five upper radix levels have only
	// one child. Copy the common spine together without retaining
	// siblings from unrelated persistent versions.
	var root *residentBucketBranch
	var next *residentBucketIndex
	if uint32(bucket) < TabletLocalIdentityLocalCount && (index == nil || uint32(index.maximum) < TabletLocalIdentityLocalCount) {
		image := new(struct {
			index  residentBucketIndex
			spine  [6]residentBucketBranch
			locals residentTabletLocalSet
		})
		next = &image.index
		spine := &image.spine
		prev := indexRoot(index)
		for i := 0; i < 5; i++ {
			spine[i].child[0] = &spine[i+1]
			if prev != nil {
				prev = prev.child[0]
			}
		}
		fillResidentBucketBranch(&spine[5], prev, bucket, entry, 5, &image.locals)
		for i := 4; i >= 0; i-- {
			residentBucketRecountBytes(&spine[i])
		}
		root = &spine[0]
	} else {
		root = residentBucketSet(indexRoot(index), bucket, entry, 0)
		next = new(residentBucketIndex)
	}
	*next = residentBucketIndex{root: root, count: indexCount(index), maximum: bucket, hasMax: true}
	if existed {
		next.maximum, next.hasMax = index.maximum, index.hasMax
	} else if index != nil && index.hasMax && index.maximum > bucket {
		next.maximum = index.maximum
	}
	if !existed {
		next.count++
	}
	return next, nil
}

func indexRoot(index *residentBucketIndex) *residentBucketBranch {
	if index == nil {
		return nil
	}
	return index.root
}
func indexCount(index *residentBucketIndex) int {
	if index == nil {
		return 0
	}
	return index.count
}

// A terminal branch and its leaf always have the same lifetime.
func newResidentBucketTerminal(node *residentBucketBranch) *residentBucketBranch {
	pair := new(struct {
		branch residentBucketBranch
		leaf   residentBucketLeaf
	})
	if node != nil && node.leaf != nil {
		pair.leaf = *node.leaf
	}
	pair.branch.leaf = &pair.leaf
	return &pair.branch
}

func residentBucketSet(node *residentBucketBranch, bucket BucketID, entry residentRouteEntry, depth uint8) *residentBucketBranch {
	if depth == 7 {
		next := newResidentBucketTerminal(node)
		slot := residentBucketNibble(bucket, 7)
		next.leaf.present |= uint16(1) << slot
		next.leaf.entry[slot] = entry
		residentBucketRecountBytes(next)
		return next
	}
	var locals *residentTabletLocalSet
	if depth == 5 {
		locals = new(residentTabletLocalSet)
	}
	return fillResidentBucketBranch(new(residentBucketBranch), node, bucket, entry, depth, locals)
}

func fillResidentBucketBranch(next, node *residentBucketBranch, bucket BucketID, entry residentRouteEntry, depth uint8, set *residentTabletLocalSet) *residentBucketBranch {
	if node != nil {
		*next = *node
	}
	if depth == 5 {
		if next.locals != nil {
			*set = *next.locals
		}
		_, localID, _ := SplitTabletLocalIdentityBucket(uint32(bucket))
		set.words[localID>>6] |= uint64(1) << (localID & 63)
		next.locals = set
	}
	nibble := residentBucketNibble(bucket, depth)
	next.child[nibble] = residentBucketSet(next.child[nibble], bucket, entry, depth+1)
	residentBucketRecountBytes(next)
	return next
}

func (index *residentBucketIndex) delete(bucket BucketID) (*residentBucketIndex, bool) {
	prev, ok := index.lookup(bucket)
	if !ok {
		return index, false
	}
	if index.dense != nil {
		return index.replaceMany([]residentRouteEntry{prev}, nil), true
	}
	if index.single != nil {
		return &residentBucketIndex{}, true
	}
	root := residentBucketDelete(index.root, bucket, 0)
	next := &residentBucketIndex{root: root, count: index.count - 1, maximum: index.maximum, hasMax: index.hasMax}
	if next.count == 0 {
		next.maximum, next.hasMax = 0, false
	} else if bucket == index.maximum {
		next.maximum, next.hasMax = residentBucketMaximum(root, 0, 0)
	}
	return next.compactSingle(), true
}

// Return to the direct representation after a merge removes the last sibling.
func (index *residentBucketIndex) compactSingle() *residentBucketIndex {
	if index.count == 1 {
		if entry, ok := index.lookup(index.maximum); ok {
			return singleResidentBucket(index.maximum, entry)
		}
	}
	return index
}

func residentBucketDelete(node *residentBucketBranch, bucket BucketID, depth uint8) *residentBucketBranch {
	if node == nil {
		return nil
	}
	next := *node
	if depth == 5 && next.locals != nil {
		set := *next.locals
		_, localID, _ := SplitTabletLocalIdentityBucket(uint32(bucket))
		set.words[localID>>6] &^= uint64(1) << (localID & 63)
		if residentTabletLocalEmpty(&set) {
			next.locals = nil
		} else {
			next.locals = &set
		}
	}
	if depth == 7 {
		leaf := *next.leaf
		slot := residentBucketNibble(bucket, 7)
		leaf.present &^= uint16(1) << slot
		leaf.entry[slot] = residentRouteEntry{}
		if leaf.present == 0 {
			return nil
		}
		next.leaf = &leaf
		residentBucketRecountBytes(&next)
		return &next
	}
	nibble := residentBucketNibble(bucket, depth)
	next.child[nibble] = residentBucketDelete(next.child[nibble], bucket, depth+1)
	if next.leaf == nil && next.locals == nil {
		for _, child := range next.child {
			if child != nil {
				residentBucketRecountBytes(&next)
				return &next
			}
		}
		return nil
	}
	residentBucketRecountBytes(&next)
	return &next
}

func residentTabletLocalEmpty(set *residentTabletLocalSet) bool {
	for _, word := range set.words {
		if word != 0 {
			return false
		}
	}
	return true
}

func residentBucketMaximum(node *residentBucketBranch, depth uint8, prefix uint32) (BucketID, bool) {
	if node == nil {
		return 0, false
	}
	if depth == 7 {
		if node.leaf == nil || node.leaf.present == 0 {
			return 0, false
		}
		slot := 15 - bits.LeadingZeros16(node.leaf.present)
		return BucketID(prefix | uint32(slot)), true
	}
	for nibble := 15; nibble >= 0; nibble-- {
		if node.child[nibble] != nil {
			return residentBucketMaximum(node.child[nibble], depth+1,
				prefix|uint32(nibble)<<uint(28-4*depth))
		}
	}
	return 0, false
}

func (index *residentBucketIndex) max() (BucketID, bool) {
	if index == nil {
		return 0, false
	}
	return index.maximum, index.hasMax
}

func (index *residentBucketIndex) retainedBytes() int {
	if index == nil {
		return 0
	}
	// The radix root already tracks its subtree. Direct images share
	// the route block or include their only entry in the image.
	if index.dense != nil {
		return int(unsafe.Sizeof(*index.dense))
	}
	if index.single != nil {
		size := int(unsafe.Sizeof(residentSingleIndex{}))
		if index.single.locals != &firstResidentLocal {
			size += int(unsafe.Sizeof(firstResidentLocal))
		}
		return size
	}
	if index.root == nil {
		return 0
	}
	return int(unsafe.Sizeof(*index)) + residentBucketOwnedBytes(index.root)
}

func residentBucketOwnedBytes(node *residentBucketBranch) int {
	if node == nil {
		return 0
	}
	return node.bytes
}

// residentBucketFinalizeBytes visits the private bulk-built tree once before
// publication. Persistent edits recount only their fixed-depth copied path.
func residentBucketFinalizeBytes(node *residentBucketBranch) int {
	if node == nil {
		return 0
	}
	for _, child := range node.child {
		residentBucketFinalizeBytes(child)
	}
	return residentBucketRecountBytes(node)
}

func residentBucketRecountBytes(node *residentBucketBranch) int {
	total := int(unsafe.Sizeof(*node))
	if node.leaf != nil {
		total += int(unsafe.Sizeof(*node.leaf))
	}
	if node.locals != nil {
		total += int(unsafe.Sizeof(*node.locals))
	}
	for _, child := range node.child {
		if child != nil {
			total += child.bytes
		}
	}
	node.bytes = total
	return total
}

// replaceMany removes old and inserts repl as one persistent edit. Every
// branch on a touched path is copied once per batch, not once per entry, so
// replacing a tablet's k leaves costs O(k) node edits, not O(k * depth)
// copies.
func (index *residentBucketIndex) replaceMany(old, repl []residentRouteEntry) *residentBucketIndex {
	batch := new(residentBucketBatch)
	own := func(node *residentBucketBranch) *residentBucketBranch {
		if node != nil && node.owner == batch {
			return node
		}
		next := &residentBucketBranch{owner: batch}
		if node != nil {
			next.child = node.child
			if node.leaf != nil {
				leaf := *node.leaf
				next.leaf = &leaf
			}
			if node.locals != nil {
				locals := *node.locals
				next.locals = &locals
			}
		}
		return next
	}
	var root *residentBucketBranch
	if index != nil && index.dense != nil {
		root = index.dense.seed(batch)
	} else {
		root = own(indexRoot(index))
	}
	count := indexCount(index)
	edit := func(bucket BucketID, entry residentRouteEntry, insert bool) {
		node := root
		for depth := uint8(0); depth < 7; depth++ {
			nibble := residentBucketNibble(bucket, depth)
			child := node.child[nibble]
			if child == nil && !insert {
				return
			}
			child = own(child)
			node.child[nibble] = child
			node = child
			if depth == 4 {
				_, localID, _ := SplitTabletLocalIdentityBucket(uint32(bucket))
				if insert {
					if node.locals == nil {
						node.locals = &residentTabletLocalSet{}
					}
					node.locals.words[localID>>6] |= uint64(1) << (localID & 63)
				} else if node.locals != nil {
					node.locals.words[localID>>6] &^= uint64(1) << (localID & 63)
				}
			}
		}
		if node.leaf == nil {
			if !insert {
				return
			}
			node.leaf = &residentBucketLeaf{}
		}
		bit := uint16(1) << residentBucketNibble(bucket, 7)
		present := node.leaf.present&bit != 0
		if insert {
			if !present {
				count++
			}
			node.leaf.present |= bit
			node.leaf.entry[residentBucketNibble(bucket, 7)] = entry
		} else if present {
			count--
			node.leaf.present &^= bit
			node.leaf.entry[residentBucketNibble(bucket, 7)] = residentRouteEntry{}
		}
	}
	// A singleton has no radix root. Seed the private batch directly.
	if index != nil && index.single != nil {
		count = 0
		edit(index.maximum, index.single.entries[0], true)
	}
	for _, entry := range old {
		edit(mustResidentCellBucket(entry.cell), residentRouteEntry{}, false)
	}
	for _, entry := range repl {
		edit(mustResidentCellBucket(entry.cell), entry, true)
	}
	root = residentBucketSettle(root, batch)
	next := &residentBucketIndex{root: root, count: count}
	next.maximum, next.hasMax = residentBucketMaximum(root, 0, 0)
	return next.compactSingle()
}

// residentBucketSettle prunes the batch's emptied private nodes and recounts
// their bytes. Shared nodes keep their counts.
func residentBucketSettle(node *residentBucketBranch, batch *residentBucketBatch) *residentBucketBranch {
	if node == nil || node.owner != batch {
		return node
	}
	empty := true
	for i, child := range node.child {
		if child == nil {
			continue
		}
		node.child[i] = residentBucketSettle(child, batch)
		if node.child[i] != nil {
			empty = false
		}
	}
	if node.leaf != nil && node.leaf.present == 0 {
		node.leaf = nil
	}
	if node.locals != nil && residentTabletLocalEmpty(node.locals) {
		node.locals = nil
	}
	if empty && node.leaf == nil && node.locals == nil {
		return nil
	}
	residentBucketRecountBytes(node)
	return node
}

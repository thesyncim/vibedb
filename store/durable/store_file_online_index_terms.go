package durable

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	mathbits "math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/cores"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// An online index build reads the leaves, orders their terms and encodes the
// index's leaves on all cores. None of these steps holds the writer for longer
// than it takes to pin a few leaves.

const (
	// onlineIndexLeavesPerWorker is how many leaves the build pins per core.
	onlineIndexLeavesPerWorker = 4
	// onlineIndexRangePostings is how many postings are worth ordering apart
	// from the others.
	onlineIndexRangePostings = 4 << 10
	// onlineIndexRangesPerWorker evens out ranges of different sizes.
	onlineIndexRangesPerWorker = 4
)

// onlineIndexPosting names the rows of one tile of a leaf that have a term.
type onlineIndexPosting struct {
	bits     uint64
	key      uint32 // in the bucket's keys
	keyLen   uint16
	quadrant uint8
}

// onlineIndexBucket is what one leaf contributes to the index. Its postings
// are in order of term, then tile. Those of one term share its key's bytes.
type onlineIndexBucket struct {
	ref            storeio.PageRef
	overlayVersion uint64
	live           [4]uint64
	postings       []onlineIndexPosting
	keys           []byte
}

func (b *onlineIndexBucket) key(p *onlineIndexPosting) []byte {
	return b.keys[p.key : p.key+uint32(p.keyLen) : p.key+uint32(p.keyLen)]
}

// termRows returns how many rows of the bucket have term.
func (b *onlineIndexBucket) termRows(term string) (rows int) {
	at, _ := slices.BinarySearchFunc(b.postings, byteview.Bytes(term), func(p onlineIndexPosting, term []byte) int {
		return bytes.Compare(b.key(&p), term)
	})
	for ; at < len(b.postings) && string(b.key(&b.postings[at])) == term; at++ {
		rows += mathbits.OnesCount64(b.postings[at].bits)
	}
	return rows
}

func (b *onlineIndexBucket) fillContribution(dst *exactBucketIndexContribution) {
	dst.reset()
	for walk := b.walk(); walk.next(); {
		dst.masks[dst.intern(walk.key, len(b.postings), len(dst.masks)+1)] = walk.masks
	}
}

// onlineIndexTermWalk visits the terms of a bucket in order.
type onlineIndexTermWalk struct {
	bucket *onlineIndexBucket
	at     int
	key    []byte
	masks  [4]uint64
}

func (b *onlineIndexBucket) walk() onlineIndexTermWalk { return onlineIndexTermWalk{bucket: b} }

func (w *onlineIndexTermWalk) next() bool {
	postings := w.bucket.postings
	if w.at == len(postings) {
		return false
	}
	first := &postings[w.at]
	w.key, w.masks = w.bucket.key(first), [4]uint64{}
	for ; w.at < len(postings) && postings[w.at].key == first.key; w.at++ {
		w.masks[postings[w.at].quadrant] = postings[w.at].bits
	}
	return true
}

func (w *onlineIndexTermWalk) rows() (rows int) {
	for _, bits := range w.masks {
		rows += mathbits.OnesCount64(bits)
	}
	return rows
}

// onlineIndexScratch collects the rows of one leaf.
type onlineIndexScratch struct {
	rows     []onlineIndexPosting
	keys     []byte
	overflow []byte
	value    []byte
	splitKey []byte
	paths    []storeio.UnifiedHoleResolver // of the index's columns
	refs     storeio.CompactColumnRefs
}

func (s *onlineIndexScratch) reset() { s.rows, s.keys = s.rows[:0], s.keys[:0] }

func (s *onlineIndexScratch) add(key []byte, slot uint8) {
	s.rows = append(s.rows, onlineIndexPosting{
		bits: 1 << (slot & 63), key: uint32(len(s.keys)), keyLen: uint16(len(key)), quadrant: slot >> 6,
	})
	s.keys = append(s.keys, key...)
}

// postings returns the rows as a bucket keeps them.
func (s *onlineIndexScratch) postings() ([]onlineIndexPosting, []byte) {
	if len(s.rows) == 0 {
		return nil, nil
	}
	key := func(p *onlineIndexPosting) []byte { return s.keys[p.key : p.key+uint32(p.keyLen)] }
	slices.SortFunc(s.rows, func(a, b onlineIndexPosting) int {
		if order := bytes.Compare(key(&a), key(&b)); order != 0 {
			return order
		}
		return cmp.Compare(a.quadrant, b.quadrant)
	})
	count, size := 0, 0
	for i := range s.rows {
		row := &s.rows[i]
		if i != 0 {
			last := &s.rows[count-1]
			if bytes.Equal(key(last), key(row)) {
				if last.quadrant == row.quadrant {
					last.bits |= row.bits
					continue
				}
				row.key = last.key
			} else {
				size += int(row.keyLen)
			}
		} else {
			size = int(row.keyLen)
		}
		s.rows[count] = *row
		count++
	}
	postings, keys := make([]onlineIndexPosting, count), make([]byte, 0, size)
	for i := range postings {
		postings[i] = s.rows[i]
		if i != 0 && s.rows[i].key == s.rows[i-1].key {
			postings[i].key = postings[i-1].key
			continue
		}
		postings[i].key = uint32(len(keys))
		keys = append(keys, key(&s.rows[i])...)
	}
	return postings, keys
}

// scanColumns adds the terms of a leaf without waiting rows from its columns. It
// reports false when it needs the leaf's documents.
func (b *onlineIndexBuild) scanColumns(
	stripe *storeio.CompactPrimaryStripeView, live *[4]uint64, work *onlineIndexScratch,
) (bool, error) {
	if work.paths == nil {
		work.paths = make([]storeio.UnifiedHoleResolver, b.exact.N)
		for i := range work.paths {
			if err := work.paths[i].SetPath([]byte(b.exact.Specs[i])); err != nil {
				return false, nil // It is not a path to a field.
			}
		}
	}
	var columns [store.MaxIndexColumns]storeio.CompactScalarColumn
	count := len(work.paths)
	for i := range work.paths {
		column, ok := stripe.OpenScalarColumn(&work.paths[i], &work.refs)
		if !ok {
			return false, nil
		}
		if columns[i] = column; column.Absent() {
			if b.unique {
				return false, nil // The later fields must be scalars all the same.
			}
			count = min(count, i) // A term ends before the first field that a row lacks.
		}
	}
	var (
		components [store.MaxIndexColumns]storeio.IndexTermComponent
		ends       [store.MaxIndexColumns]int
		term       [storeio.IndexTermMaxKeyBytes]byte
	)
	for row := range stripe.Len() {
		slot, ok := stripe.PostingSlot(row)
		if !ok {
			return false, storeio.ErrPrimaryExactIndexCorrupt
		}
		live[slot>>6] |= 1 << (slot & 63)
		if count == 0 {
			continue
		}
		values := work.value[:0]
		for i := range count {
			if values, ok = columns[i].AppendValue(values, row); !ok {
				return false, storeio.ErrPrimaryExactIndexCorrupt
			}
			ends[i] = len(values)
		}
		work.value = values
		start := 0
		for i, end := range ends[:count] {
			component := &components[i]
			component.Direction, component.JSON = storeio.IndexTermAscending, values[start:end:end]
			switch start = end; component.JSON[0] {
			case 'n':
				component.Kind = storeio.IndexTermNull
			case 't', 'f':
				component.Kind = storeio.IndexTermBool
			case '"':
				component.Kind = storeio.IndexTermString
			case '{', '[':
				return false, nil
			default:
				component.Kind = storeio.IndexTermNumber
			}
		}
		key, ok := storeio.AppendIndexTermKey(term[:0], components[:count])
		if !ok {
			return false, nil // The scan of the documents says what is wrong.
		}
		work.add(key, slot)
	}
	return true, nil
}

// eachInParallel calls do(worker, i) for every i below count and returns the
// first error.
func eachInParallel(workers, count int, do func(worker, i int) error) error {
	workers = min(workers, count)
	if workers <= 1 {
		for i := range count {
			if err := do(0, i); err != nil {
				return err
			}
		}
		return nil
	}
	var (
		next   atomic.Int64
		group  sync.WaitGroup
		once   sync.Once
		failed error
	)
	run := func(worker int) {
		for {
			i := int(next.Add(1)) - 1
			if i >= count {
				return
			}
			if err := do(worker, i); err != nil {
				once.Do(func() { failed = err })
				next.Store(int64(count))
				return
			}
		}
	}
	for worker := 1; worker < workers; worker++ {
		group.Go(func() { run(worker) })
	}
	run(0)
	group.Wait()
	return failed
}

// scanSettled scans the leaves that a pin alone keeps as they are: those with
// no waiting row and no value on other pages. The writer is held only to pin
// them.
func (b *onlineIndexBuild) scanSettled(ctx context.Context, c *Table, owner indexDDLOwner) error {
	workers := cores.Count()
	type pinnedLeaf struct {
		lease  storeio.PageLease
		route  storeio.ResidentPrimaryRoute
		bucket onlineIndexBucket
	}
	leaves := make([]pinnedLeaf, 0, workers*onlineIndexLeavesPerWorker)
	scratch := make([]onlineIndexScratch, workers)
	for rank, more := 0, true; more; {
		if err := ctx.Err(); err != nil {
			return err
		}
		owner.lock(c)
		state, router, overlay := c.state.Load(), c.primaryRouter.Load(), c.overlay()
		if c.closed || state == nil || router == nil {
			owner.unlock(c)
			return ErrClosed
		}
		leaves = leaves[:0]
		for checked := 0; checked < onlineIndexRouteCheckBudget && len(leaves) < cap(leaves); checked++ {
			route, ok := router.RouteAtRank(rank)
			if more = ok; !ok {
				break
			}
			rank++
			if overlay != nil && overlay.bucketVersion(route.Bucket, state.root.Generation) != 0 {
				continue
			}
			lease, err := router.AcquireLeaf(c.cache, route)
			if err != nil {
				// The pass that holds the writer reports it, if it lasts.
				rank--
				more = len(leaves) != 0
				break
			}
			stripe, ok := storeio.AdmittedCachedCompactPrimaryStripe(
				lease.Header(), lease.Payload(), state.root.StoreID, route.Bucket,
			)
			if !ok || stripe.HasOverflowRows() || stripe.Len() > storeio.CommonPrimaryLeafWideSlots {
				lease.Release()
				continue
			}
			leaves = append(leaves, pinnedLeaf{lease: lease, route: route})
		}
		owner.unlock(c)
		err := eachInParallel(workers, len(leaves), func(worker, i int) (err error) {
			leaf := &leaves[i]
			leaf.bucket, err = b.scanLeaf(c, state, &leaf.lease, leaf.route, nil, &scratch[worker])
			return err
		})
		for i := range leaves {
			leaves[i].lease.Release()
			b.buckets[leaves[i].route.Bucket] = leaves[i].bucket
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// onlineIndexItem is one posting of one bucket. prefix is the start of its key
// after the bytes that all keys of its range share.
type onlineIndexItem struct {
	prefix uint64
	bits   uint64
	key    uint32 // in the range's keys
	keyLen uint32
	tile   uint32
}

// onlineIndexRange lists postings in order of term, then tile. It has its own
// copy of their keys: in the buckets each would be a cache miss.
type onlineIndexRange struct {
	items []onlineIndexItem
	keys  []byte
}

func (r *onlineIndexRange) key(item *onlineIndexItem) []byte {
	return r.keys[item.key : item.key+item.keyLen : item.key+item.keyLen]
}

// termEnd returns the end of the run of items with the term of items[at].
func (r *onlineIndexRange) termEnd(at int) int {
	first, key := &r.items[at], r.key(&r.items[at])
	end := at + 1
	for end < len(r.items) && r.items[end].prefix == first.prefix && bytes.Equal(r.key(&r.items[end]), key) {
		end++
	}
	return end
}

// onlineIndexOrder has the postings of all buckets in ranges that follow each
// other and do not share a term.
type onlineIndexOrder struct {
	ids     []storeio.BucketID
	buckets []onlineIndexBucket
	ranges  []onlineIndexRange
}

func orderOnlineIndex(buckets map[storeio.BucketID]onlineIndexBucket) (*onlineIndexOrder, error) {
	workers := cores.Count()
	order := &onlineIndexOrder{ids: make([]storeio.BucketID, 0, len(buckets))}
	for id := range buckets {
		order.ids = append(order.ids, id)
	}
	slices.Sort(order.ids)
	order.buckets = make([]onlineIndexBucket, len(order.ids))
	total := 0
	for i, id := range order.ids {
		order.buckets[i] = buckets[id]
		total += len(order.buckets[i].postings)
	}
	if total == 0 {
		return order, nil
	}
	bounds := order.rangeBounds(min(workers*onlineIndexRangesPerWorker, total/onlineIndexRangePostings+1), total)

	// Each bucket is in order, so a range takes one run of it.
	starts := make([]uint32, len(order.buckets)*(len(bounds)+2))
	at := func(source int) []uint32 { return starts[source*(len(bounds)+2):][:len(bounds)+2] }
	_ = eachInParallel(workers, len(order.buckets), func(_, source int) error {
		bucket, runs := &order.buckets[source], at(source)
		from := 0
		for i, bound := range bounds {
			n, _ := slices.BinarySearchFunc(bucket.postings[from:], bound, func(p onlineIndexPosting, bound []byte) int {
				return bytes.Compare(bucket.key(&p), bound)
			})
			from += n
			runs[i+1] = uint32(from)
		}
		runs[len(bounds)+1] = uint32(len(bucket.postings))
		return nil
	})
	order.ranges = make([]onlineIndexRange, len(bounds)+1)
	return order, eachInParallel(workers, len(order.ranges), func(_, r int) error {
		count, size := 0, 0
		var low, high []byte
		for source := range order.buckets {
			first, end := at(source)[r], at(source)[r+1]
			if first == end {
				continue
			}
			count += int(end - first)
			bucket := &order.buckets[source]
			last := &bucket.postings[end-1]
			size += int(last.key) + int(last.keyLen) - int(bucket.postings[first].key)
			if key := bucket.key(&bucket.postings[first]); low == nil || bytes.Compare(key, low) < 0 {
				low = key
			}
			if key := bucket.key(last); high == nil || bytes.Compare(key, high) > 0 {
				high = key
			}
		}
		shared := 0
		for shared < min(len(low), len(high)) && low[shared] == high[shared] {
			shared++
		}
		if uint64(size) > math.MaxUint32 {
			return fmt.Errorf("%w: exact terms of one range", storeio.ErrInvalidWrite)
		}
		part := onlineIndexRange{items: make([]onlineIndexItem, 0, count), keys: make([]byte, 0, size)}
		for source := range order.buckets {
			first, end := at(source)[r], at(source)[r+1]
			if first == end {
				continue
			}
			bucket := &order.buckets[source]
			last := &bucket.postings[end-1]
			from := bucket.postings[first].key
			moved := uint32(len(part.keys))
			part.keys = append(part.keys, bucket.keys[from:last.key+uint32(last.keyLen)]...)
			for i := first; i < end; i++ {
				posting := &bucket.postings[i]
				item := onlineIndexItem{
					bits: posting.bits, key: posting.key - from + moved, keyLen: uint32(posting.keyLen),
					tile: uint32(order.ids[source])<<2 | uint32(posting.quadrant),
				}
				var prefix [8]byte
				copy(prefix[:], part.key(&item)[shared:])
				item.prefix = binary.BigEndian.Uint64(prefix[:])
				part.items = append(part.items, item)
			}
		}
		slices.SortFunc(part.items, func(a, b onlineIndexItem) int {
			if a.prefix != b.prefix {
				return cmp.Compare(a.prefix, b.prefix)
			}
			if n := bytes.Compare(part.key(&a), part.key(&b)); n != 0 {
				return n
			}
			return cmp.Compare(a.tile, b.tile)
		})
		order.ranges[r] = part
		return nil
	})
}

// rangeBounds returns up to count-1 keys that divide the postings into ranges
// of about the same size.
func (o *onlineIndexOrder) rangeBounds(count, total int) [][]byte {
	if count < 2 {
		return nil
	}
	step := max(1, total/(count*64))
	sample := make([][]byte, 0, total/step+1)
	skip := 0
	for i := range o.buckets {
		bucket := &o.buckets[i]
		for ; skip < len(bucket.postings); skip += step {
			sample = append(sample, bucket.key(&bucket.postings[skip]))
		}
		skip -= len(bucket.postings)
	}
	slices.SortFunc(sample, bytes.Compare)
	bounds := make([][]byte, 0, count-1)
	for i := 1; i < count; i++ {
		bound := sample[i*len(sample)/count]
		if len(bounds) == 0 || !bytes.Equal(bounds[len(bounds)-1], bound) {
			bounds = append(bounds, bound)
		}
	}
	return bounds
}

// onlineIndexTermRun is a run of terms on the way into leaves.
type onlineIndexTermRun struct {
	terms    []storeio.IndexTermLeafTerm
	postings []storeio.IndexTermLeafPosting
}

// eachRun passes the terms of the range to do, from one run cut to the next.
// The first run may continue one of the range before, and then does not start at
// a cut. A run is overwritten by the next one, so do keeps only the last or one
// that it empties.
func (r *onlineIndexRange) eachRun(
	storeID [16]byte, hasLive func(tileID uint32) bool, do func(run *onlineIndexTermRun, cut, last bool) error,
) error {
	var run onlineIndexTermRun
	cut := false // the run starts at one
	for at := 0; at < len(r.items); {
		// The scan has just encoded the key.
		record := storeio.AdmittedIndexTermKeyRecord(storeID, r.key(&r.items[at]))
		if storeio.IndexTermLeafRunCut(record.RouteHash) {
			if len(run.terms) != 0 {
				if err := do(&run, cut, false); err != nil {
					return err
				}
				run.terms, run.postings = run.terms[:0], run.postings[:0]
			}
			cut = true
		}
		end, first := r.termEnd(at), len(run.postings)
		for i := at; i < end; i++ {
			item := &r.items[i]
			if !hasLive(item.tile) {
				return storeio.ErrPrimaryExactIndexCorrupt
			}
			// Ordered-primary postings are chunk-0-only by construction.
			// Supplying that fact lets the canonical leaf builder choose
			// its direct codec without materializing a component payload,
			// exactly like the streamed checkpoint fold.
			run.postings = append(run.postings, storeio.IndexTermLeafPosting{
				Posting: storeio.TermPosting{TileID: item.tile, Rows: uint16(mathbits.OnesCount64(item.bits))},
				Live:    &primaryExactChunk0LiveSentinel, Chunk0Bits: item.bits, Chunk0Only: true,
			})
		}
		run.terms = append(run.terms, storeio.IndexTermLeafTerm{
			Key: record, Postings: run.postings[first:len(run.postings):len(run.postings)],
		})
		at = end
	}
	if len(run.terms) == 0 {
		return nil
	}
	return do(&run, cut, true)
}

// cutLeaves encodes the index's leaves and appends them to out. A leaf always
// starts at a run cut, so the runs of a range give the same leaves wherever
// they are cut. Only the last run of a range may go on in the next one.
func (b *onlineIndexBuild) cutLeaves(
	c *Table, fresh *primaryExactEpoch, out []primaryExactLeaf,
) ([]primaryExactLeaf, error) {
	order := b.order
	if b.order = nil; order == nil {
		var err error
		if order, err = orderOnlineIndex(b.buckets); err != nil {
			return nil, err
		}
	}
	budget := storeio.IndexTermLeafPackCutBudget(uint32(c.options.MaxPageSize))
	parts := make([]struct {
		head, tail []storeio.IndexTermLeafTerm
		leaves     []primaryExactLeaf
	}, len(order.ranges))
	hasLive := func(tileID uint32) bool {
		_, ok := fresh.live.lookupWord(tileID)
		return ok
	}
	if err := eachInParallel(cores.Count(), len(parts), func(_, r int) (err error) {
		part := &parts[r]
		return order.ranges[r].eachRun(c.storeID, hasLive, func(run *onlineIndexTermRun, cut, last bool) (err error) {
			switch {
			case !cut:
				part.head, *run = run.terms, onlineIndexTermRun{}
			case last:
				part.tail = run.terms
			default:
				part.leaves, err = c.foldEmitCutLeaves(fresh, run.terms, budget, part.leaves, false)
			}
			return err
		})
	}); err != nil {
		return nil, err
	}
	var open []storeio.IndexTermLeafTerm
	for i := range parts {
		part := &parts[i]
		open = append(open, part.head...)
		if len(part.tail) == 0 {
			continue
		}
		if len(open) != 0 {
			var err error
			if out, err = c.foldEmitCutLeaves(fresh, open, budget, out, false); err != nil {
				return nil, err
			}
		}
		out, open = append(out, part.leaves...), part.tail
	}
	if len(open) == 0 {
		return out, nil
	}
	return c.foldEmitCutLeaves(fresh, open, budget, out, false)
}

// validateUnique checks that no term is on two rows, and notes which bucket has
// each. SQL unique constraints permit any number of rows when at least one
// compound component is NULL.
func (b *onlineIndexBuild) validateUnique() error {
	order, err := orderOnlineIndex(b.buckets)
	if err != nil {
		return err
	}
	duplicates := make([][]byte, len(order.ranges))
	if err := eachInParallel(cores.Count(), len(order.ranges), func(_, i int) error {
		r := &order.ranges[i]
		for at := 0; at < len(r.items); {
			item, end := &r.items[at], r.termEnd(at)
			key := r.key(item)
			arity, containsNull, valid := primaryExactTermArityAndNull(key)
			if !valid {
				return fmt.Errorf("%w: canonical exact term", storeio.ErrInvalidWrite)
			}
			if !containsNull && arity == int(b.exact.N) {
				if end-at > 1 || item.bits&(item.bits-1) != 0 {
					duplicates[i] = key
					return nil
				}
			}
			at = end
		}
		return nil
	}); err != nil {
		return err
	}
	for _, key := range duplicates {
		if key != nil {
			b.recordDuplicate(string(key))
			return fmt.Errorf("%w: duplicate canonical term", store.ErrUniqueIndexViolation)
		}
	}
	b.order, b.owners = order, onlineUniqueOwners{order: order}
	return nil
}

// onlineUniqueOwners names the bucket with each term that no two rows have:
// the one that the checked order says, unless the term moved since.
type onlineUniqueOwners struct {
	order *onlineIndexOrder
	moved map[string]storeio.BucketID
}

// onlineUniqueNoOwner marks a term that lost its row.
const onlineUniqueNoOwner = ^storeio.BucketID(0)

func (o *onlineUniqueOwners) get(term []byte) (storeio.BucketID, bool) {
	if bucket, ok := o.moved[string(term)]; ok {
		return bucket, bucket != onlineUniqueNoOwner
	}
	if o.order == nil {
		return 0, false
	}
	for i := range o.order.ranges {
		r := &o.order.ranges[i]
		if len(r.items) == 0 || bytes.Compare(r.key(&r.items[len(r.items)-1]), term) < 0 {
			continue
		}
		at, ok := slices.BinarySearchFunc(r.items, term, func(item onlineIndexItem, term []byte) int {
			return bytes.Compare(r.key(&item), term)
		})
		if !ok {
			return 0, false
		}
		return storeio.BucketID(r.items[at].tile >> 2), true
	}
	return 0, false
}

func (o *onlineUniqueOwners) set(term []byte, bucket storeio.BucketID) {
	if o.moved == nil {
		o.moved = make(map[string]storeio.BucketID)
	}
	o.moved[string(term)] = bucket
}

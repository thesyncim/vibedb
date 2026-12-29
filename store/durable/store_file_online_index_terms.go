package durable

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/cores"
	"github.com/thesyncim/vibetin/exacttrie"
)

// An online index build reads the leaves, orders their terms and encodes the
// index's leaves on all cores. None of these steps holds the writer for longer
// than it takes to pin a few leaves.

const (
	// onlineIndexLeavesPerWorker is how many leaves the build pins per core.
	onlineIndexLeavesPerWorker = 4
)

type (
	onlineIndexPosting  = exacttrie.Posting
	onlineIndexTermWalk = exacttrie.TermWalk
	onlineIndexItem     = exacttrie.Item
	onlineIndexRange    = exacttrie.Range
	onlineIndexTermRun  = exacttrie.TermRun
	onlineIndexOrder    = exacttrie.Order
)

// eachInParallel calls do(worker, i) for every i below count and returns the
// first error.
var eachInParallel = exacttrie.EachInParallel

// onlineIndexBucket is what one leaf contributes to the index. Its postings
// are in order of term, then tile. Those of one term share its key's bytes.
type onlineIndexBucket struct {
	ref            storeio.PageRef
	overlayVersion uint64
	live           [4]uint64
	postings       []onlineIndexPosting
	keys           []byte
}

func (b *onlineIndexBucket) asExactBucket(id storeio.BucketID) exacttrie.Bucket {
	return exacttrie.Bucket{ID: uint32(id), Postings: b.postings, Keys: b.keys}
}

func (b *onlineIndexBucket) key(p *onlineIndexPosting) []byte {
	eb := b.asExactBucket(0)
	return eb.Key(p)
}

// termRows returns how many rows of the bucket have term.
func (b *onlineIndexBucket) termRows(term string) int {
	eb := b.asExactBucket(0)
	return eb.TermRows([]byte(term))
}

func (b *onlineIndexBucket) fillContribution(dst *exactBucketIndexContribution) {
	dst.reset()
	for walk := b.walk(); walk.Next(); {
		dst.masks[dst.intern(walk.Key(), len(b.postings), len(dst.masks)+1)] = walk.Masks()
	}
}

func (b *onlineIndexBucket) walk() onlineIndexTermWalk {
	eb := b.asExactBucket(0)
	return eb.Walk()
}

// onlineIndexScratch collects the rows of one leaf.
type onlineIndexScratch struct {
	terms    exacttrie.BucketScratch
	overflow []byte
	value    []byte
	splitKey []byte
	paths    []storeio.UnifiedHoleResolver // of the index's columns
	refs     storeio.CompactColumnRefs
}

func (s *onlineIndexScratch) reset() { s.terms.Reset() }

func (s *onlineIndexScratch) add(key []byte, slot uint8) {
	s.terms.Add(key, slot)
}

// postings returns the rows as a bucket keeps them.
func (s *onlineIndexScratch) postings() ([]onlineIndexPosting, []byte) {
	return s.terms.Build()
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

func orderOnlineIndex(buckets map[storeio.BucketID]onlineIndexBucket) (*onlineIndexOrder, error) {
	in := make([]exacttrie.Bucket, 0, len(buckets))
	for id, b := range buckets {
		in = append(in, b.asExactBucket(id))
	}
	order, err := exacttrie.OrderBuckets(in)
	if errors.Is(err, exacttrie.ErrRangeOverflow) {
		return nil, fmt.Errorf("%w: exact terms of one range", storeio.ErrInvalidWrite)
	}
	return order, err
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
	}, len(order.Ranges))
	hasLive := func(tileID uint32) bool {
		_, ok := fresh.live.lookupWord(tileID)
		return ok
	}
	if err := eachInParallel(cores.Count(), len(parts), func(_, r int) (err error) {
		part := &parts[r]
		err = order.Ranges[r].EachRun(c.storeID, hasLive, func(run *onlineIndexTermRun, cut, last bool) (err error) {
			switch {
			case !cut:
				part.head, *run = run.Terms, onlineIndexTermRun{}
			case last:
				part.tail = run.Terms
			default:
				part.leaves, err = c.foldEmitCutLeaves(fresh, run.Terms, budget, part.leaves, false)
			}
			return err
		})
		if errors.Is(err, exacttrie.ErrMissingLiveTile) {
			return storeio.ErrPrimaryExactIndexCorrupt
		}
		return err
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
	dup, err := order.ValidateUnique(int(b.exact.N))
	if errors.Is(err, exacttrie.ErrDuplicateTerm) {
		b.recordDuplicate(string(dup))
		return fmt.Errorf("%w: duplicate canonical term", store.ErrUniqueIndexViolation)
	}
	if errors.Is(err, exacttrie.ErrInvalidTerm) {
		return fmt.Errorf("%w: canonical exact term", storeio.ErrInvalidWrite)
	}
	if err != nil {
		return err
	}
	b.order, b.owners = order, onlineUniqueOwners{order: order}
	return nil
}

// onlineUniqueOwners names the bucket with each term that no two rows have:
// the one that the checked order says, unless the term moved since.
type onlineUniqueOwners struct {
	order *onlineIndexOrder
	moved bytemap.Table[storeio.BucketID]
}

// onlineUniqueNoOwner marks a term that lost its row.
const onlineUniqueNoOwner = ^storeio.BucketID(0)

func (o *onlineUniqueOwners) get(term []byte) (storeio.BucketID, bool) {
	if bucket, ok := o.moved.Get(term); ok {
		return bucket, bucket != onlineUniqueNoOwner
	}
	owner, ok := o.order.FindOwner(term)
	if !ok {
		return 0, false
	}
	return storeio.BucketID(owner), true
}

func (o *onlineUniqueOwners) set(term []byte, bucket storeio.BucketID) {
	o.moved.Put(term, bucket)
}

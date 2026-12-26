package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

// exactBucketIndexContribution stores one physical index's per-term quadrant
// masks for a single bucket in pointer-free (noscan) flat slabs with zero
// per-term map entries or Go string headers. A bucket owns at most four
// quadrant tiles (bucket<<2 | q for q in 0..3).
type exactBucketIndexContribution struct {
	slots    []uint32 // open-addressed table: 0 = empty, (tag16<<16)|(id+1) = occupied
	ends     []uint32 // exclusive end offset of each term in keyArena
	hashes   []uint64 // cached 64-bit hashes parallel to ends/masks (noscan)
	masks    [][4]uint64
	keyArena []byte
}

func exactContribHash(data []byte) uint64 {
	const (
		seed = 0x9e3779b97f4a7c15
		mul  = 0xbf58476d1ce4e5b9
	)
	h := uint64(len(data)) ^ seed
	for len(data) >= 8 {
		h ^= binary.LittleEndian.Uint64(data)
		h *= mul
		h ^= h >> 30
		data = data[8:]
	}
	var tail uint64
	if len(data) >= 4 {
		tail = uint64(binary.LittleEndian.Uint32(data))
		for i := 4; i < len(data); i++ {
			tail |= uint64(data[i]) << (uint(i) * 8)
		}
	} else {
		for i, b := range data {
			tail |= uint64(b) << (uint(i) * 8)
		}
	}
	h ^= tail
	h *= mul
	return h ^ (h >> 31)
}

func exactContribSlotTag(h uint64) uint32 {
	return uint32(h>>48) << 16
}

func exactContribTableSize(terms int) int {
	size := 16
	for size < terms*2 {
		size <<= 1
	}
	return size
}

// Reserve only after observing a term. If the first 17 terms are mostly
// distinct, grow once toward the stripe's row count. The estimate affects
// capacity only. Bound speculative key bytes even for very wide values.
func (c *exactBucketIndexContribution) reserveTerm(rows, seen, width int) {
	const sample = 16
	n := len(c.masks)
	if n == 0 {
		size := min(rows, sample)
		if len(c.slots) == 0 {
			c.slots = make([]uint32, exactContribTableSize(size))
			c.ends = make([]uint32, 0, size)
			c.hashes = make([]uint64, 0, size)
			c.masks = make([][4]uint64, 0, size)
		}
		if want := size * min(64, width); cap(c.keyArena) < want {
			c.keyArena = make([]byte, 0, want)
		} else {
			c.keyArena = c.keyArena[:0]
		}
		return
	}
	if n != sample || seen > 24 || rows <= 2*sample {
		return
	}
	size := min(rows, storeio.CommonPrimaryLeafWideSlots)
	if cap(c.masks) < size {
		c.rehash(exactContribTableSize(size))
		c.ends = slices.Grow(c.ends, size-n)
		c.hashes = slices.Grow(c.hashes, size-n)
		c.masks = slices.Grow(c.masks, size-n)
	}
	c.keyArena = slices.Grow(c.keyArena, (size-n)*min(64, (len(c.keyArena)+n-1)/n))
}

func (c *exactBucketIndexContribution) rehash(size int) {
	if cap(c.slots) < size {
		c.slots = make([]uint32, size)
	} else {
		c.slots = c.slots[:size]
		clear(c.slots)
	}
	for i, h := range c.hashes {
		c.insertSlotHash(h, uint16(i))
	}
}

func (c *exactBucketIndexContribution) insertSlotHash(h uint64, id uint16) {
	mask := uint64(len(c.slots) - 1)
	slot := h & mask
	tagged := exactContribSlotTag(h) | uint32(id+1)
	for {
		if c.slots[slot] == 0 {
			c.slots[slot] = tagged
			return
		}
		slot = (slot + 1) & mask
	}
}

func (c *exactBucketIndexContribution) termBytes(id uint16) []byte {
	start := uint32(0)
	if id > 0 {
		start = c.ends[id-1]
	}
	return c.keyArena[start:c.ends[id]]
}

func (c *exactBucketIndexContribution) lookupIDHash(key []byte, h uint64) (uint16, bool) {
	if len(c.slots) == 0 {
		return 0, false
	}
	mask := uint64(len(c.slots) - 1)
	slot := h & mask
	tag := exactContribSlotTag(h)
	for {
		v := c.slots[slot]
		if v == 0 {
			return 0, false
		}
		if (v & 0xffff0000) == tag {
			id := uint16(v) - 1
			if bytes.Equal(c.termBytes(id), key) {
				return id, true
			}
		}
		slot = (slot + 1) & mask
	}
}

func (c *exactBucketIndexContribution) lookupID(key []byte) (uint16, bool) {
	if len(c.slots) == 0 {
		return 0, false
	}
	return c.lookupIDHash(key, exactContribHash(key))
}

func (c *exactBucketIndexContribution) intern(key []byte, rows, seen int) uint16 {
	h := exactContribHash(key)
	if id, ok := c.lookupIDHash(key, h); ok {
		return id
	}
	c.reserveTerm(rows, seen, len(key))
	id := uint16(len(c.masks))
	c.keyArena = append(c.keyArena, key...)
	c.ends = append(c.ends, uint32(len(c.keyArena)))
	c.hashes = append(c.hashes, h)
	c.masks = append(c.masks, [4]uint64{})
	if len(c.slots) == 0 || len(c.ends)*2 > len(c.slots) {
		c.rehash(exactContribTableSize(len(c.ends)))
	} else {
		c.insertSlotHash(h, id)
	}
	return id
}

func (c exactBucketIndexContribution) lookup(term string) ([4]uint64, bool) {
	return c.lookupBytes(byteview.Bytes(term))
}

func (c exactBucketIndexContribution) lookupBytes(key []byte) ([4]uint64, bool) {
	if id, ok := c.lookupID(key); ok {
		return c.masks[id], true
	}
	return [4]uint64{}, false
}

func (c *exactBucketIndexContribution) reset() {
	clear(c.slots)
	c.ends = c.ends[:0]
	c.hashes = c.hashes[:0]
	c.masks = c.masks[:0]
	if cap(c.keyArena) <= 64<<10 {
		c.keyArena = c.keyArena[:0]
	} else {
		c.keyArena = nil
	}
}

// deriveBucketExactContribution visits the live rows of the rewritten leaf image
// and returns, for the four tiles of bucket, the new live slot mask and, per
// physical index, the canonical term -> quadrant masks the bucket now contributes.
// It is fold-side and rebase-side code — the common buffered mutation never
// calls it on the ordinary buffered mutation path.
func (c *Table) deriveBucketExactContribution(
	leafPage []byte, bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds,
) (
	bucketLive [4]uint64,
	byIndex []exactBucketIndexContribution,
	err error,
) {
	return c.derivePublishedContribution(leafPage, bucket, bounds, nil, nil)
}

// rows, when supplied, includes published overlay changes at their original
// posting slots. The sealed page alone would miss those postings.
func (c *Table) derivePublishedContribution(
	leafPage []byte, bucket storeio.BucketID,
	bounds storeio.CommonPrimaryLeafBounds, rows []storeio.CommonPrimaryLeafRecord,
	work *structuralPostingScratch,
) (
	bucketLive [4]uint64,
	byIndex []exactBucketIndexContribution,
	err error,
) {
	indexes := c.options.indexes
	byIndex = work.take(len(indexes))
	var stripe storeio.CompactPrimaryStripeView
	count := len(rows)
	if rows == nil {
		stripe, err = storeio.OpenPostingStripe(leafPage, c.storeID, bucket)
		if err != nil {
			return [4]uint64{}, nil, err
		}
		count = stripe.Len()
	}
	plan := c.cachedExactIndexPlan()
	var ts *ExactTermScratch
	if plan != nil {
		ts = c.exactTermScratch()
	}
	vrtSchema := c.TypedTupleSchema()
	seen := 0
	var components [store.MaxIndexColumns]storeio.IndexTermComponent
	var canonical [storeio.IndexTermMaxKeyBytes]byte
	visit := func(slot uint8, _, raw []byte, overflow bool) error {
		if overflow {
			// The row stores its value out of line, so raw is the chain head
			// descriptor, not the document. Resolve the value through the shared
			// overflow reader and index the reassembled document exactly as an
			// inline row: term derivation is a pure function of the value bytes,
			// so an out-of-line value contributes the identical postings a fitting
			// one would. The chain is cache-resident here (volatile on the buffered
			// lane, durable after checkpoint), so resolution reads no device.
			resolved, resolveErr := c.appendPrimaryOverflowValue(
				c.overflowValueScratch[:0],
				storeio.DecodePrimaryOverflowRef(raw), bounds,
			)
			if resolveErr != nil {
				return resolveErr
			}
			c.overflowValueScratch = resolved
			raw = resolved
		}
		seen++
		quadrant := slot >> 6
		bit := uint64(1) << uint(slot&63)
		bucketLive[quadrant] |= bit
		if plan != nil && !(vrtSchema != nil && IsTypedTuple(raw)) {
			mask, extractErr := plan.ExtractFieldsInto(raw, &ts.extractSc)
			if extractErr == nil {
				ts.resetForPlan(plan, mask)
				for indexID := range indexes {
					key, present, termErr := plan.EncodeIndexTermInto(
						indexID, &ts.extractSc, ts,
					)
					if termErr != nil {
						return termErr
					}
					if !present {
						continue
					}
					contrib := &byIndex[indexID]
					termID := contrib.intern(key, count, seen)
					contrib.masks[termID][quadrant] |= bit
				}
				return nil
			}
			if !errors.Is(extractErr, ErrExactPlanMalformedJSON) {
				return extractErr
			}
		}
		for indexID, exact := range indexes {
			var (
				key     []byte
				present bool
				termErr error
			)
			if vrtSchema != nil && IsTypedTuple(raw) {
				key, present, termErr = appendVRT1ExactTerm(
					canonical[:0], components[:], exact, vrtSchema, raw,
				)
			} else {
				key, present, termErr = appendPrimaryExactDocumentTerm(
					canonical[:0], components[:], exact, raw,
				)
			}
			if termErr != nil {
				return termErr
			}
			if !present {
				continue
			}
			contrib := &byIndex[indexID]
			termID := contrib.intern(key, count, seen)
			contrib.masks[termID][quadrant] |= bit
		}
		return nil
	}
	if rows == nil {
		var buf []byte
		if work != nil {
			buf = work.row
		}
		buf, err = stripe.VisitPostingRows(buf, visit)
		if work != nil && cap(buf) <= 4096 {
			work.row = buf[:0]
		}
	} else {
		for _, row := range rows {
			raw := row.Value.Inline
			if row.Value.IsOverflow() {
				raw, err = c.appendPrimaryOverflowValue(c.overflowValueScratch[:0], row.Value.Overflow, bounds)
				if err != nil {
					break
				}
				c.overflowValueScratch = raw
			}
			if err = visit(row.Slot, row.Key, raw, false); err != nil {
				break
			}
		}
	}
	if err != nil {
		return [4]uint64{}, nil, err
	}
	return bucketLive, byIndex, nil
}

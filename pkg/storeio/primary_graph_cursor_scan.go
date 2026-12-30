package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

func (c *PrimaryGraphCursor) hasCurrentLeaf() bool {
	return c != nil && !c.done && c.leafLease.Page() != nil
}

func (c *PrimaryGraphCursor) isUnbounded() bool {
	return len(c.lower) == 0 && len(c.upper) == 0 && len(c.prefix) == 0
}

// CurrentUnifiedLeaf returns the admitted compact leaf selected by the cursor.
// The old name remains temporarily while mutation callers are converted.
func (c *PrimaryGraphCursor) CurrentUnifiedLeaf() (BucketID, CompactPrimaryStripeView, bool) {
	if !c.hasCurrentLeaf() {
		return 0, CompactPrimaryStripeView{}, false
	}
	return c.leafBucket, c.leaf, true
}

// CurrentUnifiedLeafRange returns the [start, end) row slice inside the
// cursor's current leaf bounded by the cursor's lower and upper keys.
func (c *PrimaryGraphCursor) CurrentUnifiedLeafRange() (start, end int, ok bool) {
	if !c.hasCurrentLeaf() {
		return 0, 0, false
	}
	end = c.leaf.Len()
	if len(c.upper) != 0 {
		var err error
		if end, err = c.upperRankFromCurrent(c.upper); err != nil {
			return 0, 0, false
		}
	}
	if c.row < 0 || end < c.row || end > c.leaf.Len() {
		return 0, 0, false
	}
	return c.row, end, true
}

// CurrentUnifiedLeafPage returns the admitted bytes selected by the cursor and
// their stable bucket identity. The page borrows the cursor's current lease and
// remains valid only until NextLeaf or Close. It is the rooted sparse-scan
// counterpart to CurrentUnifiedLeaf for helpers that already accept an
// admitted page image.
func (c *PrimaryGraphCursor) CurrentUnifiedLeafPage() (BucketID, []byte, bool) {
	if !c.hasCurrentLeaf() {
		return 0, nil, false
	}
	return c.leafBucket, c.leafLease.Page(), true
}

// CurrentUnifiedLeafHeaderPayload returns the admitted PageHeader and
// capacity-clipped payload for the cursor's currently pinned leaf.
func (c *PrimaryGraphCursor) CurrentUnifiedLeafHeaderPayload() (BucketID, PageHeader, []byte, bool) {
	if !c.hasCurrentLeaf() {
		return 0, PageHeader{}, nil, false
	}
	return c.leafBucket, c.leafLease.Header(), c.leafLease.Payload(), true
}

// VisitCurrentLeafInlineUntil drains the current unbounded leaf's base rows up
// to the exact lexical rank limit through the fused sequential decoder. An
// overflow row stops the drain and returns its borrowed key and chain head;
// re-enter with the same limit to continue. A zero ref means limit was reached.
// Overlay-aware scans apply one sorted edit at that boundary, then continue
// with the next untouched base span.
func (c *PrimaryGraphCursor) VisitCurrentLeafInlineUntil(
	limit int, fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	return c.VisitCurrentLeafInlineUntilDecoded(nil, limit, fn)
}

// VisitCurrentLeafInlineUntilFast is VisitCurrentLeafInlineUntilDecoded with
// caller-owned pooled skeleton/dictOL side state kept outside
// CompactPrimaryScanDecoder.
func (c *PrimaryGraphCursor) VisitCurrentLeafInlineUntilFast(
	decoder *CompactPrimaryScanDecoder, fast *CompactPrimaryScanFast,
	limit int, fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	if c == nil || c.done || fn == nil {
		return nil, PageRef{}, nil
	}
	if !c.isUnbounded() {
		return nil, PageRef{}, fmt.Errorf("%w: bounded current-leaf drain", ErrInvalidWrite)
	}
	if c.row >= limit && limit <= c.leaf.Len() {
		return nil, PageRef{}, nil
	}
	if fast != nil && !c.keysOnly && c.accumulate == nil && decoder != nil &&
		len(c.leaf.overflow) == 0 && limit >= c.row && limit <= c.leaf.Len() {
		buf, nextRow, handled, err := fast.drainLeafWithBlock(
			decoder, c.spliceScratch, &c.leaf, c.leafBucket, c.row, limit,
			&c.shapeBlock, &c.shapeSeen, fn,
		)
		c.spliceScratch = buf
		c.row = nextRow
		if err != nil {
			return nil, PageRef{}, err
		}
		if handled {
			return nil, PageRef{}, nil
		}
	}
	return c.visitCurrentLeafInlineUntil(decoder, limit, fn)
}

// VisitInlineFast is VisitInlineDecoded with caller-owned pooled
// skeleton/dictOL side state kept outside CompactPrimaryScanDecoder.
func (c *PrimaryGraphCursor) VisitInlineFast(
	decoder *CompactPrimaryScanDecoder, fast *CompactPrimaryScanFast,
	fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	if c == nil || c.done || fn == nil {
		return nil, PageRef{}, nil
	}
	if !c.isUnbounded() || fast == nil {
		return c.VisitInlineDecoded(decoder, fn)
	}
	return c.visitAllInlineFast(decoder, fast, fn)
}

// VisitCurrentLeafInlineUntilDecoded is VisitCurrentLeafInlineUntil with
// caller-owned sequential scalar state for repeated ordered scans.
func (c *PrimaryGraphCursor) VisitCurrentLeafInlineUntilDecoded(
	decoder *CompactPrimaryScanDecoder, limit int, fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	if c == nil || c.done || fn == nil {
		return nil, PageRef{}, nil
	}
	if !c.isUnbounded() {
		return nil, PageRef{}, fmt.Errorf("%w: bounded current-leaf drain", ErrInvalidWrite)
	}
	return c.visitCurrentLeafInlineUntil(decoder, limit, fn)
}

// ConsumeCurrentLeafBase validates and advances exactly one base row without
// rendering its old value. It is the replacement/delete companion to
// VisitCurrentLeafInlineUntil and fails closed without advancing on a stale
// key certificate.
func (c *PrimaryGraphCursor) ConsumeCurrentLeafBase(expectedKey []byte) error {
	return c.consumeCurrentLeafBase(nil, expectedKey)
}

// ConsumeCurrentLeafBaseDecoded is ConsumeCurrentLeafBase with the ordered
// decoder kept in step with the consumed row. The old value is reconstructed
// only into cursor-owned splice scratch and is never exposed to a callback.
// This matters for overlay replacements and deletes: leaving one shape's
// scalar streams behind would force every later row of that shape in the leaf
// onto bounded random-rank decoding.
func (c *PrimaryGraphCursor) ConsumeCurrentLeafBaseDecoded(
	decoder *CompactPrimaryScanDecoder, expectedKey []byte,
) error {
	if decoder == nil {
		return ErrInvalidWrite
	}
	return c.consumeCurrentLeafBase(decoder, expectedKey)
}

// ConsumeCurrentLeafBaseFast advances past one overwritten or deleted base row
// using fast's cached arithmetic key check and shape ordinals without
// reconstructing or discarding its value, falling back to
// consumeCurrentLeafBase on unsupported shapes or non-arithmetic keys.
func (c *PrimaryGraphCursor) ConsumeCurrentLeafBaseFast(
	decoder *CompactPrimaryScanDecoder, fast *CompactPrimaryScanFast, expectedKey []byte,
) error {
	if decoder == nil || c == nil || c.done || len(expectedKey) == 0 || !c.isUnbounded() {
		return ErrInvalidWrite
	}
	if fast != nil && !c.keysOnly && c.accumulate == nil {
		handled, err := fast.skipBaseRow(
			decoder, &c.leaf, c.leafBucket, c.row, expectedKey,
			&c.shapeBlock, &c.shapeSeen,
		)
		if err != nil {
			return err
		}
		if handled {
			c.row++
			return nil
		}
	}
	return c.consumeCurrentLeafBase(decoder, expectedKey)
}

func (c *PrimaryGraphCursor) appendCurrentKey(dst []byte, decoder *CompactPrimaryScanDecoder) ([]byte, bool) {
	if decoder == nil {
		return c.leaf.AppendKey(dst, c.row)
	}
	return decoder.appendKey(dst, &c.leaf, c.leafBucket, c.row)
}

func (c *PrimaryGraphCursor) consumeCurrentLeafBase(
	decoder *CompactPrimaryScanDecoder, expectedKey []byte,
) error {
	if c == nil || c.done || len(expectedKey) == 0 || !c.isUnbounded() {
		return ErrInvalidWrite
	}
	if c.row >= c.leaf.Len() {
		return ErrCommonPrimaryLeafCorrupt
	}
	var keyScratch [CommonPrimaryLeafMaxKeyBytes]byte
	key, ok := c.leaf.AppendKey(keyScratch[:0], c.row)
	if !ok || !bytes.Equal(key, expectedKey) {
		return ErrCommonPrimaryLeafCorrupt
	}
	shape := c.leaf.rowShape(c.row)
	if shape < 0 || shape >= c.leaf.shapeCount {
		return ErrCommonPrimaryLeafCorrupt
	}
	ordinal := c.sequentialShapeOrdinal(c.row, shape)
	if ordinal < 0 {
		return ErrCommonPrimaryLeafCorrupt
	}
	if decoder != nil {
		c.spliceScratch, ok = decoder.appendKey(c.spliceScratch[:0], &c.leaf, c.leafBucket, c.row)
		if !ok || !bytes.Equal(c.spliceScratch, key) ||
			!decoder.skipValue(&c.leaf, c.leafBucket, c.row, shape, ordinal) {
			return ErrCommonPrimaryLeafCorrupt
		}
	}
	c.row++
	return nil
}

// sequentialShapeOrdinal returns this row's ordinal within its shape while a
// cursor advances in lexical order. For the common <=64-shape leaf, it scans
// the restart prefix only once and then advances one byte counter per row.
// More diverse leaves retain the bounded random-rank decoder.
func (c *PrimaryGraphCursor) sequentialShapeOrdinal(row, shape int) int {
	if c == nil || row < 0 || row >= c.leaf.rows || shape < 0 || shape >= c.leaf.shapeCount {
		return -1
	}
	if c.leaf.shapeCount > len(c.shapeSeen) {
		return c.leaf.shapeOrdinal(row, shape)
	}
	block := row / compactStreamRestart
	if c.shapeBlock != block {
		clear(c.shapeSeen[:c.leaf.shapeCount])
		start := block * compactStreamRestart
		for at := start; at < row; at++ {
			prior := c.leaf.rowShape(at)
			if prior == c.leaf.shapeCount && c.leaf.IsOverflow(at) {
				continue
			}
			if prior < 0 || prior >= c.leaf.shapeCount || c.shapeSeen[prior] == compactStreamRestart {
				return -1
			}
			c.shapeSeen[prior]++
		}
		c.shapeBlock = block
	}
	seen := c.shapeSeen[shape]
	if seen == compactStreamRestart {
		return -1
	}
	c.shapeSeen[shape]++
	base := int(binary.LittleEndian.Uint16(c.leaf.rankTable[(block*c.leaf.shapeCount+shape)*2:]))
	return base + int(seen)
}

// VisitInline is the scan hot path for inline primary graphs. It keeps the
// sequential rank decoder inside the leaf loop instead of paying a
// row-at-a-time cursor call. When an overflow row is encountered the drain stops
// and returns that row's borrowed key and 32-byte descriptor without invoking fn
// for it; the caller resolves the out-of-line value and re-enters to continue.
// A nil key and zero PageRef mean the scan is complete.
func (c *PrimaryGraphCursor) VisitInline(fn func(key, value []byte) error) ([]byte, PageRef, error) {
	return c.VisitInlineDecoded(nil, fn)
}

// VisitInlineKeys visits keys in the same order and bounds as VisitInline
// but never decodes or resolves values. Every row, inline or overflow, reaches
// fn with a nil value, so the drain completes in one call. Use it when the key
// alone carries the answer, such as a non-unique index entry.
func (c *PrimaryGraphCursor) VisitInlineKeys(
	decoder *CompactPrimaryScanDecoder, fn func(key, value []byte) error,
) error {
	if c == nil {
		return nil
	}
	c.keysOnly = true
	defer func() { c.keysOnly = false }()
	key, _, err := c.VisitInlineDecoded(decoder, fn)
	if err == nil && key != nil {
		return ErrCommonPrimaryLeafCorrupt
	}
	return err
}

// VisitInlineDecoded is VisitInline with a bounded sequential scalar decoder.
// It preserves the same overflow stop/re-entry contract.
func (c *PrimaryGraphCursor) VisitInlineDecoded(
	decoder *CompactPrimaryScanDecoder, fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	if c == nil || c.done || fn == nil {
		return nil, PageRef{}, nil
	}
	if len(c.upper) == 0 && len(c.prefix) == 0 {
		return c.visitAllInlineFast(decoder, nil, fn)
	}
	// Prefix scans are the half-open range [prefix, successor(prefix)).
	// Derive the upper fence once per drain; an all-0xff prefix has no upper
	// fence. Valid stored keys are bounded, so an oversized prefix is empty.
	upper := c.upper
	var prefixUpper [CommonPrimaryLeafMaxKeyBytes]byte
	if len(c.prefix) != 0 {
		if len(c.prefix) > len(prefixUpper) {
			c.Close()
			return nil, PageRef{}, nil
		}
		n := copy(prefixUpper[:], c.prefix)
		for n > 0 && prefixUpper[n-1] == 0xff {
			n--
		}
		if n > 0 {
			prefixUpper[n-1]++
			if len(upper) == 0 || bytes.Compare(prefixUpper[:n], upper) < 0 {
				upper = prefixUpper[:n]
			}
		}
	}
	for {
		limit := c.leaf.Len()
		if len(upper) != 0 {
			var err error
			if limit, err = c.upperRankFromCurrent(upper); err != nil {
				return nil, PageRef{}, err
			}
		}
		// Resolve the fence once per leaf and drain through the same sequential
		// decoder as a full scan.
		if limit <= c.row && limit < c.leaf.Len() {
			c.Close()
			return nil, PageRef{}, nil
		}
		// Short spans cannot amortize preparing every scalar stream in a leaf.
		spanDecoder := decoder
		if limit-c.row <= compactStreamRestart {
			spanDecoder = nil
		}
		key, ref, err := c.visitCurrentLeafInlineUntil(spanDecoder, limit, fn)
		if err != nil || key != nil {
			return key, ref, err
		}
		if limit < c.leaf.Len() {
			c.Close()
			return nil, PageRef{}, nil
		}
		if err := c.advanceLeaf(); err != nil {
			c.Close()
			return nil, PageRef{}, err
		}
		if c.done {
			return nil, PageRef{}, nil
		}
	}
}

// upperRankFromCurrent brackets the upper fence from the current row before
// binary searching. A lookup-sized range should not search the entire leaf;
// a long range still needs only logarithmically many key decodes.
func (c *PrimaryGraphCursor) upperRankFromCurrent(upper []byte) (int, error) {
	rows := c.leaf.Len()
	if c.row >= rows {
		return rows, nil
	}
	if c.leaf.key.kind == compactStreamFront {
		rank, _ := c.leaf.frontLowerBound(upper)
		if rank < 0 {
			return 0, ErrCommonPrimaryLeafCorrupt
		}
		return max(c.row, rank), nil
	}
	var scratch [CommonPrimaryLeafMaxKeyBytes]byte
	lo, hi := c.row, rows
	for step := 1; ; step = min(step*2, rows-c.row) {
		probe := c.row + step - 1
		key, ok := c.leaf.AppendKey(scratch[:0], probe)
		if !ok {
			return 0, ErrCommonPrimaryLeafCorrupt
		}
		if bytes.Compare(key, upper) >= 0 {
			hi = probe
			break
		}
		lo = probe + 1
		if lo == rows {
			return rows, nil
		}
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		key, ok := c.leaf.AppendKey(scratch[:0], mid)
		if !ok {
			return 0, ErrCommonPrimaryLeafCorrupt
		}
		if bytes.Compare(key, upper) >= 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo, nil
}

func (c *PrimaryGraphCursor) visitAllInlineFast(
	decoder *CompactPrimaryScanDecoder, fast *CompactPrimaryScanFast,
	fn func(key, value []byte) error,
) ([]byte, PageRef, error) {
	for {
		var (
			key []byte
			ref PageRef
			err error
		)
		if fast != nil {
			key, ref, err = c.VisitCurrentLeafInlineUntilFast(decoder, fast, c.leaf.Len(), fn)
		} else {
			key, ref, err = c.visitCurrentLeafInlineUntil(decoder, c.leaf.Len(), fn)
		}
		if err != nil {
			return nil, PageRef{}, err
		}
		if key != nil {
			return key, ref, nil
		}
		c.drainedRows += uint64(c.leaf.Len())
		if err := c.advanceLeaf(); err != nil {
			c.Close()
			return nil, PageRef{}, err
		}
		if c.done {
			return nil, PageRef{}, nil
		}
	}
}

// DrainedRows is the number of rows in the leaves an unbounded
// VisitInline/VisitInlineDecoded drain has finished. After a drain of a
// cursor opened without bounds completes, it is every row the graph holds.
func (c *PrimaryGraphCursor) DrainedRows() uint64 {
	if c == nil {
		return 0
	}
	return c.drainedRows
}

// visitCurrentLeafInlineUntil reconstructs one exact compact base span.
func (c *PrimaryGraphCursor) visitCurrentLeafInlineUntil(
	decoder *CompactPrimaryScanDecoder, limit int, fn func(key, value []byte) error,
) (overflowKey []byte, overflow PageRef, err error) {
	if limit < c.row || limit > c.leaf.Len() {
		return nil, PageRef{}, ErrCommonPrimaryLeafCorrupt
	}
	if !c.keysOnly && c.accumulate == nil && decoder != nil && len(c.leaf.overflow) == 0 {
		singleShape := c.leaf.shapeCount == 1
		buf := c.spliceScratch
		for c.row < limit {
			buf = buf[:0]
			var ok bool
			var shape, ordinal int
			if singleShape {
				shape, ordinal = 0, c.row
			} else {
				shape = c.leaf.rowShape(c.row)
				ordinal = c.sequentialShapeOrdinal(c.row, shape)
			}
			var keyEnd int
			buf, keyEnd, ok = decoder.appendKeyAndValue(buf, &c.leaf, c.leafBucket, c.row, shape, ordinal)
			if !ok {
				c.spliceScratch = buf
				return nil, PageRef{}, fmt.Errorf(
					"%w: compact value bucket=%d row=%d shape=%d ordinal=%d",
					ErrCommonPrimaryLeafCorrupt, c.leafBucket, c.row, shape, ordinal,
				)
			}
			c.row++
			if err := fn(buf[:keyEnd:keyEnd], buf[keyEnd:]); err != nil {
				c.spliceScratch = buf
				return nil, PageRef{}, err
			}
		}
		c.spliceScratch = buf
		return nil, PageRef{}, nil
	}
	for c.row < limit {
		if c.keysOnly {
			var ok bool
			if c.spliceScratch, ok = c.appendCurrentKey(c.spliceScratch[:0], decoder); !ok {
				return nil, PageRef{}, ErrCommonPrimaryLeafCorrupt
			}
			c.row++
			if err := fn(c.spliceScratch, nil); err != nil {
				return nil, PageRef{}, err
			}
			continue
		}
		if ref, overflow := c.leaf.OverflowRef(c.row); overflow {
			var ok bool
			if c.spliceScratch, ok = c.appendCurrentKey(c.spliceScratch[:0], decoder); !ok {
				return nil, PageRef{}, ErrCommonPrimaryLeafCorrupt
			}
			c.row++
			return c.spliceScratch, ref, nil
		}
		// Rows are reconstructed into the splice scratch, or appended to the
		// caller's accumulation buffer so a batch reader keeps them without
		// a second copy.
		buf := c.spliceScratch[:0]
		if c.accumulate != nil {
			buf = *c.accumulate
		}
		start := len(buf)
		var ok bool
		if buf, ok = c.appendCurrentKey(buf, decoder); !ok {
			return nil, PageRef{}, ErrCommonPrimaryLeafCorrupt
		}
		keyEnd := len(buf)
		shape := c.leaf.rowShape(c.row)
		ordinal := c.sequentialShapeOrdinal(c.row, shape)
		if decoder == nil {
			buf, ok = c.leaf.appendValueOrdinal(buf, c.row, shape, ordinal)
		} else {
			buf, ok = decoder.appendValue(buf, &c.leaf, c.leafBucket, c.row, shape, ordinal)
		}
		if !ok {
			return nil, PageRef{}, fmt.Errorf(
				"%w: compact value bucket=%d row=%d shape=%d ordinal=%d",
				ErrCommonPrimaryLeafCorrupt, c.leafBucket, c.row, shape, ordinal,
			)
		}
		if c.accumulate != nil {
			*c.accumulate = buf
		} else {
			c.spliceScratch = buf
		}
		c.row++
		if err := fn(buf[start:keyEnd:keyEnd], buf[keyEnd:]); err != nil {
			return nil, PageRef{}, err
		}
	}
	return nil, PageRef{}, nil
}

// AccumulateInto makes inline scan rows append to *dst instead of a
// per-row scratch: each callback's key and value are the last bytes of
// *dst, which the caller may truncate between rows. Nil restores the
// per-row scratch.
func (c *PrimaryGraphCursor) AccumulateInto(dst *[]byte) { c.accumulate = dst }

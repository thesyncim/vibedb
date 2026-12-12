package durable

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// Overflow-on-Put stores a document value that exceeds the inline leaf budget
// (InlineValueBytes) out of line, as a forward-linked chain of PageOverflow
// extents. The leaf record then holds only the 32-byte PageRef of the chain
// head, so a leaf carrying large values stays small through the ordinary
// structural machinery.

// ErrOverflowChainCorrupt reports that a resolved overflow chain does not agree
// with its own length or link metadata. The individual page codec already
// checksum- and bounds-validates each extent; this is the cross-page invariant
// (contiguous offsets summing to Total) the chain walker enforces.
var ErrOverflowChainCorrupt = fmt.Errorf(
	"%w: overflow value chain", storeio.ErrOverflowPageCorrupt,
)

// primaryOverflowPageOverhead is the per-page framing an overflow extent spends
// before value bytes: common header, common trailer, and the overflow payload
// header.
const primaryOverflowPageOverhead = storeio.PageHeaderSize +
	storeio.PageTrailerSize + storeio.OverflowPagePayloadHeaderSize

// primaryOverflowValueIsInline reports whether a value of this length fits the
// collection's inline leaf budget and so never takes the overflow path.
func (c *Collection) primaryOverflowValueIsInline(length int) bool {
	return length <= c.options.InlineValueBytes
}

// primaryOverflowPageCount reports how many overflow extents a value of the
// given length occupies at this collection's geometry. It is the chain-length
// bound the resolver and retirement walkers cap against.
func (c *Collection) primaryOverflowPageCount(length int) int {
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 || length <= 0 {
		return 0
	}
	return 1 + (length-1)/perPage
}

// primaryOverflowExtentGeometry returns the value bytes and rounded extent
// length for the next page of an overflow chain. Keeping this arithmetic in one
// helper makes the pre-plan and encoder identical, and widening before the
// round-up keeps the calculation exact on 386.
func (c *Collection) primaryOverflowExtentGeometry(remaining int) (
	piece int, extent uint32, ok bool,
) {
	quantum := uint64(c.options.PageSize)
	maximum := uint64(c.options.MaxPageSize)
	if remaining <= 0 || quantum == 0 || maximum < primaryOverflowPageOverhead {
		return 0, 0, false
	}
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	piece = min(perPage, remaining)
	raw := uint64(primaryOverflowPageOverhead) + uint64(piece)
	if raw > math.MaxUint64-(quantum-1) {
		return 0, 0, false
	}
	rounded := (raw + quantum - 1) / quantum * quantum
	if rounded < quantum || rounded > maximum || rounded > math.MaxUint32 {
		return 0, 0, false
	}
	return piece, uint32(rounded), true
}

// planBufferedPrimaryOverflowChain assigns one volatile chain's complete
// physical and logical identity without touching the cache. Batch publication
// uses this read-only pass to prove FileEnd/NextLogicalID and dirty-capacity
// bounds for every chain before the first frame is admitted.
func (c *Collection) planBufferedPrimaryOverflowChain(
	value []byte, generation, baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes uint64, pages int, err error) {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || baseLogicalID == 0 || c.options.PageSize <= 0 ||
		baseOffset%uint64(c.options.PageSize) != 0 {
		return storeio.PageRef{}, 0, 0, fmt.Errorf(
			"%w: overflow value layout", storeio.ErrInvalidWrite,
		)
	}
	offset := baseOffset
	logicalID := baseLogicalID
	remaining := len(value)
	for remaining != 0 {
		piece, extent, ok := c.primaryOverflowExtentGeometry(remaining)
		if !ok || offset > math.MaxUint64-uint64(extent) ||
			logicalID == math.MaxUint64 {
			return storeio.PageRef{}, 0, 0, storeio.ErrInvalidWrite
		}
		ref := storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: generation, Length: extent,
			Kind: storeio.PageOverflow,
		}
		if pages == 0 {
			head = ref
		}
		offset += uint64(extent)
		logicalID++
		pages++
		remaining -= piece
	}
	return head, offset - baseOffset, pages, nil
}

// admitBufferedPrimaryOverflowChain encodes and admits a chain whose identities
// were fixed by planBufferedPrimaryOverflowChain. admitted is updated after
// each successful frame, so a later failure can discard the exact staged prefix
// without leaking dirty cache capacity.
func (c *Collection) admitBufferedPrimaryOverflowChain(
	value []byte, generation uint64, head storeio.PageRef,
	fileEnd, nextLogicalID uint64, admitted *[]storeio.PageRef,
) error {
	planned, totalBytes, pages, err := c.planBufferedPrimaryOverflowChain(
		value, generation, head.Offset, head.LogicalID,
	)
	if err != nil {
		return err
	}
	if planned != head || head.Offset > math.MaxUint64-totalBytes ||
		head.Offset+totalBytes > fileEnd ||
		uint64(pages) > math.MaxUint64-head.LogicalID ||
		head.LogicalID+uint64(pages) > nextLogicalID {
		return storeio.ErrInvalidWrite
	}
	if cap(c.overflowPageScratch) < c.options.MaxPageSize {
		c.overflowPageScratch = make([]byte, c.options.MaxPageSize)
	}
	offset := head.Offset
	logicalID := head.LogicalID
	valueOffset := 0
	for valueOffset < len(value) {
		piece, extent, ok := c.primaryOverflowExtentGeometry(
			len(value) - valueOffset,
		)
		if !ok {
			return storeio.ErrInvalidWrite
		}
		ref := storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: generation, Length: extent,
			Kind: storeio.PageOverflow,
		}
		var next storeio.PageRef
		if valueOffset+piece < len(value) {
			nextPiece, nextExtent, nextOK := c.primaryOverflowExtentGeometry(
				len(value) - valueOffset - piece,
			)
			if !nextOK || nextPiece == 0 ||
				offset > math.MaxUint64-uint64(extent) ||
				logicalID == math.MaxUint64 {
				return storeio.ErrInvalidWrite
			}
			next = storeio.PageRef{
				Offset: offset + uint64(extent), LogicalID: logicalID + 1,
				Generation: generation, Length: nextExtent,
				Kind: storeio.PageOverflow,
			}
		}
		buf := c.overflowPageScratch[:int(extent)]
		header := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: logicalID, PageSize: extent,
			Total: uint64(len(value)), Offset: uint64(valueOffset), Next: next,
		}
		if _, err := storeio.EncodeOverflowPage(
			buf, header, value[valueOffset:valueOffset+piece],
			fileEnd, nextLogicalID, uint32(c.options.PageSize),
		); err != nil {
			return err
		}
		if err := c.cache.AdmitBufferedDirty(ref, buf, math.MaxUint64); err != nil {
			return err
		}
		*admitted = append(*admitted, ref)
		offset += uint64(extent)
		logicalID++
		valueOffset += piece
	}
	return nil
}

// stagePrimaryOverflowChain writes value out of line as a forward-linked chain
// of PageOverflow extents allocated from tx, and returns the head PageRef to
// embed in the leaf record. Each extent is sized to its own piece (rounded up to
// the allocation quantum, capped at MaxPageSize) so a value one byte past the
// inline threshold occupies a single quantum rather than a full MaxPageSize
// frame. Pieces are allocated in order so each extent's freshly minted LogicalID
// is strictly less than its successor's, which is exactly the forward-link rule
// the overflow codec enforces (Next.LogicalID > header.LogicalID).
func (c *Collection) stagePrimaryOverflowChain(
	tx *storeio.WriteTransaction, value []byte, generation uint64,
) (storeio.PageRef, error) {
	return c.stagePrimaryOverflowChainWithPlacement(tx, value, generation, false)
}

func (c *Collection) stagePrimaryOverflowChainLow(
	tx *storeio.WriteTransaction, value []byte, generation uint64,
) (storeio.PageRef, error) {
	return c.stagePrimaryOverflowChainWithPlacement(tx, value, generation, true)
}

func (c *Collection) stagePrimaryOverflowChainWithPlacement(
	tx *storeio.WriteTransaction, value []byte, generation uint64, lowEnd bool,
) (storeio.PageRef, error) {
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	perPage := int(maxExtent) - primaryOverflowPageOverhead
	if perPage <= 0 || len(value) == 0 ||
		len(value) > c.options.MaxDocumentBytes {
		return storeio.PageRef{}, fmt.Errorf(
			"%w: overflow value length", storeio.ErrInvalidWrite,
		)
	}
	total := uint64(len(value))
	c.overflowChainScratch = c.overflowChainScratch[:0]
	c.overflowOffsetScratch = c.overflowOffsetScratch[:0]
	// Reserve every extent first so each piece's Next can name a later, higher-
	// LogicalID extent that already exists.
	for offset := 0; offset < len(value); {
		n := min(perPage, len(value)-offset)
		raw := primaryOverflowPageOverhead + n
		extent := (uint32(raw) + quantum - 1) / quantum * quantum
		if extent < quantum {
			extent = quantum
		}
		var (
			page storeio.TransactionPage
			err  error
		)
		if lowEnd {
			page, err = tx.AllocateLow(storeio.PageOverflow, extent, 0)
		} else {
			page, err = tx.Allocate(storeio.PageOverflow, extent, 0)
		}
		if err != nil {
			return storeio.PageRef{}, err
		}
		c.overflowChainScratch = append(c.overflowChainScratch, page)
		c.overflowOffsetScratch = append(c.overflowOffsetScratch, offset)
		offset += n
	}
	// Bounds are read after every allocation so a piece's Next reference resolves
	// against the transaction's advanced FileEnd and NextLogicalID.
	fileEnd := tx.FileEnd()
	nextLogicalID := tx.NextLogicalID()
	for i := range c.overflowChainScratch {
		page := c.overflowChainScratch[i]
		start := c.overflowOffsetScratch[i]
		end := len(value)
		var next storeio.PageRef
		if i+1 < len(c.overflowChainScratch) {
			end = c.overflowOffsetScratch[i+1]
			next = c.overflowChainScratch[i+1].Ref()
		}
		header := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: page.Ref().LogicalID, PageSize: page.Ref().Length,
			Total: total, Offset: uint64(start), Next: next,
		}
		if _, err := storeio.EncodeOverflowPage(
			page.Bytes(), header, value[start:end], fileEnd, nextLogicalID,
			quantum,
		); err != nil {
			return storeio.PageRef{}, err
		}
		if err := page.Stage(); err != nil {
			return storeio.PageRef{}, err
		}
	}
	return c.overflowChainScratch[0].Ref(), nil
}

// stagePrimaryOverflowChainToSink is the online-migration counterpart of the
// transaction builder. A reserved-generation sink is strictly sequential, so
// every forward reference is derived before the next page is allocated and
// checked when that allocation arrives. This keeps staging memory to one page
// without adding interface allocations to the foreground transaction path.
func (c *Collection) stagePrimaryOverflowChainToSink(
	sink storeio.PrimaryGraphBuildSink, value []byte, generation uint64,
) (storeio.PageRef, error) {
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	perPage := int(maxExtent) - primaryOverflowPageOverhead
	if sink == nil || sink.StoreIdentity() != c.storeID ||
		generation != sink.BuildGeneration() || perPage <= 0 || len(value) == 0 ||
		len(value) > c.options.MaxDocumentBytes {
		return storeio.PageRef{}, fmt.Errorf(
			"%w: overflow value length", storeio.ErrInvalidWrite,
		)
	}
	pageCount := (len(value) + perPage - 1) / perPage
	if contiguous, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		var bytes uint64
		for offset := 0; offset < len(value); {
			n := min(perPage, len(value)-offset)
			raw := primaryOverflowPageOverhead + n
			extent := (uint32(raw) + quantum - 1) / quantum * quantum
			bytes += uint64(max(extent, quantum))
			offset += n
		}
		if err := contiguous.EnsureContiguousBuildBytes(bytes); err != nil {
			return storeio.PageRef{}, err
		}
	}
	finalNextLogicalID := sink.BuildNextLogicalID() + uint64(pageCount)
	if finalNextLogicalID < sink.BuildNextLogicalID() {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}
	total := uint64(len(value))
	var head, expected storeio.PageRef
	for offset := 0; offset < len(value); {
		n := min(perPage, len(value)-offset)
		raw := primaryOverflowPageOverhead + n
		extent := (uint32(raw) + quantum - 1) / quantum * quantum
		if extent < quantum {
			extent = quantum
		}
		page, err := sink.AllocatePage(storeio.PageOverflow, extent, 0)
		if err != nil {
			return storeio.PageRef{}, err
		}
		ref := page.Ref()
		if expected != (storeio.PageRef{}) && ref != expected {
			return storeio.PageRef{}, fmt.Errorf(
				"%w: non-sequential overflow sink", storeio.ErrInvalidWrite,
			)
		}
		if head == (storeio.PageRef{}) {
			head = ref
		}
		end := offset + n
		var next storeio.PageRef
		if end < len(value) {
			nextPiece := min(perPage, len(value)-end)
			nextRaw := primaryOverflowPageOverhead + nextPiece
			nextExtent := (uint32(nextRaw) + quantum - 1) / quantum * quantum
			if nextExtent < quantum {
				nextExtent = quantum
			}
			next = storeio.PageRef{
				Offset:    ref.Offset + uint64(ref.Length),
				LogicalID: ref.LogicalID + 1, Generation: generation,
				Length: nextExtent, Kind: storeio.PageOverflow,
			}
		}
		if _, err := storeio.EncodeOverflowPage(
			page.Bytes(),
			storeio.OverflowPageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: ref.LogicalID, PageSize: ref.Length,
				Total: total, Offset: uint64(offset), Next: next,
			},
			value[offset:end], sink.BuildFileEnd(), finalNextLogicalID, quantum,
		); err != nil {
			return storeio.PageRef{}, err
		}
		if err := page.Stage(); err != nil {
			return storeio.PageRef{}, err
		}
		expected = next
		offset = end
	}
	return head, nil
}

// mintBufferedPrimaryOverflowChain stores value out of line as a forward-linked
// chain of PageOverflow extents admitted as VOLATILE, memory-only buffered-dirty
// frames — the deferred-canonical lane writes no device bytes at Put. It lays the
// chain out starting at baseOffset (a quantum-aligned offset in the collection's
// volatile file region) with fresh logical IDs from baseLogicalID, exactly as a
// write transaction would allocate them, so the returned head embeds in the leaf
// and every forward link validates once the caller advances the visible FileEnd
// and NextLogicalID to cover the chain. It returns the head PageRef, the total
// file bytes the chain occupies (so the caller places the leaf immediately past
// it and advances FileEnd), and the extent count (so the caller advances
// NextLogicalID). Extents ascend in both offset and logical ID, which is exactly
// the forward-link rule the overflow codec enforces (Next.LogicalID > header's).
func (c *Collection) mintBufferedPrimaryOverflowChain(
	value []byte, generation uint64,
	baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes uint64, pages int, err error) {
	head, totalBytes, pages, err = c.planBufferedPrimaryOverflowChain(
		value, generation, baseOffset, baseLogicalID,
	)
	if err != nil {
		return storeio.PageRef{}, 0, 0, err
	}
	fileEnd := baseOffset + totalBytes
	nextLogicalID := baseLogicalID + uint64(pages)
	if err := c.admitBufferedPrimaryOverflowChain(
		value, generation, head, fileEnd, nextLogicalID,
		&c.primaryMutationAdmitted,
	); err != nil {
		return storeio.PageRef{}, 0, 0, err
	}
	return head, totalBytes, pages, nil
}

// appendPrimaryOverflowValue walks the overflow chain rooted at first and
// appends the reassembled value to dst. Every extent is checksum- and
// bounds-validated by the page codec against the reader's snapshot bounds; the
// walk additionally proves the pieces are contiguous (each Offset equals the
// running length) and sum to a single agreed Total, so a grafted or reordered
// chain fails closed rather than yielding a silently wrong value.
func (c *Collection) appendPrimaryOverflowValue(
	dst []byte, first storeio.PageRef, bounds storeio.CommonPrimaryLeafBounds,
) ([]byte, error) {
	resolved, _, err := c.appendPrimaryOverflowValueWithReserve(
		dst, first, bounds, nil, nil,
	)
	return resolved, err
}

// appendPrimaryOverflowValueWithReserve is the one overflow decoder used by
// ordinary reads and bounded projection fallback. The optional reserve
// callback is invoked after the authenticated first header declares the exact
// total and before any extent bytes are appended; it returns an admitted buffer
// or an error. A false bounded result means the caller declined this row
// without changing its destination, allowing the cursor to report an
// unsupported projected attempt rather than a storage corruption error. A
// non-nil admission receives the declared total at the same point; a refusal
// returns ErrReadNotAdmitted before any extent byte is appended.
func (c *Collection) appendPrimaryOverflowValueWithReserve(
	dst []byte, first storeio.PageRef, bounds storeio.CommonPrimaryLeafBounds,
	reserve func(required int) ([]byte, error),
	admission ReadAdmission,
) ([]byte, bool, error) {
	ref := first
	var total, have uint64
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > total {
			return dst, false, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return dst, false, err
		}
		view, err := storeio.AdmittedCachedOverflowPage(
			lease.Header(), lease.Payload(), bounds.FileEnd, bounds.NextLogicalID,
			bounds.AllocationQuantum,
		)
		if err != nil {
			lease.Release()
			return dst, false, err
		}
		header := view.Header()
		if pages == 0 {
			if header.Offset != 0 || header.Total > uint64(c.options.MaxDocumentBytes) ||
				header.Total > uint64(math.MaxInt-len(dst)) {
				lease.Release()
				return dst, false, ErrOverflowChainCorrupt
			}
			total = header.Total
			if admission != nil && !admission.AdmitRead(int(total)) {
				lease.Release()
				return dst, false, ErrReadNotAdmitted
			}
			// The authenticated first extent declares the complete value size before
			// any extent bytes are appended. Ordinary readers grow exactly here;
			// projection callers route growth through their admission callback.
			required := len(dst) + int(total)
			if required > cap(dst) {
				if reserve != nil {
					grown, reserveErr := reserve(required)
					if reserveErr != nil {
						lease.Release()
						return dst, false, reserveErr
					}
					if cap(grown) < required {
						lease.Release()
						return dst, false, nil
					}
					grown = grown[:0]
					grown = append(grown, dst...)
					dst = grown
				} else {
					grown := make([]byte, len(dst), required)
					copy(grown, dst)
					dst = grown
				}
			}
		} else if header.Total != total || header.Offset != have {
			lease.Release()
			return dst, false, ErrOverflowChainCorrupt
		}
		piece := view.Data()
		if uint64(len(piece)) > total-have || len(piece) > cap(dst)-len(dst) {
			lease.Release()
			return dst, false, ErrOverflowChainCorrupt
		}
		dst = append(dst, piece...)
		have += uint64(len(piece))
		ref = header.Next
		lease.Release()
	}
	if have != total {
		return dst, false, ErrOverflowChainCorrupt
	}
	return dst, true, nil
}

// collectPrimaryOverflowExtents appends every extent of the overflow chain
// rooted at first to dst, so a value replaced or deleted by a mutation can retire
// its old out-of-line pages through the ordinary retirement accounting. The walk
// trusts the same per-page codec validation as the resolver.
func (c *Collection) collectPrimaryOverflowExtents(
	dst []storeio.PageRef, first storeio.PageRef,
	bounds storeio.CommonPrimaryLeafBounds,
) ([]storeio.PageRef, error) {
	ref := first
	var total, have uint64
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > total {
			return dst, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return dst, err
		}
		view, err := storeio.AdmittedCachedOverflowPage(
			lease.Header(), lease.Payload(), bounds.FileEnd, bounds.NextLogicalID,
			bounds.AllocationQuantum,
		)
		if err != nil {
			lease.Release()
			return dst, err
		}
		header := view.Header()
		if pages == 0 {
			total = header.Total
		}
		dst = append(dst, ref)
		have += uint64(len(view.Data()))
		ref = header.Next
		lease.Release()
	}
	if have != total {
		return dst, ErrOverflowChainCorrupt
	}
	return dst, nil
}

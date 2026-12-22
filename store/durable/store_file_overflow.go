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
const (
	primaryOverflowPageOverhead = storeio.PageHeaderSize +
		storeio.PageTrailerSize + storeio.OverflowPagePayloadHeaderSize
	// maxRetainedOverflowCompressScratch caps the reusable LZ4 compression arena
	// held on Table so multi-megabyte outlier documents allocate transiently
	// rather than permanently pinning large slabs.
	maxRetainedOverflowCompressScratch = (1 << 20) + (64 << 10)
)

// ordinaryValueBytes is the row size that fixed arenas are provisioned for:
// the journal's checkpoint cadence, the writers' scratch and the concurrent
// writers' contexts. It limits no value. Scratch grows for a longer inline
// row, and a concurrent writer hands one to the exclusive path.
const ordinaryValueBytes = 512

// primaryOverflowValueIsInline reports whether a value of this length fits the
// table's inline leaf budget and so never takes the overflow path.
func (c *Table) primaryOverflowValueIsInline(length int) bool {
	return length <= c.options.InlineValueBytes
}

// primaryOverflowPageCount reports how many overflow extents a value of the
// given length occupies at this table's geometry. It is the chain-length
// bound the resolver and retirement walkers cap against.
func (c *Table) primaryOverflowPageCount(length int) int {
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 || length <= 0 {
		return 0
	}
	return 1 + (length-1)/perPage
}

// primaryOverflowExtentGeometry returns the uncompressed value bytes and
// worst-case rounded extent length for the next page of an overflow chain.
func (c *Table) primaryOverflowExtentGeometry(remaining int) (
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

// primaryOverflowPieceExtent returns the exact quantum-aligned extent size for
// piece after applying storeio's transparent LZ4 savings gate.
func (c *Table) primaryOverflowPieceExtent(piece []byte) (uint32, bool) {
	quantum := uint32(c.options.PageSize)
	maximum := uint32(c.options.MaxPageSize)
	if len(piece) == 0 || quantum == 0 || maximum < primaryOverflowPageOverhead {
		return 0, false
	}
	extent, _, _, err := storeio.OverflowPageCompressedExtentSize(piece, quantum)
	if err != nil || extent < quantum || extent > maximum {
		return 0, false
	}
	return extent, true
}

// preparePrimaryOverflowPieces compresses each per-page piece of value once
// into c.overflowPreparedScratch (backed lazily by c.overflowCompressScratch)
// and records each piece's uncompressed start offset in c.overflowOffsetScratch.
// Warm calls up to maxRetainedOverflowCompressScratch perform zero allocations.
func (c *Table) preparePrimaryOverflowPieces(value []byte) (totalBytes uint64, err error) {
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	perPage := int(maxExtent) - primaryOverflowPageOverhead
	if perPage <= 0 || len(value) == 0 || len(value) > c.options.MaxDocumentBytes {
		return 0, fmt.Errorf(
			"%w: overflow value length", storeio.ErrInvalidWrite,
		)
	}
	pieces := 1 + (len(value)-1)/perPage
	var maxScratch int
	for offset := 0; offset < len(value); {
		n := min(perPage, len(value)-offset)
		bound := storeio.OverflowCompressBlockBound(n)
		if bound <= 0 || maxScratch > math.MaxInt-bound {
			return 0, storeio.ErrInvalidWrite
		}
		maxScratch += bound
		offset += n
	}
	var scratch []byte
	if maxScratch <= maxRetainedOverflowCompressScratch {
		if cap(c.overflowCompressScratch) < maxScratch {
			c.overflowCompressScratch = make([]byte, maxScratch)
		}
		scratch = c.overflowCompressScratch[:maxScratch]
	} else {
		scratch = make([]byte, maxScratch)
	}
	if cap(c.overflowPreparedScratch) < pieces {
		c.overflowPreparedScratch = make([]storeio.OverflowPreparedPiece, 0, pieces)
	} else {
		c.overflowPreparedScratch = c.overflowPreparedScratch[:0]
	}
	if cap(c.overflowOffsetScratch) < pieces {
		c.overflowOffsetScratch = make([]int, 0, pieces)
	} else {
		c.overflowOffsetScratch = c.overflowOffsetScratch[:0]
	}
	used := 0
	for offset := 0; offset < len(value); {
		n := min(perPage, len(value)-offset)
		bound := storeio.OverflowCompressBlockBound(n)
		prep, prepErr := storeio.PrepareOverflowPiece(
			scratch[used:used+bound], value[offset:offset+n], quantum,
		)
		if prepErr != nil {
			return 0, prepErr
		}
		ext := prep.ExtentSize()
		if ext < quantum || ext > maxExtent || totalBytes > math.MaxUint64-uint64(ext) {
			return 0, storeio.ErrInvalidWrite
		}
		if prep.Compressed() {
			used += prep.StoredLen()
		}
		c.overflowPreparedScratch = append(c.overflowPreparedScratch, prep)
		c.overflowOffsetScratch = append(c.overflowOffsetScratch, offset)
		totalBytes += uint64(ext)
		offset += n
	}
	return totalBytes, nil
}

// planBufferedPrimaryOverflowChain assigns one volatile chain's complete
// physical and logical identity without touching the cache. Batch publication
// uses this read-only pass to prove FileEnd/NextLogicalID and dirty-capacity
// bounds for every chain before the first frame is admitted.
func (c *Table) planBufferedPrimaryOverflowChain(
	value []byte, generation, baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes uint64, pages int, err error) {
	head, totalBytes, _, pages, err = c.planBufferedPrimaryOverflowChainWithDirty(
		value, generation, baseOffset, baseLogicalID, false,
	)
	return head, totalBytes, pages, err
}

func (c *Table) planBufferedPrimaryOverflowChainWithDirty(
	value []byte, generation, baseOffset, baseLogicalID uint64,
	accountDirty bool,
) (head storeio.PageRef, totalBytes, dirtyBytes uint64, pages int, err error) {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || baseLogicalID == 0 || c.options.PageSize <= 0 ||
		baseOffset%uint64(c.options.PageSize) != 0 {
		return storeio.PageRef{}, 0, 0, 0, fmt.Errorf(
			"%w: overflow value layout", storeio.ErrInvalidWrite,
		)
	}
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 {
		return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
	}
	offset := baseOffset
	logicalID := baseLogicalID
	for valueOffset := 0; valueOffset < len(value); {
		piece := min(perPage, len(value)-valueOffset)
		extent, ok := c.primaryOverflowPieceExtent(value[valueOffset : valueOffset+piece])
		if !ok || offset > math.MaxUint64-uint64(extent) ||
			logicalID == math.MaxUint64 {
			return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
		}
		ref := storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: generation, Length: extent,
			Kind: storeio.PageOverflow,
		}
		if pages == 0 {
			head = ref
		}
		if accountDirty {
			reserved := c.cache.ReservationBytes(extent)
			if dirtyBytes > math.MaxUint64-reserved {
				return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
			}
			dirtyBytes += reserved
		}
		offset += uint64(extent)
		logicalID++
		pages++
		valueOffset += piece
	}
	return head, offset - baseOffset, dirtyBytes, pages, nil
}

// primaryBatchOverflowChain records one batch value whose overflow pieces were
// compressed while the batch was planned: pieces [first, first+count) of
// batchOverflowPieces, for the value whose first byte is at value.
type primaryBatchOverflowChain struct {
	value      *byte
	length     int
	first      int
	count      int
	totalBytes uint64
}

// maxRetainedBatchOverflowArena caps the compression arena kept between
// batches; a batch that needs more gets a one-off arena.
const maxRetainedBatchOverflowArena = 16 << 20

// resetBatchOverflowPrepared empties the batch's prepared overflow pieces and
// sizes the arena for arenaBytes of worst-case compressed output.
func (c *Table) resetBatchOverflowPrepared(arenaBytes int) {
	c.batchOverflowPieces = c.batchOverflowPieces[:0]
	c.batchOverflowOffsets = c.batchOverflowOffsets[:0]
	c.batchOverflowChains = c.batchOverflowChains[:0]
	c.batchOverflowArenaUsed = 0
	if cap(c.batchOverflowArena) < arenaBytes ||
		(cap(c.batchOverflowArena) > maxRetainedBatchOverflowArena &&
			arenaBytes <= maxRetainedBatchOverflowArena) {
		c.batchOverflowArena = make([]byte, arenaBytes)
	}
	c.batchOverflowArena = c.batchOverflowArena[:arenaBytes]
}

// primaryOverflowCompressBound returns the arena bytes that compressing every
// piece of an n-byte out-of-line value can need.
func (c *Table) primaryOverflowCompressBound(n int) (int, bool) {
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 || n <= 0 {
		return 0, false
	}
	total := 0
	for remaining := n; remaining > 0; {
		piece := min(perPage, remaining)
		bound := storeio.OverflowCompressBlockBound(piece)
		if bound <= 0 || total > math.MaxInt-bound {
			return 0, false
		}
		total += bound
		remaining -= piece
	}
	return total, true
}

// planPreparedPrimaryOverflowChain is planBufferedPrimaryOverflowChainWithDirty
// for a batch value: it assigns the chain the same identities and extents, and
// keeps each compressed piece in the batch arena so admitPrimaryBatchOverflow
// encodes it without compressing the value a second time.
func (c *Table) planPreparedPrimaryOverflowChain(
	value []byte, generation, baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes, dirtyBytes uint64, pages int, err error) {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || baseLogicalID == 0 || c.options.PageSize <= 0 ||
		baseOffset%uint64(c.options.PageSize) != 0 {
		return storeio.PageRef{}, 0, 0, 0, fmt.Errorf(
			"%w: overflow value layout", storeio.ErrInvalidWrite,
		)
	}
	perPage := c.options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 {
		return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
	}
	quantum := uint32(c.options.PageSize)
	maxExtent := uint32(c.options.MaxPageSize)
	first := len(c.batchOverflowPieces)
	offset := baseOffset
	logicalID := baseLogicalID
	for valueOffset := 0; valueOffset < len(value); {
		piece := min(perPage, len(value)-valueOffset)
		bound := storeio.OverflowCompressBlockBound(piece)
		used := c.batchOverflowArenaUsed
		if bound <= 0 || bound > len(c.batchOverflowArena)-used {
			return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
		}
		prep, prepErr := storeio.PrepareOverflowPiece(
			c.batchOverflowArena[used:used+bound:used+bound],
			value[valueOffset:valueOffset+piece], quantum,
		)
		if prepErr != nil {
			return storeio.PageRef{}, 0, 0, 0, prepErr
		}
		extent := prep.ExtentSize()
		if extent < quantum || extent > maxExtent ||
			offset > math.MaxUint64-uint64(extent) || logicalID == math.MaxUint64 {
			return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
		}
		if prep.Compressed() {
			c.batchOverflowArenaUsed += prep.StoredLen()
		}
		if pages == 0 {
			head = storeio.PageRef{
				Offset: offset, LogicalID: logicalID,
				Generation: generation, Length: extent,
				Kind: storeio.PageOverflow,
			}
		}
		reserved := c.cache.ReservationBytes(extent)
		if dirtyBytes > math.MaxUint64-reserved {
			return storeio.PageRef{}, 0, 0, 0, storeio.ErrInvalidWrite
		}
		dirtyBytes += reserved
		c.batchOverflowPieces = append(c.batchOverflowPieces, prep)
		c.batchOverflowOffsets = append(c.batchOverflowOffsets, valueOffset)
		offset += uint64(extent)
		logicalID++
		pages++
		valueOffset += piece
	}
	c.batchOverflowChains = append(c.batchOverflowChains, primaryBatchOverflowChain{
		value: &value[0], length: len(value),
		first: first, count: pages, totalBytes: offset - baseOffset,
	})
	return head, offset - baseOffset, dirtyBytes, pages, nil
}

// admitBufferedPrimaryOverflowChain encodes and admits a chain whose identities
// were fixed by planBufferedPrimaryOverflowChain. admitted is updated after
// each successful frame, so a later failure can discard the exact staged prefix
// without leaking dirty cache capacity.
func (c *Table) admitBufferedPrimaryOverflowChain(
	value []byte, generation uint64, head storeio.PageRef,
	fileEnd, nextLogicalID uint64, admitted *[]storeio.PageRef,
) error {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || head.LogicalID == 0 || c.options.PageSize <= 0 ||
		head.Offset%uint64(c.options.PageSize) != 0 {
		return storeio.ErrInvalidWrite
	}
	totalBytes, err := c.preparePrimaryOverflowPieces(value)
	if err != nil {
		return err
	}
	return c.admitPreparedPrimaryOverflowChain(
		value, generation, head, fileEnd, nextLogicalID, admitted,
		totalBytes, c.overflowPreparedScratch, c.overflowOffsetScratch,
	)
}

// admitPreparedPrimaryOverflowChain encodes and admits a chain from pieces that
// were already compressed: prepared[i] is the stored form of the piece starting
// at uncompressed offset offsets[i] of value, and totalBytes is the sum of
// their extents. The pieces must describe exactly the chain planned at head.
func (c *Table) admitPreparedPrimaryOverflowChain(
	value []byte, generation uint64, head storeio.PageRef,
	fileEnd, nextLogicalID uint64, admitted *[]storeio.PageRef,
	totalBytes uint64, prepared []storeio.OverflowPreparedPiece, offsets []int,
) error {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || head.LogicalID == 0 || c.options.PageSize <= 0 ||
		head.Offset%uint64(c.options.PageSize) != 0 ||
		len(prepared) == 0 || len(prepared) != len(offsets) {
		return storeio.ErrInvalidWrite
	}
	pages := len(prepared)
	planned := storeio.PageRef{
		Offset: head.Offset, LogicalID: head.LogicalID,
		Generation: generation, Length: prepared[0].ExtentSize(),
		Kind: storeio.PageOverflow,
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
	quantum := uint32(c.options.PageSize)
	for i := range prepared {
		prep := prepared[i]
		extent := prep.ExtentSize()
		ref := storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: generation, Length: extent,
			Kind: storeio.PageOverflow,
		}
		var next storeio.PageRef
		if i+1 < pages {
			next = storeio.PageRef{
				Offset: offset + uint64(extent), LogicalID: logicalID + 1,
				Generation: generation, Length: prepared[i+1].ExtentSize(),
				Kind: storeio.PageOverflow,
			}
		}
		buf := c.overflowPageScratch[:int(extent)]
		header := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: logicalID, PageSize: extent,
			Total: uint64(len(value)), Offset: uint64(offsets[i]), Next: next,
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			buf, header, prep, fileEnd, nextLogicalID, quantum,
		); err != nil {
			return err
		}
		if err := c.cache.AdmitBufferedDirty(ref, buf, math.MaxUint64); err != nil {
			return err
		}
		*admitted = append(*admitted, ref)
		offset += uint64(extent)
		logicalID++
	}
	return nil
}

// stagePrimaryOverflowChain writes value out of line as a forward-linked chain
// of PageOverflow extents allocated from tx, and returns the head PageRef to
// embed in the leaf record. Each extent is sized to its own compressed (or raw
// when incompressible) piece rounded up to the allocation quantum, capped at
// MaxPageSize, so compressible documents shrink 3x-6x on disk while tiny
// overflows stay one quantum. Pieces are allocated in order so each extent's
// freshly minted LogicalID is strictly less than its successor's, which is
// exactly the forward-link rule the overflow codec enforces
// (Next.LogicalID > header.LogicalID).
func (c *Table) stagePrimaryOverflowChain(
	tx *storeio.WriteTransaction, value []byte, generation uint64,
) (storeio.PageRef, error) {
	return c.stagePrimaryOverflowChainWithPlacement(tx, value, generation, false)
}

func (c *Table) stagePrimaryOverflowChainLow(
	tx *storeio.WriteTransaction, value []byte, generation uint64,
) (storeio.PageRef, error) {
	return c.stagePrimaryOverflowChainWithPlacement(tx, value, generation, true)
}

func (c *Table) stagePrimaryOverflowChainWithPlacement(
	tx *storeio.WriteTransaction, value []byte, generation uint64, lowEnd bool,
) (storeio.PageRef, error) {
	if _, err := c.preparePrimaryOverflowPieces(value); err != nil {
		return storeio.PageRef{}, err
	}
	return c.stagePreparedPrimaryOverflowChain(
		tx, uint64(len(value)), generation, lowEnd,
	)
}

// restagePrimaryOverflowChain carries the volatile overflow chain rooted at
// head into tx as the durable chain a checkpoint mints for it, and appends the
// volatile extents to c.primaryCheckpointVolatileOverflow so their memory-only
// frames drop once the checkpoint publishes. Each piece keeps its stored bytes,
// so nothing is decompressed or compressed again. The volatile chain was cut
// and compressed by preparePrimaryOverflowPieces' rule, so the durable chain is
// byte for byte the one stagePrimaryOverflowChain mints from the resolved
// value. The walk proves the chain contiguous and complete as the resolver
// does.
func (c *Table) restagePrimaryOverflowChain(
	tx *storeio.WriteTransaction, head storeio.PageRef,
	bounds storeio.CommonPrimaryLeafBounds, generation uint64,
) (storeio.PageRef, error) {
	c.overflowPreparedScratch = c.overflowPreparedScratch[:0]
	c.overflowOffsetScratch = c.overflowOffsetScratch[:0]
	arena := c.overflowCarryScratch[:0]
	extents := c.primaryCheckpointVolatileOverflow
	ref := head
	var total, have uint64
	for pages := 0; ref != (storeio.PageRef{}); pages++ {
		if pages > 0 && uint64(pages) > total {
			return storeio.PageRef{}, ErrOverflowChainCorrupt
		}
		lease, err := c.cache.Acquire(ref)
		if err != nil {
			return storeio.PageRef{}, err
		}
		var (
			header storeio.OverflowPageHeader
			piece  storeio.OverflowPreparedPiece
		)
		header, piece, arena, err = storeio.CarryAdmittedCachedOverflowPiece(
			arena, lease.Header(), lease.Payload(), bounds.FileEnd,
			bounds.NextLogicalID, bounds.AllocationQuantum,
		)
		lease.Release()
		if err != nil {
			return storeio.PageRef{}, err
		}
		if pages == 0 {
			if header.Offset != 0 || header.Total == 0 ||
				header.Total > uint64(c.options.MaxDocumentBytes) {
				return storeio.PageRef{}, ErrOverflowChainCorrupt
			}
			total = header.Total
		} else if header.Total != total || header.Offset != have {
			return storeio.PageRef{}, ErrOverflowChainCorrupt
		}
		pieceLen := uint64(piece.UncompressedLen())
		if pieceLen > total-have {
			return storeio.PageRef{}, ErrOverflowChainCorrupt
		}
		c.overflowPreparedScratch = append(c.overflowPreparedScratch, piece)
		c.overflowOffsetScratch = append(c.overflowOffsetScratch, int(have))
		extents = append(extents, ref)
		have += pieceLen
		ref = header.Next
	}
	if cap(arena) <= maxRetainedOverflowCompressScratch {
		c.overflowCarryScratch = arena[:0]
	} else {
		c.overflowCarryScratch = nil
	}
	if have != total {
		return storeio.PageRef{}, ErrOverflowChainCorrupt
	}
	c.primaryCheckpointVolatileOverflow = extents
	return c.stagePreparedPrimaryOverflowChain(tx, total, generation, false)
}

// stagePreparedPrimaryOverflowChain allocates the chain that
// c.overflowPreparedScratch and c.overflowOffsetScratch describe for a value of
// total bytes from tx and encodes every piece into its extent.
func (c *Table) stagePreparedPrimaryOverflowChain(
	tx *storeio.WriteTransaction, total, generation uint64, lowEnd bool,
) (storeio.PageRef, error) {
	quantum := uint32(c.options.PageSize)
	if len(c.overflowPreparedScratch) == 0 ||
		len(c.overflowPreparedScratch) != len(c.overflowOffsetScratch) {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}
	c.overflowChainScratch = c.overflowChainScratch[:0]
	// Reserve every extent first so each piece's Next can name a later, higher-
	// LogicalID extent that already exists.
	for i := range c.overflowPreparedScratch {
		extent := c.overflowPreparedScratch[i].ExtentSize()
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
	}
	// Bounds are read after every allocation so a piece's Next reference resolves
	// against the transaction's advanced FileEnd and NextLogicalID.
	fileEnd := tx.FileEnd()
	nextLogicalID := tx.NextLogicalID()
	for i := range c.overflowChainScratch {
		page := c.overflowChainScratch[i]
		start := c.overflowOffsetScratch[i]
		var next storeio.PageRef
		if i+1 < len(c.overflowChainScratch) {
			next = c.overflowChainScratch[i+1].Ref()
		}
		header := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: page.Ref().LogicalID, PageSize: page.Ref().Length,
			Total: total, Offset: uint64(start), Next: next,
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			page.Bytes(), header, c.overflowPreparedScratch[i], fileEnd, nextLogicalID,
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
func (c *Table) stagePrimaryOverflowChainToSink(
	sink storeio.PrimaryGraphBuildSink, value []byte, generation uint64,
) (storeio.PageRef, error) {
	quantum := uint32(c.options.PageSize)
	if sink == nil || sink.StoreIdentity() != c.storeID ||
		generation != sink.BuildGeneration() {
		return storeio.PageRef{}, fmt.Errorf(
			"%w: overflow value length", storeio.ErrInvalidWrite,
		)
	}
	totalBytes, err := c.preparePrimaryOverflowPieces(value)
	if err != nil {
		return storeio.PageRef{}, err
	}
	pageCount := len(c.overflowPreparedScratch)
	if contiguous, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		if err := contiguous.EnsureContiguousBuildBytes(totalBytes); err != nil {
			return storeio.PageRef{}, err
		}
	}
	finalNextLogicalID := sink.BuildNextLogicalID() + uint64(pageCount)
	if finalNextLogicalID < sink.BuildNextLogicalID() {
		return storeio.PageRef{}, storeio.ErrInvalidWrite
	}
	total := uint64(len(value))
	var head, expected storeio.PageRef
	for i := range c.overflowPreparedScratch {
		prep := c.overflowPreparedScratch[i]
		extent := prep.ExtentSize()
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
		var next storeio.PageRef
		if i+1 < pageCount {
			next = storeio.PageRef{
				Offset:    ref.Offset + uint64(ref.Length),
				LogicalID: ref.LogicalID + 1, Generation: generation,
				Length: c.overflowPreparedScratch[i+1].ExtentSize(),
				Kind:   storeio.PageOverflow,
			}
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			page.Bytes(),
			storeio.OverflowPageHeader{
				StoreID: c.storeID, Generation: generation,
				LogicalID: ref.LogicalID, PageSize: ref.Length,
				Total: total, Offset: uint64(c.overflowOffsetScratch[i]), Next: next,
			},
			prep, sink.BuildFileEnd(), finalNextLogicalID, quantum,
		); err != nil {
			return storeio.PageRef{}, err
		}
		if err := page.Stage(); err != nil {
			return storeio.PageRef{}, err
		}
		expected = next
	}
	return head, nil
}

// mintBufferedPrimaryOverflowChain stores value out of line as a forward-linked
// chain of PageOverflow extents admitted as VOLATILE, memory-only buffered-dirty
// frames — the deferred-canonical lane writes no device bytes at Put. It lays the
// chain out starting at baseOffset (a quantum-aligned offset in the table's
// volatile file region) with fresh logical IDs from baseLogicalID, exactly as a
// write transaction would allocate them, so the returned head embeds in the leaf
// and every forward link validates once the caller advances the visible FileEnd
// and NextLogicalID to cover the chain. It returns the head PageRef, the total
// file bytes the chain occupies (so the caller places the leaf immediately past
// it and advances FileEnd), and the extent count (so the caller advances
// NextLogicalID). Extents ascend in both offset and logical ID, which is exactly
// the forward-link rule the overflow codec enforces (Next.LogicalID > header's).
func (c *Table) mintBufferedPrimaryOverflowChain(
	value []byte, generation uint64,
	baseOffset, baseLogicalID uint64,
) (head storeio.PageRef, totalBytes uint64, pages int, err error) {
	if len(value) == 0 || len(value) > c.options.MaxDocumentBytes ||
		generation == 0 || baseLogicalID == 0 || c.options.PageSize <= 0 ||
		baseOffset%uint64(c.options.PageSize) != 0 {
		return storeio.PageRef{}, 0, 0, fmt.Errorf(
			"%w: overflow value layout", storeio.ErrInvalidWrite,
		)
	}
	totalBytes, err = c.preparePrimaryOverflowPieces(value)
	if err != nil {
		return storeio.PageRef{}, 0, 0, err
	}
	pages = len(c.overflowPreparedScratch)
	if baseOffset > math.MaxUint64-totalBytes ||
		uint64(pages) > math.MaxUint64-baseLogicalID {
		return storeio.PageRef{}, 0, 0, storeio.ErrInvalidWrite
	}
	head = storeio.PageRef{
		Offset: baseOffset, LogicalID: baseLogicalID,
		Generation: generation, Length: c.overflowPreparedScratch[0].ExtentSize(),
		Kind: storeio.PageOverflow,
	}
	fileEnd := baseOffset + totalBytes
	nextLogicalID := baseLogicalID + uint64(pages)
	if cap(c.overflowPageScratch) < c.options.MaxPageSize {
		c.overflowPageScratch = make([]byte, c.options.MaxPageSize)
	}
	offset := head.Offset
	logicalID := head.LogicalID
	quantum := uint32(c.options.PageSize)
	for i := range c.overflowPreparedScratch {
		prep := c.overflowPreparedScratch[i]
		extent := prep.ExtentSize()
		ref := storeio.PageRef{
			Offset: offset, LogicalID: logicalID,
			Generation: generation, Length: extent,
			Kind: storeio.PageOverflow,
		}
		var next storeio.PageRef
		if i+1 < pages {
			next = storeio.PageRef{
				Offset: offset + uint64(extent), LogicalID: logicalID + 1,
				Generation: generation, Length: c.overflowPreparedScratch[i+1].ExtentSize(),
				Kind: storeio.PageOverflow,
			}
		}
		buf := c.overflowPageScratch[:int(extent)]
		header := storeio.OverflowPageHeader{
			StoreID: c.storeID, Generation: generation,
			LogicalID: logicalID, PageSize: extent,
			Total: uint64(len(value)), Offset: uint64(c.overflowOffsetScratch[i]), Next: next,
		}
		if _, err := storeio.EncodePreparedOverflowPage(
			buf, header, prep, fileEnd, nextLogicalID, quantum,
		); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
		if err := c.cache.AdmitBufferedDirty(ref, buf, math.MaxUint64); err != nil {
			return storeio.PageRef{}, 0, 0, err
		}
		c.primaryMutationAdmitted = append(c.primaryMutationAdmitted, ref)
		offset += uint64(extent)
		logicalID++
	}
	return head, totalBytes, pages, nil
}

// appendPrimaryOverflowValue walks the overflow chain rooted at first and
// appends the reassembled value to dst. Every extent is checksum- and
// bounds-validated by the page codec against the reader's snapshot bounds; the
// walk additionally proves the pieces are contiguous (each Offset equals the
// running length) and sum to a single agreed Total, so a grafted or reordered
// chain fails closed rather than yielding a silently wrong value.
func (c *Table) appendPrimaryOverflowValue(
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
func (c *Table) appendPrimaryOverflowValueWithReserve(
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
		header, err := storeio.PeekAdmittedCachedOverflowHeader(
			lease.Header(), lease.Payload(), bounds.FileEnd, bounds.NextLogicalID,
			bounds.AllocationQuantum,
		)
		if err != nil {
			lease.Release()
			return dst, false, err
		}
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
		before := len(dst)
		_, dst, err = storeio.ReadAdmittedCachedOverflowPage(
			dst, lease.Header(), lease.Payload(), bounds.FileEnd, bounds.NextLogicalID,
			bounds.AllocationQuantum,
		)
		if err != nil {
			lease.Release()
			return dst[:before], false, err
		}
		pieceLen := uint64(len(dst) - before)
		if pieceLen > total-have {
			lease.Release()
			return dst[:before], false, ErrOverflowChainCorrupt
		}
		have += pieceLen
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
func (c *Table) collectPrimaryOverflowExtents(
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
		have += uint64(view.UncompressedLen())
		ref = header.Next
		lease.Release()
	}
	if have != total {
		return dst, ErrOverflowChainCorrupt
	}
	return dst, nil
}

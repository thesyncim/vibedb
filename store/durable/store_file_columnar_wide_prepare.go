package durable

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
)

type wideBlockPrepared struct {
	firstKey []byte
	lastKey  []byte
	rowCount int
	colCount int
	keyBlock []byte
	ordinal  bool
	stripe   []byte
	skipMeta []byte
}

// PreparedWideBlock owns one encoded VCLF block. Its zero value is ready for
// Prepare. Copies and views are read-only borrows. Keep the owner unchanged
// until every reader, including PutColumnarWideBlocks or AppendColumnarWideBlocks,
// has returned. Then Prepare can reuse the storage or ResetBounded can trim it.
type PreparedWideBlock struct {
	blk   wideBlockPrepared
	arena []byte
}

// Rows returns the number of rows encoded in the prepared wide block.
func (b PreparedWideBlock) Rows() int { return b.blk.rowCount }

// ApproxBytes returns the approximate encoded byte footprint of the block.
func (b PreparedWideBlock) ApproxBytes() int {
	return len(b.blk.keyBlock) + len(b.blk.stripe) + len(b.blk.skipMeta)
}

// FirstKey returns a copy-free view of the block's minimum physical key.
func (b PreparedWideBlock) FirstKey() []byte { return b.blk.firstKey }

// LastKey returns a copy-free view of the block's maximum physical key.
func (b PreparedWideBlock) LastKey() []byte { return b.blk.lastKey }

// Stripe returns a copy-free view of the block's encoded VCSD wide stripe.
func (b PreparedWideBlock) Stripe() []byte { return b.blk.stripe }

// ResetBounded ends all borrows and returns the retained byte capacity.
// A nonpositive budget drops the output buffer.
func (b *PreparedWideBlock) ResetBounded(maxBytes int) int {
	b.blk = wideBlockPrepared{}
	b.arena = memlife.ReuseBytes(b.arena, max(0, maxBytes))
	return cap(b.arena)
}

// WideBlockScratch belongs to one preparation worker. The zero value grows
// on demand. The worker may reuse it as soon as Prepare returns, even while
// completed blocks are being published. Do not copy it after first use.
type WideBlockScratch struct {
	enc     columnbatch.StripeEncoder
	builder storeio.ColumnarWideLeafBuilder
	sort    wideClusterScratch
}

// ResetBounded releases large buffers before reusing a worker.
func (s *WideBlockScratch) ResetBounded() {
	s.enc.ResetScratch()
	s.builder.Reset()
	s.sort.resetBounded()
}

var (
	errWideBlockOverflow = fmt.Errorf("%w: clustered key overflow", storeio.ErrInvalidWrite)
	errWideBlockSize     = fmt.Errorf("%w: wide stripe exceeds %d bytes", storeio.ErrInvalidWrite, storeio.ColumnarWideMaxStripeBytes)
)

// Prepare encodes up to 65,536 rows. With clusterByCols it assigns 8-byte
// big-endian ordinals from blockBaseRow in stable cluster order. Otherwise
// keys must provide one strictly ordered key per row. Inputs are borrowed
// only for the call and must not alias b. A failed call leaves b empty.
// The output arena and worker buffers grow as needed for larger inputs.
func (b *PreparedWideBlock) Prepare(
	keys [][]byte,
	wb *columnbatch.WideBatch,
	clusterByCols, skipTextCols []int,
	blockBaseRow uint64,
	s *WideBlockScratch,
) error {
	b.blk = wideBlockPrepared{}
	if s == nil || wb == nil || wb.Rows == 0 {
		return columnbatch.ErrInvalidBatch
	}
	// Sorting reads vectors and packed references before the encoder does.
	if err := wb.Validate(); err != nil {
		return err
	}

	// Append all sections into one arena. Only take views after the final
	// append, since capacity growth may have moved the earlier sections.
	dst := b.arena[:0]
	var err error
	var first, last, keyEnd int
	ordinal := len(clusterByCols) != 0
	if ordinal {
		if blockBaseRow > math.MaxUint64-uint64(wb.Rows-1) {
			return errWideBlockOverflow
		}
		defer s.sort.detach()
		wb, err = s.sort.cluster(wb, clusterByCols)
		if err != nil {
			return err
		}
		dst = binary.BigEndian.AppendUint64(dst, blockBaseRow)
		dst = binary.BigEndian.AppendUint64(dst, blockBaseRow+uint64(wb.Rows-1))
		first, last, keyEnd = 0, 8, 8
	} else {
		if len(keys) != wb.Rows {
			return columnbatch.ErrInvalidBatch
		}
		dst, err = storeio.EncodeColumnarKeyBlockInto(dst, keys)
		if err != nil {
			return err
		}
		first, keyEnd = len(dst), len(dst)
		dst = append(dst, keys[0]...)
		last = len(dst)
		dst = append(dst, keys[len(keys)-1]...)
	}
	stripe := len(dst)
	dst, err = s.enc.EncodeWideStripe(dst, wb)
	if err != nil {
		return err
	}
	skip := len(dst)
	if skip-stripe > storeio.ColumnarWideMaxStripeBytes {
		return errWideBlockSize
	}
	s.builder.Reset()
	dst, err = storeio.BuildColumnarWideSkipMetaInto(dst, wb, skipTextCols, &s.builder)
	if err != nil {
		return err
	}
	b.arena = dst
	b.blk = wideBlockPrepared{
		firstKey: dst[first:last:last], lastKey: dst[last:stripe:stripe],
		rowCount: wb.Rows, colCount: len(wb.Cols), ordinal: ordinal,
		keyBlock: dst[:keyEnd:keyEnd], stripe: dst[stripe:skip:skip],
		skipMeta: dst[skip:len(dst):len(dst)],
	}
	return nil
}

// A synchronous writer owns every pending block through publication or abort.
// Expiry can reuse a single block after StageRawLeaf has copied it.
type wideBlockWriter struct {
	scratch        WideBlockScratch
	blocks         []PreparedWideBlock
	plans          []wideExpirePlan
	batch          columnbatch.WideBatch
	keys, scanKeys ColumnarKeys
	last           [columnbatch.MaxLeafKeyBytes]byte
}

var wideBlockWriters scratchlease.Pool[wideBlockWriter]

func acquireWideBlockWriter() *wideBlockWriter {
	if w := wideBlockWriters.Get(); w != nil {
		return w
	}
	return new(wideBlockWriter)
}

func (w *wideBlockWriter) nextBlock() *PreparedWideBlock {
	i := len(w.blocks)
	if i == cap(w.blocks) {
		w.blocks = append(w.blocks, PreparedWideBlock{})
	} else {
		w.blocks = w.blocks[:i+1]
	}
	return &w.blocks[i]
}

func (w *wideBlockWriter) release() {
	w.scratch.ResetBounded()
	w.plans = memlife.ReuseCap(w.plans, 4096)
	if cap(w.blocks) > 256 {
		w.blocks = nil
	} else {
		budget := 2 * storeio.ColumnarWideMaxStripeBytes
		// Inactive slots may still own storage from a longer previous seal.
		all := w.blocks[:cap(w.blocks)]
		for i := range all {
			budget -= all[i].ResetBounded(budget)
		}
		w.blocks = all[:0]
	}
	trimWideBatch(&w.batch)
	for _, k := range []*ColumnarKeys{&w.keys, &w.scanKeys} {
		k.Keys = memlife.ResetSlice(k.Keys[:cap(k.Keys)], 2*storeio.ColumnarWideLeafMaxRows)
		k.arena = memlife.ReuseBytes(k.arena, storeio.ColumnarWideMaxStripeBytes)
	}
	wideBlockWriters.Put(w)
}

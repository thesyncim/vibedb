package exchange

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/query"
)

const (
	// blockArenaSlabMinBytes is the threshold for backing legacy block staging
	// arenas with the bounded memlife.OffHeapSlab pool.
	blockArenaSlabMinBytes  = 64 << 10
	blockArenaSlabSlotBytes = 64 << 10
	blockArenaSlabPoolSlots = 32
)

var (
	blockArenaSlabOnce sync.Once
	blockArenaSlabPool *memlife.OffHeapSlab
)

func sharedBlockArenaSlab() *memlife.OffHeapSlab {
	blockArenaSlabOnce.Do(func() {
		s, err := memlife.NewOffHeapSlab(
			memlife.TagStorageSlab,
			blockArenaSlabSlotBytes,
			blockArenaSlabPoolSlots,
			true,
		)
		if err == nil {
			blockArenaSlabPool = s
		}
	})
	return blockArenaSlabPool
}

type blockArenaLease struct {
	buf    []byte
	pool   *memlife.OffHeapSlab
	handle memlife.SlabHandle
}

func acquireBlockArenaSlot() blockArenaLease {
	if pool := sharedBlockArenaSlab(); pool != nil {
		if h, buf, ok := pool.Alloc(); ok {
			return blockArenaLease{buf: buf, pool: pool, handle: h}
		}
	}
	return blockArenaLease{}
}

func (l *blockArenaLease) isOffHeap() bool {
	return l != nil && l.pool != nil && l.handle != 0
}

func (l *blockArenaLease) release() {
	if l == nil {
		return
	}
	if l.pool != nil && l.handle != 0 {
		_ = l.pool.Free(l.handle)
	}
	*l = blockArenaLease{}
}

const (
	minBlockBytes = 16

	MaxBlockColumns uint32 = 1 << 16
	MaxBlockCells   uint64 = 1 << 20
)

var (
	ErrBlockLimit = errors.New("exchange: row block exceeds its row, cell, or byte bound")
	ErrBlockData  = errors.New("exchange: row block data is malformed")
)

// ValidBlockLimits reports whether one negotiated intermediate block shape is
// within the hard exchange bounds.
func ValidBlockLimits(columns, maxRows, maxBytes uint32) bool {
	return columns != 0 && columns <= MaxBlockColumns &&
		maxRows != 0 && maxRows <= MaxBatchRows && maxBytes >= minBlockBytes &&
		maxBytes <= MaxBatchBytes && uint64(columns)*uint64(maxRows) <= MaxBlockCells
}

// AppendBlock appends rows as one block of typed columns, using XCB2/CSB2
// when eligible and falling back cleanly to colwire v1 otherwise. It refuses
// a block of more than maxBytes.
func AppendBlock(dst []byte, rows *colwire.Rows, maxBytes uint32) ([]byte, error) {
	start := len(dst)
	if rows.Len() >= xcb2MinRows && rows.Columns() > 0 {
		enc := csb2EncPool.Get()
		out, ok := enc.tryEncodeRows(dst, rows)
		csb2EncPool.Put(enc)
		if ok {
			if uint64(len(out)-start) > uint64(maxBytes) {
				return out[:start], ErrBlockLimit
			}
			return out, nil
		}
		dst = out[:start]
	}
	return appendLegacyBlock(dst, rows, maxBytes)
}

func appendLegacyBlock(dst []byte, rows *colwire.Rows, maxBytes uint32) ([]byte, error) {
	w := writers.Get()
	defer putWriter(w)
	start := len(dst)
	w.Reset(rows.Columns(), dst)
	if err := w.EncodeRows(rows); err != nil {
		return dst, err
	}
	out := w.Finish()
	if uint64(len(out)-start) > uint64(maxBytes) {
		return out[:start], ErrBlockLimit
	}
	return out, nil
}

var writers = memlife.NewPool(func() *colwire.StreamWriter {
	// A block is one batch, so nothing is written before Finish.
	return colwire.NewStreamWriter(0, colwire.StreamOptions{
		Options:   colwire.Options{LZ4: true},
		BatchRows: int(MaxBatchRows) + 1, Small: true,
	})
}, func(w *colwire.StreamWriter) bool {
	w.Release()
	return true
})

func putWriter(w *colwire.StreamWriter) {
	writers.Put(w)
}

// ReadBlock reads a batch's block of columns columns into rows. The cells
// borrow batch.Data, and decoder until it is used again or detached.
func ReadBlock(decoder *colwire.Decoder, rows *colwire.Rows, batch *Batch, columns int) error {
	if isXCB2(batch.Data) {
		return readXCB2(rows, batch, columns, nil)
	}
	err := decoder.DecodeRows(rows, batch.Data, colwire.DecodeLimits{
		Columns: columns, Rows: int(batch.Rows), Cells: int(MaxBlockCells), Bytes: maxDecodedBlock,
	})
	if err != nil {
		return errors.Join(ErrBlockData, err)
	}
	if uint32(rows.Len()) != batch.Rows {
		return ErrBlockData
	}
	return nil
}

// maxDecodedBlock bounds what a block decodes to. A block's cells count toward
// MaxBatchBytes by at least the length of their texts.
const maxDecodedBlock = 4 * int(MaxBatchBytes)

// cellBytes bounds what one cell adds to a block, over all encodings.
func cellBytes(cell *query.Cell) int {
	const lengths = 6 // a value's length, and its code in a dictionary
	if raw := cell.Payload(); raw != nil {
		return max(len(raw)+lengths, 12) // 12 for a mantissa and its scale
	}
	if _, ok := cell.Int64(); ok {
		return 10
	}
	// A string may escape every byte, and a computed number has no text yet.
	return int(6*query.OwnedCellBytes(*cell)) + 32 + lengths
}

// Fit returns how many rows from position from on go into one block. It is at
// least one while rows remain: a row that is too large fails in AppendBlock.
func Fit(rows *colwire.Rows, from int, maxRows, maxBytes uint32) int {
	size, end := colwire.EmptyBound(rows.Columns()), min(rows.Len(), from+int(maxRows))
	for at := from; at < end; at++ {
		for c := range rows.Columns() {
			size += cellBytes(&rows.Column(c)[at])
		}
		if size > int(maxBytes) {
			return max(at-from, 1)
		}
	}
	return end - from
}

// heldRows is the rows from which a block is encoded as they come. It is enough
// for the encoder to choose how a column holds its strings.
const heldRows = 256

// block collects the rows of one partition until they are sent. Homogeneous
// CSB2-eligible blocks stage rows in pointer-free noscan column buffers and
// encode directly via CSB2; incompatible blocks fall back seamlessly to
// colwire v1 held cells and StreamWriter.
type block struct {
	stage      []csb2ColStage // pointer-free noscan column buffers
	staging    bool           // true while all rows live in stage
	stageDead  bool           // true once a cell disqualified this block from CSB2
	held       colwire.Rows
	arena      []byte
	arenaLease blockArenaLease
	writer     *colwire.StreamWriter // nil while every row is staged or held
	rows       int
	size       int // bounds the encoded rows
}

func (b *block) prepareArena() (prevOffHeap bool, prevLeaseCap int) {
	if len(b.arena) == 0 && b.size >= blockArenaSlabMinBytes && !b.arenaLease.isOffHeap() {
		if lease := acquireBlockArenaSlot(); lease.isOffHeap() {
			b.arenaLease = lease
			b.arena = lease.buf[:0]
		}
	}
	return b.arenaLease.isOffHeap(), cap(b.arenaLease.buf)
}

func (b *block) reconcileArena(prevOffHeap bool, prevLeaseCap int) {
	if prevOffHeap && cap(b.arena) != prevLeaseCap {
		b.arenaLease.release()
	}
}

// addIndexed appends rows[positions] directly into pointer-free staging when
// eligible, falling back cleanly to held/StreamWriter if any cell is incompatible.
func (b *block) addIndexed(dst []byte, rows *colwire.Rows, positions []int32, part *colwire.Rows) error {
	if len(positions) == 0 {
		return nil
	}
	if b.writer == nil && !b.stageDead {
		wasEmpty := b.rows == 0
		if wasEmpty {
			b.staging = true
		}
		if b.staging {
			if len(b.stage) == 0 {
				b.stage = make([]csb2ColStage, rows.Columns())
			}
			// Save stage lengths in case a column fails mid-append.
			ok := true
			prevRows := b.rows
			for c := range b.stage {
				if !b.stage[c].appendCells(rows.Column(c), positions, wasEmpty) {
					ok = false
					break
				}
			}
			if ok {
				b.rows += len(positions)
				return nil
			}
			// Roll back partial append on the failing column and earlier columns.
			for c := range b.stage {
				b.stage[c].truncate(prevRows)
			}
			// Materialize previously staged rows into held and switch to legacy path.
			if prevRows > 0 {
				prevOffHeap, prevLeaseCap := b.prepareArena()
				var err error
				b.arena, err = materializeStageToHeld(b.stage, prevRows, &b.held, b.arena[:0])
				b.reconcileArena(prevOffHeap, prevLeaseCap)
				if err != nil {
					b.releaseArena()
					return err
				}
			}
			for c := range b.stage {
				b.stage[c].reset()
			}
			b.staging = false
			b.stageDead = true
		}
	}
	part.Gather(rows, positions)
	return b.addLegacy(dst, part)
}

func (b *block) addLegacy(dst []byte, rows *colwire.Rows) error {
	b.rows += rows.Len()
	if b.writer == nil {
		if b.held.Len()+rows.Len() < heldRows {
			prevOffHeap, prevLeaseCap := b.prepareArena()
			b.arena = b.held.AppendOwnedInto(b.arena, rows)
			b.reconcileArena(prevOffHeap, prevLeaseCap)
			return nil
		}
		b.open(dst)
		err := b.writer.AppendRows(&b.held)
		b.release()
		if err != nil {
			return err
		}
	}
	return b.writer.AppendRows(rows)
}

func (b *block) open(dst []byte) {
	b.writer = writers.Get()
	b.writer.Reset(b.held.Columns(), dst)
}

func (b *block) releaseArena() {
	if b.arenaLease.isOffHeap() {
		b.arenaLease.release()
		b.arena = nil
		return
	}
	b.arena = b.arena[:0]
}

func (b *block) release() {
	b.held.Reset(b.held.Columns())
	b.releaseArena()
}

// finish returns the encoded block.
func (b *block) finish(dst []byte, csb2 *csb2EncState) ([]byte, error) {
	if b.staging {
		if b.rows >= xcb2MinRows && csb2 != nil {
			if out, ok := csb2.encodeStages(dst, b.stage, b.rows); ok {
				return out, nil
			}
		}
		// Small block (< xcb2MinRows) or CSB2 encode decline: materialize once to legacy.
		prevOffHeap, prevLeaseCap := b.prepareArena()
		var err error
		b.arena, err = materializeStageToHeld(b.stage, b.rows, &b.held, b.arena[:0])
		b.reconcileArena(prevOffHeap, prevLeaseCap)
		if err != nil {
			b.releaseArena()
			return nil, err
		}
		for c := range b.stage {
			b.stage[c].reset()
		}
		b.staging = false
	}
	if b.writer == nil {
		b.open(dst)
		err := b.writer.EncodeRows(&b.held)
		b.release()
		if err != nil {
			return nil, err
		}
	}
	return b.writer.Finish(), nil
}

func (b *block) reset(columns int) {
	if b.writer != nil {
		putWriter(b.writer)
		b.writer = nil
	}
	b.held.Reset(columns)
	b.releaseArena()
	for c := range b.stage {
		b.stage[c].reset()
	}
	b.staging = false
	b.stageDead = false
	b.rows, b.size = 0, colwire.EmptyBound(columns)
}

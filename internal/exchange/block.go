package exchange

import (
	"errors"
	"sync"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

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

// AppendBlock appends rows as one block of typed columns, the encoding of a
// shard's result, and refuses a block of more than maxBytes.
func AppendBlock(dst []byte, rows *colwire.Rows, maxBytes uint32) ([]byte, error) {
	w := writers.Get().(*colwire.StreamWriter)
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

var writers = sync.Pool{New: func() any {
	// A block is one batch, so nothing is written before Finish.
	return colwire.NewStreamWriter(0, colwire.StreamOptions{
		Options:   colwire.Options{LZ4: true},
		BatchRows: int(MaxBatchRows) + 1, Small: true,
	})
}}

func putWriter(w *colwire.StreamWriter) {
	w.Release()
	writers.Put(w)
}

// ReadBlock reads a batch's block of columns columns into rows. The cells
// borrow batch.Data, and decoder until it is used again or detached.
func ReadBlock(decoder *colwire.Decoder, rows *colwire.Rows, batch *Batch, columns int) error {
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

// block collects the rows of one partition until they are sent: the first few
// as cells, whose texts are copied into arena, and all of them encoded once
// they are heldRows.
type block struct {
	held   colwire.Rows
	arena  []byte
	writer *colwire.StreamWriter // nil while every row is held
	rows   int
	size   int // bounds the encoded rows
}

// add copies rows. Every block of a producer shares dst: only finish writes to
// it, and only one block is finished at a time.
func (b *block) add(dst []byte, rows *colwire.Rows) error {
	b.rows += rows.Len()
	if b.writer == nil {
		if b.held.Len()+rows.Len() < heldRows {
			b.arena = b.held.AppendOwnedInto(b.arena, rows)
			return nil
		}
		b.open(dst)
		if err := b.writer.AppendRows(&b.held); err != nil {
			return err
		}
		b.release()
	}
	return b.writer.AppendRows(rows)
}

func (b *block) open(dst []byte) {
	b.writer = writers.Get().(*colwire.StreamWriter)
	b.writer.Reset(b.held.Columns(), dst)
}

func (b *block) release() {
	b.held.Reset(b.held.Columns())
	b.arena = b.arena[:0]
}

// finish returns the encoded block.
func (b *block) finish(dst []byte) ([]byte, error) {
	if b.writer == nil {
		b.open(dst)
		if err := b.writer.EncodeRows(&b.held); err != nil {
			return nil, err
		}
		b.release()
	}
	return b.writer.Finish(), nil
}

func (b *block) reset(columns int) {
	if b.writer != nil {
		putWriter(b.writer)
		b.writer = nil
	}
	b.rows, b.size = 0, colwire.EmptyBound(columns)
}

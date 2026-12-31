package tableaccess

import "github.com/thesyncim/vibedb/pkg/storeio"

// RowBatch holds a batch of (key, document) rows, or the columns of a batch of
// rows for a scan that asked for them with [NewColumnScan].
//
// Rows a backend can only lend for a callback (durable pages) are copied
// once into one pointer-free arena with three uint32 offsets per row, so the
// garbage collector never scans their bytes. Rows that stay valid for the
// snapshot's life (heap chunks) are lent as views and copied not at all.
// A batch is either owned or borrowed until Reset. Key and Doc inline to a
// bounds check and a slice expression in either mode.
type RowBatch struct {
	data  []byte
	off   []uint32 // owned row i: key data[off[3i]:off[3i+1]], doc data[off[3i+1]:off[3i+2]]
	views [][]byte // borrowed row i: key views[2i], doc views[2i+1]

	columns []storeio.ColumnBlock // instead of rows, always borrowed
	rows    int                   // rows columns stands for
}

// Columns returns the batch's columns in the order the scan named them, or nil
// when the batch holds documents. A batch of columns has neither keys nor
// documents. The columns are lent until the sink returns.
func (b *RowBatch) Columns() []storeio.ColumnBlock { return b.columns }

// Len reports the number of rows.
func (b *RowBatch) Len() int { return len(b.off)/3 + len(b.views)/2 + b.rows }

// Reset empties the batch and keeps its capacity.
func (b *RowBatch) Reset() {
	b.data = b.data[:0]
	b.off = b.off[:0]
	clear(b.views)
	b.views = b.views[:0]
	b.columns, b.rows = nil, 0
}

// Bytes reports the key and document bytes the batch owns.
func (b *RowBatch) Bytes() int { return len(b.data) }

// Cap reports the bytes of scratch the batch keeps between uses.
func (b *RowBatch) Cap() int { return cap(b.data) + 4*cap(b.off) + 24*cap(b.views) }

// Key returns row i's key, borrowed from the batch.
func (b *RowBatch) Key(i int) []byte {
	if len(b.views) != 0 {
		return b.views[2*i]
	}
	end := b.off[3*i+1]
	return b.data[b.off[3*i]:end:end]
}

// Doc returns row i's document, borrowed from the batch.
func (b *RowBatch) Doc(i int) []byte {
	if len(b.views) != 0 {
		return b.views[2*i+1]
	}
	end := b.off[3*i+2]
	return b.data[b.off[3*i+1]:end:end]
}

// Append copies one row into the batch.
func (b *RowBatch) Append(key, doc []byte) {
	start := uint32(len(b.data))
	b.data = append(b.data, key...)
	mid := uint32(len(b.data))
	b.data = append(b.data, doc...)
	b.off = append(b.off, start, mid, uint32(len(b.data)))
}

// AppendString copies one row whose key is a string.
func (b *RowBatch) AppendString(key string, doc []byte) {
	start := uint32(len(b.data))
	b.data = append(b.data, key...)
	mid := uint32(len(b.data))
	b.data = append(b.data, doc...)
	b.off = append(b.off, start, mid, uint32(len(b.data)))
}

// moveRow makes row dst the row now at src, dst <= src. Only the row's
// offsets or views move; an owned row's bytes stay where they are.
func (b *RowBatch) moveRow(dst, src int) {
	if dst == src {
		return
	}
	if len(b.views) != 0 {
		b.views[2*dst], b.views[2*dst+1] = b.views[2*src], b.views[2*src+1]
		return
	}
	o := b.off
	d, s := 3*dst, 3*src
	o[d], o[d+1], o[d+2] = o[s], o[s+1], o[s+2]
}

// truncate keeps the first n rows. An owned batch keeps its bytes until
// Reset, so a filtered batch never copies a surviving row.
func (b *RowBatch) truncate(n int) {
	if len(b.views) != 0 {
		clear(b.views[2*n:])
		b.views = b.views[:2*n]
		return
	}
	b.off = b.off[:3*n]
}

// adoptTail records a row whose key and document a backend already wrote
// as the last bytes of the batch buffer: key data[start:mid], document
// data[mid:]. It copies nothing.
func (b *RowBatch) adoptTail(start, mid int) {
	b.off = append(b.off, uint32(start), uint32(mid), uint32(len(b.data)))
}

// tail returns where the next row starts in the batch buffer.
func (b *RowBatch) tail() int {
	if len(b.off) == 0 {
		return 0
	}
	return int(b.off[len(b.off)-1])
}

// appendBorrowed adds a row the batch does not own. The caller guarantees
// key and doc stay valid and unchanged until the batch is Reset.
func (b *RowBatch) appendBorrowed(key, doc []byte) {
	b.views = append(b.views, key[:len(key):len(key)], doc[:len(doc):len(doc)])
}

// AppendBorrowed adds a row the batch does not own, for backends outside
// this package. The caller guarantees key and doc stay valid and unchanged
// until the batch is Reset. A batch holds either borrowed or owned rows,
// never both.
func AppendBorrowed(b *RowBatch, key, doc []byte) { b.appendBorrowed(key, doc) }

// appendKeyed appends key and then lets fill append the row's document
// directly into the batch buffer, so a backend that can copy out of its
// pages writes the document exactly once. A row fill reports missing is
// rolled back.
func (b *RowBatch) appendKeyed(key []byte, fill func(dst []byte) ([]byte, bool, error)) (bool, error) {
	start := len(b.data)
	b.data = append(b.data, key...)
	mid := len(b.data)
	data, found, err := fill(b.data)
	if err != nil || !found {
		b.data = b.data[:start]
		return false, err
	}
	b.data = data
	b.off = append(b.off, uint32(start), uint32(mid), uint32(len(b.data)))
	return true, nil
}

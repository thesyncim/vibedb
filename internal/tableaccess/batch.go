package tableaccess

// RowBatch holds up to a batch of (key, document) rows in two pointer-free
// buffers, so the garbage collector never scans its contents and a batch is
// reused across calls without allocating once it has grown.
//
// Row i's key is data[ends[2i-1]:ends[2i]] and its document is
// data[ends[2i]:ends[2i+1]], with ends[-1] taken as 0.
//
// A backend whose rows are immutable for the life of its snapshot (the heap
// store) lends them instead: a borrowed batch holds views and copies
// nothing. A batch is either owned or borrowed until Reset.
type RowBatch struct {
	data  []byte
	ends  []uint32
	views [][]byte // borrowed key, doc pairs
}

// Len reports the number of rows.
func (b *RowBatch) Len() int { return (len(b.ends) + len(b.views)) / 2 }

// Reset empties the batch and keeps its capacity.
func (b *RowBatch) Reset() {
	b.data = b.data[:0]
	b.ends = b.ends[:0]
	clear(b.views)
	b.views = b.views[:0]
}

// appendBorrowed adds a row the batch does not own. The caller guarantees
// key and doc stay valid and unchanged until the batch is Reset.
func (b *RowBatch) appendBorrowed(key, doc []byte) {
	b.views = append(b.views, key, doc)
}

// Bytes reports the key and document bytes the batch holds.
func (b *RowBatch) Bytes() int { return len(b.data) }

// Append copies one row into the batch.
func (b *RowBatch) Append(key, doc []byte) {
	b.data = append(b.data, key...)
	b.ends = append(b.ends, uint32(len(b.data)))
	b.data = append(b.data, doc...)
	b.ends = append(b.ends, uint32(len(b.data)))
}

// AppendString copies one row whose key is a string.
func (b *RowBatch) AppendString(key string, doc []byte) {
	b.data = append(b.data, key...)
	b.ends = append(b.ends, uint32(len(b.data)))
	b.data = append(b.data, doc...)
	b.ends = append(b.ends, uint32(len(b.data)))
}

// Key returns row i's key, borrowed from the batch.
func (b *RowBatch) Key(i int) []byte {
	if len(b.views) != 0 {
		return b.views[2*i]
	}
	start := uint32(0)
	if i > 0 {
		start = b.ends[2*i-1]
	}
	end := b.ends[2*i]
	return b.data[start:end:end]
}

// Doc returns row i's document, borrowed from the batch.
func (b *RowBatch) Doc(i int) []byte {
	if len(b.views) != 0 {
		return b.views[2*i+1]
	}
	start, end := b.ends[2*i], b.ends[2*i+1]
	return b.data[start:end:end]
}

// appendKeyed appends key and then lets fill append the row's document
// directly into the batch buffer, so a backend that can copy out of its
// pages writes the document exactly once. A row fill reports missing is
// rolled back.
func (b *RowBatch) appendKeyed(key []byte, fill func(dst []byte) ([]byte, bool, error)) (bool, error) {
	mark := len(b.data)
	b.data = append(b.data, key...)
	keyEnd := len(b.data)
	data, found, err := fill(b.data)
	if err != nil || !found {
		b.data = b.data[:mark]
		return false, err
	}
	b.data = data
	b.ends = append(b.ends, uint32(keyEnd), uint32(len(b.data)))
	return true, nil
}

// Package tableaccess is the storage contract the unified SQL engine runs
// on. The statement layer and the operator set read and write tables only
// through Reader, Writer and Txn; the memory store, the durable store and
// the cluster router implement them.
//
// The contract is batch-shaped so dispatch is paid once per batch, not once
// per row: a Reader fills a caller-owned RowBatch, and a sink sees one
// borrowed RowBatch at a time. Implementations are long-lived pointer types,
// so passing one as an interface never allocates.
package tableaccess

import (
	"context"
	"errors"
)

// DefaultBatchRows is the number of rows a scan delivers per batch when the
// caller does not choose one. It keeps a batch of small documents inside L2.
const DefaultBatchRows = 1024

var (
	// ErrTxnDone reports use of a transaction after Commit or Rollback.
	ErrTxnDone = errors.New("tableaccess: transaction already finished")
	// ErrReadOnly reports a write through a read-only transaction.
	ErrReadOnly = errors.New("tableaccess: transaction is read-only")
	// ErrUnknownTable reports a table the transaction cannot reach.
	ErrUnknownTable = errors.New("tableaccess: unknown table")
)

// Span bounds a scan by primary key. A nil Lower starts at the first key and
// a nil Upper runs past the last; Lower is inclusive, Upper exclusive.
type Span struct {
	Lower, Upper []byte
}

// Contains reports whether key falls inside the span.
func (s Span) Contains(key []byte) bool {
	if s.Lower != nil && string(key) < string(s.Lower) {
		return false
	}
	return s.Upper == nil || string(key) < string(s.Upper)
}

// Sink consumes one scan batch. The batch is borrowed until Sink returns; a
// sink that keeps rows copies them. Returning ErrStop ends the scan early
// without error.
type Sink func(*RowBatch) error

// ErrStop ends a scan early. Scan returns nil when a sink returns it.
var ErrStop = errors.New("tableaccess: stop scan")

// Reader reads one table at one read point. Every call sees the same state.
type Reader interface {
	// Get looks up keys and appends each found row to dst, in key order of
	// the request. found[i] reports whether keys[i] exists; len(found) must
	// equal len(keys). Rows may be lent by the backend: they stay valid
	// while the reader's snapshot is open and, in a Txn, until the next
	// write through it. Reset dst before reusing it with another reader.
	Get(ctx context.Context, keys [][]byte, dst *RowBatch, found []bool) error
	// Scan delivers every row inside span that push keeps, in batches of at
	// most batchRows (DefaultBatchRows when zero), projected as push says. A
	// nil push keeps whole rows. The backend applies push before the sink
	// runs, so a batch may hold fewer than batchRows rows before the end and
	// an empty batch is never delivered. Rows arrive in key order when
	// Ordered reports true.
	Scan(ctx context.Context, span Span, push *Pushdown, batchRows int, sink Sink) error
	// Ordered reports whether Scan delivers rows in primary-key order.
	Ordered() bool
}

// Writer stages mutations of one table. A Writer from a Txn publishes
// nothing until the transaction commits.
type Writer interface {
	// Put stores doc at key, replacing any row there. Key and doc are copied.
	Put(ctx context.Context, key, doc []byte) error
	// Delete removes the row at key, if any.
	Delete(ctx context.Context, key []byte) error
}

// Txn is one unit of atomic work across the tables it opens. Readers from a
// Txn see the transaction's own staged writes.
type Txn interface {
	Reader(table string) (Reader, error)
	Writer(table string) (Writer, error)
	Commit(ctx context.Context) error
	Rollback() error
}

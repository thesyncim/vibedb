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
	// ErrUnsupported reports a call a backend does not implement yet.
	ErrUnsupported = errors.New("tableaccess: not supported by this backend")
	// ErrMarkGone reports a rollback to a mark an earlier rollback dropped.
	ErrMarkGone = errors.New("tableaccess: mark was rolled back")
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

// Reader reads one table at one read point. Get sees the writes made so far.
// A Scan sees those made before it started and none made while it runs, so a
// statement can move the rows it scans.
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

// Writer changes one table. A Writer from a Txn publishes nothing until the
// transaction commits.
//
// The Writer keeps the table's indexes itself, from the old and new rows, so
// no statement does index work.
type Writer interface {
	// Apply makes the changes in order. An insert, and an update that moves
	// its row, need the new key to be free at that point: free because no row
	// holds it or because an earlier change released it. Unique values follow
	// the same rule, as in PostgreSQL. n is the number of changes made before
	// err; ErrKeyExists and unique index errors belong to change n. Rows are
	// copied.
	Apply(ctx context.Context, c *Changes) (n int, err error)
	// Touched sets touched[i] when the transaction wrote the row at keys[i]
	// since the mark. A statement asks it about a row that exists, to refuse
	// changing one row twice; it needs no set of its own keys.
	Touched(ctx context.Context, since Mark, keys [][]byte, touched []bool) error
}

// Mark is a point in a transaction. Taking one costs next to nothing, so a
// statement takes one before its first write.
type Mark struct{ At uint64 }

// AnyIndex asks Holders about the primary key and every unique index.
const AnyIndex = "*"

// Prober is a Reader that finds rows by a unique index.
type Prober interface {
	Reader
	// Holders looks for the rows that stand in the way of storing docs under
	// keys: the row that holds row i's key in the named unique index, "" for
	// the primary key. dst receives a copy of each holder found, in request
	// order, and found[i] reports whether there is one. A document with a
	// NULL in the index has none. A nil dst asks only whether there is one,
	// and is needed for AnyIndex. The backend reads the whole batch at once.
	Holders(ctx context.Context, index string, keys, docs [][]byte, dst *RowBatch, found []bool) error
	// Tuples appends the hash of the value the row holds in the named unique
	// index, or for AnyIndex one hash per unique index, the primary key
	// first; 0 stands for a value with a NULL. It reads nothing. Holders
	// answers for the moment it is asked, so a statement keeps the tuples of
	// the rows it is about to write and of the rows they replace. When a
	// later row shares one, the statement writes what it has and asks again.
	Tuples(dst []uint64, index string, key, doc []byte) ([]uint64, error)
}

// Reference is one foreign key.
type Reference struct {
	Child, Parent               string
	ChildColumns, ParentColumns []string
}

// References answers the two questions a foreign key asks, a batch at a time.
// The backend also makes the answer hold until commit, so a statement never
// reads the whole child table. Rolling back to a mark drops what later calls
// registered.
type References interface {
	// HasParent reports for each child document whether its parent row
	// exists. A child whose foreign key is NULL needs none and reports true.
	HasParent(ctx context.Context, ref *Reference, children [][]byte, found []bool) error
	// Children delivers the child rows that refer to any of the parents. refuse
	// is the error of a rule that allows none, NO ACTION or RESTRICT: Children
	// returns it at the first such row, now or when the transaction commits,
	// and never calls sink. Nil delivers the rows; one that appears after that
	// was not cascaded, so the commit fails as a conflict.
	Children(ctx context.Context, ref *Reference, parents [][]byte, refuse error, batchRows int, sink Sink) error
}

// Txn is one unit of atomic work across the tables it opens. Readers from a
// Txn see the transaction's own staged writes.
type Txn interface {
	Reader(table string) (Reader, error)
	Writer(table string) (Writer, error)
	// Mark returns the current point, for RollbackTo and Touched.
	Mark(ctx context.Context) (Mark, error)
	// RollbackTo undoes every write made since mark. The mark stays valid.
	RollbackTo(ctx context.Context, mark Mark) error
	// Release forgets mark and any taken after it, and keeps their writes.
	Release(ctx context.Context, mark Mark) error
	Commit(ctx context.Context) error
	Rollback() error
}

package gateway

import (
	"context"
	"math"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/rowkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

// maxPooledInsertBytes bounds each buffer an idle distributedInsertBuffer
// keeps. A larger statement allocates its own and gives them up.
const maxPooledInsertBytes = 1 << 20

// distributedInsertBuffer is one INSERT statement's working memory. The
// transaction copies keys and documents as it stages them. AFTER actions
// still read docs, so keep the buffer until they return; each nested
// statement borrows its own.
type distributedInsertBuffer struct {
	layout   query.InsertFlatLayout
	doc, key []byte // document and key arenas
	docs     [][]byte
	ends     []int
	tape     []vibejson.IndexEntry
	changes  tableaccess.Changes
	table    *clusterTable
	upsert   clusterUpsert
}

var insertBuffers = sync.Pool{New: func() any { return new(distributedInsertBuffer) }}

func (b *distributedInsertBuffer) release() {
	clear(b.docs)
	b.docs = b.docs[:0]
	b.changes.Reset()
	if b.table != nil {
		b.table.release(maxPooledInsertBytes)
	}
	if cap(b.tape)*int(unsafe.Sizeof(vibejson.IndexEntry{})) > maxPooledInsertBytes {
		b.tape = nil
	}
	if cap(b.doc) <= maxPooledInsertBytes && cap(b.key) <= maxPooledInsertBytes &&
		24*cap(b.docs) <= maxPooledInsertBytes {
		insertBuffers.Put(b)
	}
}

// insertPreparedRows stores docs under their primary keys through the table
// access contract: one parallel round trip per statement decides which keys
// exist, then the rows are staged.
func (s *DistributedTxSession) insertPreparedRows(
	ctx context.Context, snap *Snapshot, table string, pkPointers []string,
	programs []GlobalIndexProgram, docs [][]byte, b *distributedInsertBuffer,
) error {
	if len(docs) == 0 {
		return nil
	}
	encoder, err := borrowRowKey(pkPointers)
	if err != nil {
		return err
	}
	defer releaseRowKey(encoder)
	if err := b.open(s, snap, table, programs, encoder, docs); err != nil {
		return err
	}
	b.changes.Reset()
	start := 0
	for i, end := range b.ends {
		b.changes.Insert(b.key[start:end:end], docs[i])
		start = end
	}
	if _, err := b.table.Apply(ctx, &b.changes); err != nil {
		if err == tableaccess.ErrKeyExists {
			return driver.ErrDuplicatePrimaryKey
		}
		return err
	}
	return nil
}

// open encodes the primary key of every row into b.key and b.ends and points
// b.table at the statement's table.
func (b *distributedInsertBuffer) open(
	s *DistributedTxSession, snap *Snapshot, table string,
	programs []GlobalIndexProgram, encoder *rowkey.Encoder, docs [][]byte,
) (err error) {
	b.key, b.ends = b.key[:0], b.ends[:0]
	for _, doc := range docs {
		if b.key, err = encoder.Append(b.key, doc, math.MaxInt); err != nil {
			return err
		}
		b.ends = append(b.ends, len(b.key))
	}
	if b.table == nil {
		b.table = allocClusterTable()
	}
	return b.table.reset(s, snap, table, programs)
}

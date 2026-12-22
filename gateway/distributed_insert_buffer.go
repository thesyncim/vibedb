package gateway

import (
	"context"
	"math"
	"sync"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/stmt"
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
	keys     [][]byte
	ends     []int
	tape     []vibejson.IndexEntry
	insert   stmt.Insert
	table    *clusterTable
	index    globalIndexInsert
}

var insertBuffers = sync.Pool{New: func() any { return new(distributedInsertBuffer) }}

func (b *distributedInsertBuffer) release() {
	clear(b.docs)
	clear(b.keys)
	b.docs, b.keys = b.docs[:0], b.keys[:0]
	if b.index.session != nil {
		b.index = globalIndexInsert{}
	}
	b.insert.Release(maxPooledInsertBytes)
	if b.table != nil {
		b.table.release(maxPooledInsertBytes)
	}
	if cap(b.tape)*int(unsafe.Sizeof(vibejson.IndexEntry{})) > maxPooledInsertBytes {
		b.tape = nil
	}
	if cap(b.doc) <= maxPooledInsertBytes && cap(b.key) <= maxPooledInsertBytes &&
		24*max(cap(b.docs), cap(b.keys)) <= maxPooledInsertBytes {
		insertBuffers.Put(b)
	}
}

// globalIndexInsert claims a new row's global index entries.
type globalIndexInsert struct {
	session  *DistributedTxSession
	table    string
	programs []GlobalIndexProgram
	ws       GlobalIndexWorkspace
}

func (h *globalIndexInsert) BeforeInsert(ctx context.Context, doc []byte) error {
	return h.session.stageGlobalIndexInsert(ctx, h.table, h.programs, doc, &h.ws)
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
	b.key, b.ends = b.key[:0], b.ends[:0]
	for _, doc := range docs {
		if b.key, err = encoder.Append(b.key, doc, math.MaxInt); err != nil {
			return err
		}
		b.ends = append(b.ends, len(b.key))
	}
	b.keys = b.keys[:0]
	start := 0
	for _, end := range b.ends {
		b.keys = append(b.keys, b.key[start:end:end])
		start = end
	}
	if b.table == nil {
		b.table, err = newClusterTable(s.txn, snap, table)
	} else {
		err = b.table.reset(s.txn, snap, table)
	}
	if err != nil {
		return err
	}
	var hook stmt.InsertHook
	if len(programs) != 0 {
		b.index.session, b.index.table, b.index.programs = s, table, programs
		hook = &b.index
	}
	if err := b.insert.Run(ctx, b.table, b.table, b.keys, docs, hook); err != nil {
		if err == stmt.ErrDuplicateKey {
			return driver.ErrDuplicatePrimaryKey
		}
		return err
	}
	return nil
}

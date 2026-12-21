package gateway

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// dmlScanPageKeys is the candidate-key page of a table scan run inside a
// statement. Tests lower it to cross page boundaries with few rows.
var dmlScanPageKeys = scanPageKeys

// tablePages reads one table through the transaction a page at a time,
// shard after shard, with one cursor fence for the whole table: a statement
// may stage writes between pages, including to the rows it reads, and still
// sees each row once, at its version when the scan began. Only the current
// page is held. Its keys and documents are borrowed until the next call.
type tablePages struct {
	txn     *distributedtxn.InteractiveTxn
	prefix  []byte
	shards  []distributedShardTarget
	cursor  distributedtxn.ScanCursor
	scratch *distributedtxn.ScanScratch

	group uint64
	keys  [][]byte
	docs  [][]byte
	found []bool
}

func (s *DistributedTxSession) openTablePages(snap *Snapshot, table string, p *tablePages) error {
	shards, err := tableShardsInto(snap, table, p.shards)
	if err != nil {
		return err
	}
	p.txn = s.txn
	p.prefix = append(append(p.prefix[:0], table...), 0)
	p.shards = shards
	p.cursor.Reset()
	if p.scratch == nil {
		p.scratch = scanScratchPool.Get().(*distributedtxn.ScanScratch)
	}
	return nil
}

// next reads the next page that holds at least one key. It reports false
// once every shard is exhausted.
func (p *tablePages) next(ctx context.Context) (bool, error) {
	for len(p.shards) > 0 {
		group := p.shards[0].groupID
		keys, done, err := p.txn.ScanPrefixPage(ctx, group, p.prefix, &p.cursor, dmlScanPageKeys, p.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		if done {
			p.shards = p.shards[1:]
			p.cursor.NextGroup()
		}
		if len(keys) == 0 {
			continue
		}
		// The page's own keys, with its scratch: the page's read span
		// covers them, so the reads add no per-key records.
		docs, found, err := p.txn.ReadBatchInto(ctx, group, keys, p.scratch)
		if err != nil {
			return false, wrapDistributedTxError(err)
		}
		p.group, p.keys, p.docs, p.found = group, keys, docs, found
		return true, nil
	}
	return false, ctx.Err()
}

// row reports page row i, or false when it is not a live row of the table.
func (p *tablePages) row(i int) (key, doc []byte, ok bool) {
	key = p.keys[i]
	if !p.found[i] || len(key) <= len(p.prefix) {
		return nil, nil, false
	}
	return key, p.docs[i], true
}

func (p *tablePages) close() {
	if p.scratch != nil {
		p.scratch.Reset()
		scanScratchPool.Put(p.scratch)
		p.scratch = nil
	}
	p.keys, p.docs, p.found = nil, nil, nil
}

// errStopTableScan ends a forEachTableRow pass early without an error.
var errStopTableScan = errors.New("gateway: table scan stopped")

// clone detaches a visited row from the page that holds it.
func (r distributedCandidateRow) clone() distributedCandidateRow {
	r.key, r.doc = bytes.Clone(r.key), bytes.Clone(r.doc)
	return r
}

// forEachTableRow visits every row of table visible to the transaction.
// The row's key and doc are borrowed until fn returns.
func (s *DistributedTxSession) forEachTableRow(ctx context.Context, snap *Snapshot, table string, fn func(row distributedCandidateRow) error) error {
	var p tablePages
	if err := s.openTablePages(snap, table, &p); err != nil {
		return err
	}
	defer p.close()
	for {
		ok, err := p.next(ctx)
		if err != nil || !ok {
			return err
		}
		for i := range p.keys {
			key, doc, live := p.row(i)
			if !live {
				continue
			}
			if err := fn(distributedCandidateRow{groupID: p.group, key: key, pk: string(key[len(p.prefix):]), doc: doc}); err != nil {
				return err
			}
		}
	}
}

// forEachDMLTarget visits each row an UPDATE or DELETE selects, as it is
// read. An exact primary-key predicate on a table sharded by its key is a
// point read; any other predicate streams the table. A non-nil dml runs
// its WHERE over the candidates; a nil dml visits every candidate. The row
// is borrowed until visit returns, and visit may stage writes: the scan
// does not see them.
func (s *DistributedTxSession) forEachDMLTarget(
	ctx context.Context,
	snap *Snapshot,
	table string,
	pkPointers, pkCols []string,
	where *sqlast.SelectStmt,
	dml *query.DMLStatement,
	args []any,
	visit func(row distributedCandidateRow) error,
) error {
	prefix := EncodeDistributedTablePrefix(table)
	var (
		filter *query.Filter
		group  uint64
		key    []byte
	)
	if dml != nil && dml.ScansEveryDocument() {
		exec := &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
		defer exec.Release()
		var err error
		// The filter batches rows and reports matches when it flushes; the
		// scan flushes it at every page end, so group is still the page's.
		filter, err = dml.Filter(exec, args, func(pk, doc []byte) error {
			key = append(append(key[:0], prefix...), pk...)
			return visit(distributedCandidateRow{groupID: group, key: key, pk: string(pk), doc: doc})
		})
		if err != nil {
			return err
		}
	}
	offer := func(groupID uint64, rowKey, doc []byte) error {
		if filter == nil {
			return visit(distributedCandidateRow{groupID: groupID, key: rowKey, pk: string(rowKey[len(prefix):]), doc: doc})
		}
		group = groupID
		return filter.Add(rowKey[len(prefix):], doc)
	}
	flush := func() error {
		if filter == nil {
			return nil
		}
		return filter.Done()
	}

	if where != nil && !exprHasSubquery(where.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointers) {
		if scalars, orderedKey, _, ok := extractExactPKTupleFromExpr(where.Where, pkCols, args); ok {
			groupID, _, err := s.routeTableTuple(snap, table, scalars)
			if err != nil {
				return err
			}
			rowKey, _, err := encodeTableDistributedKey(table, scalars, orderedKey)
			if err != nil {
				return err
			}
			doc, found, err := s.txn.Read(ctx, groupID, rowKey)
			if err != nil {
				return wrapDistributedTxError(err)
			}
			if !found {
				return nil
			}
			if err := offer(groupID, rowKey, doc); err != nil {
				return err
			}
			return flush()
		}
	}

	var p tablePages
	if err := s.openTablePages(snap, table, &p); err != nil {
		return err
	}
	defer p.close()
	for {
		ok, err := p.next(ctx)
		if err != nil || !ok {
			return err
		}
		for i := range p.keys {
			rowKey, doc, live := p.row(i)
			if !live {
				continue
			}
			if err := offer(p.group, rowKey, doc); err != nil {
				return err
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
}

// collectTableRows materializes a table for MERGE, which evaluates its join
// against the whole target in memory. Rows come back in the order the
// removed whole-table scan returned them: shard by shard, by key.
func (s *DistributedTxSession) collectTableRows(ctx context.Context, snap *Snapshot, table string) ([]distributedCandidateRow, error) {
	var (
		rows  []distributedCandidateRow
		start int
		group uint64
	)
	sortShard := func() {
		slices.SortFunc(rows[start:], func(a, b distributedCandidateRow) int { return bytes.Compare(a.key, b.key) })
		start = len(rows)
	}
	err := s.forEachTableRow(ctx, snap, table, func(row distributedCandidateRow) error {
		if len(rows) > start && row.groupID != group {
			sortShard()
		}
		group = row.groupID
		rows = append(rows, row.clone())
		return nil
	})
	if err != nil {
		return nil, err
	}
	sortShard()
	return rows, nil
}

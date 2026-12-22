package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// dmlScanPageKeys is the candidate-key page of a table scan run inside a
// statement. Tests lower it to cross page boundaries with few rows.
var dmlScanPageKeys = scanPageKeys

// errStopTableScan ends a forEachTableRow pass early without an error.
var errStopTableScan = errors.New("gateway: table scan stopped")

// clone detaches a visited row from the page that holds it.
func (r distributedCandidateRow) clone() distributedCandidateRow {
	r.key, r.doc = bytes.Clone(r.key), bytes.Clone(r.doc)
	return r
}

// tableRowKeys rebuilds stored row keys from the contract keys a table scan
// delivers, in one reused buffer.
type tableRowKeys struct {
	prefix []byte // table, NUL, NUL
	key    []byte
	table  int // len(table)
}

func newTableRowKeys(table string) tableRowKeys {
	return tableRowKeys{prefix: append(append([]byte(nil), table...), 0, 0), table: len(table)}
}

// row returns batch row i as a candidate row whose key is borrowed until
// the next call.
func (k *tableRowKeys) row(group uint64, b *tableaccess.RowBatch, i int) distributedCandidateRow {
	k.key = append(append(k.key[:0], k.prefix...), b.Key(i)...)
	return distributedCandidateRow{groupID: group, key: k.key, pk: string(k.key[k.table+1:]), doc: b.Doc(i)}
}

// forEachTableRow visits every row of table visible to the transaction.
// The row's key and doc are borrowed until fn returns.
func (s *DistributedTxSession) forEachTableRow(ctx context.Context, snap *Snapshot, table string, fn func(row distributedCandidateRow) error) error {
	keys := newTableRowKeys(table)
	return s.scanTable(ctx, snap, table, nil, func(group uint64, _ int, b *tableaccess.RowBatch) error {
		for i := range b.Len() {
			if err := fn(keys.row(group, b, i)); err != nil {
				return err
			}
		}
		return nil
	})
}

// errUnfilteredMutation refuses an UPDATE or DELETE whose WHERE this path
// cannot evaluate. Running it without its filter would change every row.
func errUnfilteredMutation(sel query.RowSelection) error {
	return fmt.Errorf("gateway: mutation selects its rows by %s, which a table scan cannot evaluate", sel)
}

// forEachDMLTarget visits each row an UPDATE or DELETE selects, as it is
// read. An exact primary-key predicate on a table sharded by its key is a
// point read; any other predicate streams the table. A WHERE that only the
// full engine can evaluate is refused here: its rows come from
// selectDistributedMutationCandidates. A WHERE the storage layer
// evaluates exactly (FilterTerms) is pushed into the scan, so only selected
// rows reach the gateway's statement code; any other WHERE runs through the
// query engine's filter over the candidates. The row is borrowed until visit
// returns, and visit may stage writes: the scan does not see them.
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
	keys := newTableRowKeys(table)
	var (
		push   *tableaccess.Pushdown
		filter *query.Filter
		group  uint64
	)
	switch sel := dml.RowSelection(); sel {
	case query.SelectsEveryRow:
	default:
		return errUnfilteredMutation(sel)
	case query.SelectsByRowFilter:
		terms, complete, err := dml.FilterTerms(args, nil)
		if err != nil {
			return err
		}
		if complete {
			if push, err = tableaccess.PushdownFromFilter(terms, nil); err != nil {
				return err
			}
		} else {
			exec := &query.Exec{Options: query.ExecOptions{Clock: sqlClockFrom(ctx)}}
			defer exec.Release()
			// The filter batches rows and reports matches when it flushes;
			// each scan batch comes from one shard and flushes the filter
			// before the next, so group is still the batch's.
			filter, err = dml.Filter(exec, args, func(pk, doc []byte) error {
				keys.key = append(append(keys.key[:0], keys.prefix[:keys.table+1]...), pk...)
				return visit(distributedCandidateRow{groupID: group, key: keys.key, pk: string(pk), doc: doc})
			})
			if err != nil {
				return err
			}
		}
	}
	// offer hands batch rows to the WHERE filter, or straight to visit when
	// there is none left to run.
	offer := func(groupID uint64, b *tableaccess.RowBatch) error {
		if filter == nil {
			for i := range b.Len() {
				if err := visit(keys.row(groupID, b, i)); err != nil {
					return err
				}
			}
			return nil
		}
		group = groupID
		for i := range b.Len() {
			// The filter takes the stored key without the table name.
			keys.key = append(append(keys.key[:0], 0), b.Key(i)...)
			if err := filter.Add(keys.key, b.Doc(i)); err != nil {
				return err
			}
		}
		return filter.Done()
	}

	if where != nil && !exprHasSubquery(where.Where) && s.tableShardedByPrimaryKey(snap, table, pkPointers) {
		if orderedKey, ok := exactPrimaryKeyFromExpr(where.Where, pkCols, args); ok {
			groupID, _, err := s.routeTableKey(snap, table, orderedKey)
			if err != nil {
				return err
			}
			rowKey, _, err := encodeTableDistributedKey(table, orderedKey)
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
			var one tableaccess.RowBatch
			one.Append(rowKey[len(keys.prefix):], doc)
			if push != nil {
				var eval tableaccess.PushEval
				if err := eval.Apply(push, &one, 0); err != nil {
					return err
				}
				if one.Len() == 0 {
					return nil
				}
			}
			return offer(groupID, &one)
		}
	}
	return s.scanTable(ctx, snap, table, push, func(group uint64, _ int, b *tableaccess.RowBatch) error {
		return offer(group, b)
	})
}

// collectTableRows materializes a table for MERGE, which evaluates its join
// against the whole target in memory. Rows come back shard by shard, in the
// table's shard order, and by key within a shard.
func (s *DistributedTxSession) collectTableRows(ctx context.Context, snap *Snapshot, table string) ([]distributedCandidateRow, error) {
	var (
		rows   []distributedCandidateRow
		shards []int
	)
	keys := newTableRowKeys(table)
	err := s.scanTable(ctx, snap, table, nil, func(group uint64, shard int, b *tableaccess.RowBatch) error {
		for i := range b.Len() {
			rows = append(rows, keys.row(group, b, i).clone())
			shards = append(shards, shard)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	order := make([]int, len(rows))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		if c := shards[a] - shards[b]; c != 0 {
			return c
		}
		return bytes.Compare(rows[a].key, rows[b].key)
	})
	sorted := make([]distributedCandidateRow, len(rows))
	for i, j := range order {
		sorted[i] = rows[j]
	}
	return sorted, nil
}

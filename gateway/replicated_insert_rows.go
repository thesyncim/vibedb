package gateway

import (
	"context"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// prepareReplicatedInsertRows turns the bound rows of an INSERT ... VALUES
// into the rows to store and their keys. used is how much of the
// transaction's byte bound earlier statements hold; the result is the bytes
// these rows add. Rows kept from an earlier attempt are stored as they are;
// kept is nil if the statement keeps none.
//
// When ws is non-nil, its layout, flat plan, validation tape, docs slice, and
// document arena are reused across rows. Callers whose returned mutations
// borrow those bytes must set ws.insertDocBorrowed before returning ws to a
// pool.
func (executor *Executor) prepareReplicatedInsertRows(
	ctx context.Context,
	snapshot *Snapshot,
	kept *keptInsertRows,
	text string,
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	table ReplicatedTableProfile,
	args []any,
	profile Profile,
	used uint64,
	ws *replicatedSQLPlanWorkspace,
) (uint64, error) {
	insert := prepared.statement.Insert
	constraints := snapshot.declaredTableConstraints(table.Table)
	if earlier := kept.rows(snapshot, table.Table); earlier != nil {
		return prepared.bindKeptInsertRows(bound, earlier, table, profile, used)
	}
	count := max(len(bound.insertDocs), 1)
	var (
		encoder sqldriver.FlatInsertEncoder
		plan    *sqldriver.FlatInsertPlan
		docBuf  []byte
		tape    *[]vibejson.IndexEntry
	)
	flat := len(insert.Columns) != 0
	sequences := executor.clusterIDGen()
	if flat {
		if count = len(insert.Rows); uint64(count) > profile.MaxTransactionMutations {
			return 0, ErrTransactionMutationLimit
		}
		var layout *query.InsertFlatLayout
		if ws != nil && len(insert.Columns) <= 128 {
			layout = &ws.insertLayout
		} else {
			layout = new(query.InsertFlatLayout)
		}
		encoder = sqldriver.NewFlatInsertEncoder(layout, insert, constraints)
		encoder.BindExpressions(text, sqlExprEnv(ctx, sequences))
		if ws != nil {
			ws.insertPlan.Reset()
			plan = &ws.insertPlan
			docBuf = ws.insertDocArena
			if cap(docBuf) < min(count*64, 32<<10) {
				docBuf = make([]byte, 0, min(count*64, 32<<10))
			}
		} else {
			plan = new(sqldriver.FlatInsertPlan)
		}
		if count > 1 {
			if ws != nil {
				ws.insertDocs = slices.Grow(ws.insertDocs[:0], count)[:count]
				bound.insertDocs = ws.insertDocs
			} else {
				bound.insertDocs = make([][]byte, count)
			}
		}
	}
	docs := bound.insertDocs
	var single [1][]byte
	if count == 1 {
		single[0] = bound.insertDoc
		docs = single[:]
	}
	maxBytes := int(table.MaxDocumentBytes)
	// Rows the statement returns must be the bytes a later read gives.
	returned := prepared.statement.ReturnsRows()
	if returned {
		if ws != nil {
			ws.insertTape = ws.insertTape[:0]
			tape = &ws.insertTape
		} else {
			scratch := acquireReplicatedSQLDocumentWorkspace()
			defer releaseReplicatedSQLDocumentWorkspace(scratch)
			tape = &scratch.entries
		}
	}
	rows := constraints.InsertRows(
		count, insert.Overriding, sqlExprEnv(ctx, sequences), maxBytes, tape,
	)
	var added uint64
	for i := range docs {
		doc, changed := docs[i], returned
		var err error
		if flat {
			row := &insert.Rows[i]
			if returned {
				canonical := len(row.Exprs) == 0 && !distributedRowHasRawJSON(row, args)
				docBuf, doc, err = rows.PrepareFlatInto(docBuf, &encoder, plan, row, args, canonical)
			} else {
				docBuf, doc, changed, err = rows.CompleteFlatInto(docBuf, &encoder, plan, row, args)
			}
		} else if returned {
			doc, err = rows.Prepare(doc, false)
		} else {
			var rewritten bool
			doc, rewritten, err = rows.Complete(doc)
			changed = rewritten
		}
		if err != nil {
			if ws != nil && flat {
				ws.insertDocArena = docBuf
			}
			return 0, err
		}
		if added += uint64(len(doc)); added > profile.MaxTransactionBytes-min(used, profile.MaxTransactionBytes) {
			if ws != nil && flat {
				ws.insertDocArena = docBuf
			}
			return 0, ErrTransactionByteLimit
		}
		// The bound key reads the statement's operands, before any rule
		// changed the row.
		if changed || len(bound.rowKeys[i]) != len(table.PrimaryKeys) {
			tuple, err := replicatedSQLDocumentPrimaryTuple(doc, table.PrimaryKeys)
			if err != nil {
				if ws != nil && flat {
					ws.insertDocArena = docBuf
				}
				return 0, err
			}
			bound.rowKeys[i] = append([]distribution.Scalar(nil), tuple.slice()...)
		}
		docs[i] = doc
	}
	if ws != nil && flat {
		ws.insertDocArena = docBuf
	}
	if count == 1 {
		bound.insertDoc = docs[0]
	}
	if kept != nil && (kept.selected || insertRowsDiffer(insert, constraints)) {
		if ws != nil && flat {
			ws.insertDocBorrowed = true
		}
		kept.keep(snapshot, table.Table, append([][]byte(nil), docs...))
	}
	if constraints.HasDefaults() {
		if err := prepared.bindGlobalIndexInsertDocuments(bound, docs); err != nil {
			return 0, err
		}
	}
	return added, nil
}

// bindKeptInsertRows binds rows an earlier attempt completed.
func (p *PreparedPlan) bindKeptInsertRows(
	bound *BoundWritePlan, documents [][]byte, table ReplicatedTableProfile, profile Profile, used uint64,
) (uint64, error) {
	if uint64(len(documents)) > profile.MaxTransactionMutations {
		return 0, ErrTransactionMutationLimit
	}
	bound.rowKeys = make([][]distribution.Scalar, len(documents))
	var added uint64
	for i, doc := range documents {
		if added += uint64(len(doc)); added > profile.MaxTransactionBytes-min(used, profile.MaxTransactionBytes) {
			return 0, ErrTransactionByteLimit
		}
		tuple, err := replicatedSQLDocumentPrimaryTuple(doc, table.PrimaryKeys)
		if err != nil {
			return 0, err
		}
		bound.rowKeys[i] = append([]distribution.Scalar(nil), tuple.slice()...)
	}
	bound.insertDoc, bound.insertDocs = nil, nil
	if len(documents) == 1 {
		bound.insertDoc = documents[0]
	} else {
		bound.insertDocs = append([][]byte(nil), documents...)
	}
	return added, p.bindGlobalIndexInsertDocuments(bound, documents)
}

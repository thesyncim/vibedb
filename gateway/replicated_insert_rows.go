package gateway

import (
	"context"

	"github.com/thesyncim/vibedb/distribution"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// prepareReplicatedInsertRows turns the bound rows of an INSERT ... VALUES
// into the rows to store and their keys. used is how much of the
// transaction's byte bound earlier statements hold; the result is the bytes
// these rows add. Rows kept from an earlier attempt are stored as they are;
// kept is nil if the statement keeps none.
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
) (uint64, error) {
	insert := prepared.statement.Insert
	constraints := snapshot.declaredTableConstraints(table.Table)
	if earlier := kept.rows(snapshot, table.Table); earlier != nil {
		return prepared.bindKeptInsertRows(bound, earlier, table, profile, used)
	}
	count := max(len(bound.insertDocs), 1)
	var encoder sqldriver.FlatInsertEncoder
	flat := len(insert.Columns) != 0
	sequences := executor.clusterIDGen()
	if flat {
		if count = len(insert.Rows); uint64(count) > profile.MaxTransactionMutations {
			return 0, ErrTransactionMutationLimit
		}
		var err error
		if encoder, err = constraints.PrepareFlatInsertEncoder(insert); err != nil {
			return 0, err
		}
		encoder.BindExpressions(text, sqlExprEnv(ctx, sequences))
		if count > 1 {
			bound.insertDocs = make([][]byte, count)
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
	var tape *[]vibejson.IndexEntry
	if returned {
		scratch := acquireReplicatedSQLDocumentWorkspace()
		defer releaseReplicatedSQLDocumentWorkspace(scratch)
		tape = &scratch.entries
	}
	rows := constraints.InsertRows(
		count, insert.Overriding, sqlExprEnv(ctx, sequences), maxBytes, tape,
	)
	var added uint64
	for i := range docs {
		doc, canonical := docs[i], false
		var err error
		if flat {
			if doc, err = encoder.Encode(&insert.Rows[i], args, maxBytes); err != nil {
				return 0, err
			}
			canonical = returned && len(insert.Rows[i].Exprs) == 0 && !distributedRowHasRawJSON(&insert.Rows[i], args)
		}
		changed := returned || flat && len(insert.Rows[i].Exprs) != 0
		if returned {
			doc, err = rows.Prepare(doc, canonical)
		} else {
			var rewritten bool
			doc, rewritten, err = rows.Complete(doc)
			changed = changed || rewritten
		}
		if err != nil {
			return 0, err
		}
		if added += uint64(len(doc)); added > profile.MaxTransactionBytes-min(used, profile.MaxTransactionBytes) {
			return 0, ErrTransactionByteLimit
		}
		// The bound key reads the statement's operands, before any rule
		// changed the row.
		if changed || len(bound.rowKeys[i]) != len(table.PrimaryKeys) {
			tuple, err := replicatedSQLDocumentPrimaryTuple(doc, table.PrimaryKeys)
			if err != nil {
				return 0, err
			}
			bound.rowKeys[i] = append([]distribution.Scalar(nil), tuple.slice()...)
		}
		docs[i] = doc
	}
	if count == 1 {
		bound.insertDoc = docs[0]
	}
	if kept != nil && (kept.selected || insertRowsDiffer(insert, constraints)) {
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

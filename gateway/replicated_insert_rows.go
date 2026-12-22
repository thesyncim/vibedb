package gateway

import (
	"context"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// errInsertRowOrder wraps the rule a row of a multi-row INSERT broke. An
// earlier row's duplicate key is the error to report instead, and only a read
// can tell. Nothing was staged, so the statement runs again in its own
// interactive transaction, which reads.
var errInsertRowOrder = errors.New("vibedb gateway: an earlier row may hold a duplicate key")

// prepareReplicatedInsertRows turns the bound rows of an INSERT ... VALUES
// into the rows to store and their keys. used is how much of the
// transaction's byte bound earlier statements hold; the result is the bytes
// these rows add.
func (executor *Executor) prepareReplicatedInsertRows(
	ctx context.Context,
	constraints *sqldriver.ClusterTableConstraints,
	text string,
	prepared *PreparedPlan,
	bound *BoundWritePlan,
	table ReplicatedTableProfile,
	args []any,
	profile Profile,
	used uint64,
) (uint64, error) {
	insert := prepared.statement.Insert
	count := max(len(bound.insertDocs), 1)
	var encoder *sqldriver.FlatInsertEncoder
	sequences := executor.clusterIDGen()
	if len(insert.Columns) != 0 {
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
	scratch := acquireReplicatedSQLDocumentWorkspace()
	defer releaseReplicatedSQLDocumentWorkspace(scratch)
	rows := constraints.InsertRows(
		insert.Overriding, sqldriver.ExprEnv{Sequences: sequences, Clock: sqlClockFrom(ctx)}, maxBytes, &scratch.entries,
	)
	// Rows the statement returns must be the bytes a later read gives.
	returned := prepared.statement.ReturnsRows()
	var added uint64
	for i := range docs {
		doc, canonical := docs[i], false
		var err error
		if encoder != nil {
			if doc, err = encoder.Encode(&insert.Rows[i], args, maxBytes); err != nil {
				return 0, err
			}
			canonical = len(insert.Rows[i].Exprs) == 0 && !distributedRowHasRawJSON(&insert.Rows[i], args)
		}
		if returned {
			doc, err = rows.Prepare(doc, canonical)
		} else {
			doc, err = rows.Accept(doc)
		}
		if err != nil {
			if i > 0 && rows.Refused() && !insert.HasConflictAction() {
				return 0, errors.Join(errInsertRowOrder, err)
			}
			return 0, err
		}
		if added += uint64(len(doc)); added > profile.MaxTransactionBytes-min(used, profile.MaxTransactionBytes) {
			return 0, ErrTransactionByteLimit
		}
		// The bound key reads the statement's operands, before any rule
		// changed the row.
		if constraints.HasDefaults() || len(bound.rowKeys[i]) != len(table.PrimaryKeys) {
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
	if constraints.HasDefaults() {
		if err := prepared.bindGlobalIndexInsertDocuments(bound, docs); err != nil {
			return 0, err
		}
	}
	return added, nil
}

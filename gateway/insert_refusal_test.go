package gateway

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/rowkey"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestRefusedUnexplained(t *testing.T) {
	refused := func(code uint32) error {
		return fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: code})
	}
	for _, c := range []struct {
		name   string
		kind   sqlast.Kind
		oneRow bool
		err    error
		want   bool
	}{
		{"one duplicate row", sqlast.KindInsert, true, refused(replicatedstate.ResultKeyExists), false},
		{"duplicate among rows", sqlast.KindInsert, false, refused(replicatedstate.ResultKeyExists), true},
		{"type or CHECK", sqlast.KindInsert, true, refused(replicatedstate.ResultTypeViolation), true},
		{"NOT NULL", sqlast.KindInsert, true, refused(replicatedstate.ResultNotNullViolation), true},
		{"NULL key in one row", sqlast.KindInsert, true, rowkey.NotNull("id", true), false},
		{"NULL key among rows", sqlast.KindInsert, false, rowkey.NotNull("id", true), true},
		{"UPDATE", sqlast.KindUpdate, false, refused(replicatedstate.ResultTypeViolation), true},
		{"DELETE", sqlast.KindDelete, false, refused(replicatedstate.ResultTypeViolation), false},
		{"refused, but the outcome is unknown", sqlast.KindInsert, false, errors.Join(durable.ErrCommitOutcomeUnknown, refused(replicatedstate.ResultTypeViolation)), false},
		{"other error", sqlast.KindInsert, false, errors.New("lost"), false},
		{"success", sqlast.KindInsert, false, nil, false},
		{"exact base refusal on multi-row INSERT", sqlast.KindInsert, false, fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: replicatedstate.ResultTypeViolation, Relation: 1, RowIndex: 1, SQLStateID: replicatedstate.SQLStateCheckViolation, Detail: "positive_v", HasDetail: true}), false},
		{"exact base refusal on multi-row UPDATE", sqlast.KindUpdate, false, fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: replicatedstate.ResultNotNullViolation, Relation: 1, RowIndex: 0, SQLStateID: replicatedstate.SQLStateNotNullViolation, Detail: "name", HasDetail: true}), false},
		{"exact secondary index refusal on multi-row INSERT still reruns", sqlast.KindInsert, false, fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: replicatedstate.ResultUniqueIndexViolation, Relation: 2, RowIndex: 0, SQLStateID: replicatedstate.SQLStateUniqueViolation, Detail: "u_idx", HasDetail: true}), true},
		{"exact secondary index refusal on single-row INSERT", sqlast.KindInsert, true, fmt.Errorf("write: %w", &ReplicatedDataRefusalError{Code: replicatedstate.ResultUniqueIndexViolation, Relation: 2, RowIndex: 0, SQLStateID: replicatedstate.SQLStateUniqueViolation, Detail: "u_idx", HasDetail: true}), false},
	} {
		p := &postgresWriteStatement{kind: c.kind, insertOneRow: c.oneRow}
		if got := p.refusedUnexplained(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// One request cannot carry a key twice. An UPDATE that hands a unique value
// from one row to another repeats it, and so does an INSERT of two equal keys,
// which the transaction reports as a duplicate.
func TestRepeatedKeyRunsInTransaction(t *testing.T) {
	refused := fmt.Errorf("write: %w", ErrReplicatedSQLTransactionDuplicate)
	for _, kind := range []sqlast.Kind{sqlast.KindUpdate, sqlast.KindInsert} {
		p := &postgresWriteStatement{kind: kind}
		if !p.autocommitNeedsTransaction(refused) {
			t.Errorf("kind %v did not run in a transaction", kind)
		}
		if p.autocommitNeedsTransaction(errors.Join(durable.ErrCommitOutcomeUnknown, refused)) {
			t.Errorf("kind %v ran again after an unknown outcome", kind)
		}
	}
}

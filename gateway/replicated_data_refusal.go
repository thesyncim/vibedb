package gateway

import (
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// ReplicatedDataRefusalError is a write the shard refused for its data: a
// duplicate key, a NOT NULL or column-type violation, or a unique-index entry
// another row owns. The refusal is deterministic, so retrying the same write
// fails the same way; it is never reported as a serialization failure.
// Table and Index name the relation when the gateway knows them without a read.
type ReplicatedDataRefusalError struct {
	Code       uint32
	Table      string
	Index      string
	Relation   uint16
	RowIndex   int
	Detail     string
	SQLStateID [5]byte
	HasDetail  bool
	cause      error
}

func (err *ReplicatedDataRefusalError) Error() string {
	table := "the written table"
	if err.Table != "" {
		table = "table " + strconv.Quote(err.Table)
	}
	if err.HasDetail && err.Detail != "" {
		switch err.SQLState() {
		case "23502":
			return "null value in column " + strconv.Quote(err.Detail) + " of " + table + " violates not-null constraint"
		case "23514":
			return "new row for " + table + " violates check constraint " + strconv.Quote(err.Detail)
		case "22P02":
			return "invalid input syntax for column " + strconv.Quote(err.Detail) + " in " + table
		case "23505":
			return "duplicate key value violates unique constraint " + strconv.Quote(err.Detail) + " of " + table
		case "P0001":
			return err.Detail
		case "54000":
			return "key size limit exceeded for " + table
		}
	}
	switch err.Code {
	case replicatedstate.ResultKeyExists:
		return "duplicate key value violates the primary key of " + table
	case replicatedstate.ResultUniqueIndexViolation:
		if err.Index != "" {
			return "duplicate key value violates unique index " + strconv.Quote(err.Index) + " of " + table
		}
		return "duplicate key value violates a unique index of " + table
	case replicatedstate.ResultNotNullViolation:
		return "null value violates a NOT NULL column of " + table
	case replicatedstate.ResultTypeViolation:
		return "a value does not match its declared column type or CHECK constraint in " + table
	}
	return "the shard refused the written data (result " + strconv.FormatUint(uint64(err.Code), 10) + ")"
}

// SQLState is the class the embedded server reports for the same violation.
func (err *ReplicatedDataRefusalError) SQLState() string {
	if err.SQLStateID != ([5]byte{}) {
		return string(err.SQLStateID[:])
	}
	switch err.Code {
	case replicatedstate.ResultKeyExists, replicatedstate.ResultUniqueIndexViolation:
		return "23505"
	case replicatedstate.ResultNotNullViolation:
		return "23502"
	case replicatedstate.ResultTypeViolation:
		return "23514"
	}
	return ""
}

func (err *ReplicatedDataRefusalError) Unwrap() error { return err.cause }

// replicatedDataRefusal returns the client error for a definite data refusal
// carried by err, or nil when err is not one. The refusal keeps err as its
// cause, so a caller that settles on ErrDurableSQLAborted still sees it.
func replicatedDataRefusal(err error, snapshot *Snapshot, table string) error {
	code, ok := DurableSQLAbortResultCode(err)
	if !ok || !replicatedstate.ResultDataRefusal(code) {
		return nil
	}
	refusal := newReplicatedDataRefusal(code, snapshot, table, err).(*ReplicatedDataRefusalError)
	if detail, hasDetail := DurableSQLAbortRefusal(err); hasDetail {
		refusal.Relation = detail.Relation
		refusal.RowIndex = int(detail.RowIndex)
		refusal.SQLStateID = detail.SQLState
		refusal.Detail = string(detail.Detail())
		refusal.HasDetail = true
		if detail.SQLState == replicatedstate.SQLStateUniqueViolation && refusal.Detail != "" && refusal.Index == "" {
			refusal.Index = refusal.Detail
		}
	}
	return refusal
}

func newReplicatedDataRefusal(code uint32, snapshot *Snapshot, table string, cause error) error {
	refusal := &ReplicatedDataRefusalError{Code: code, Table: table, cause: cause}
	if code == replicatedstate.ResultUniqueIndexViolation && snapshot != nil && table != "" {
		// The shard reports which kind of entry collided, not which index;
		// name it when the table has exactly one unique index.
		indexes := snapshot.Indexes(table)
		for ordinal := range indexes.Len() {
			index, _ := indexes.At(ordinal)
			if index.Flags&IndexUnique == 0 {
				continue
			}
			if refusal.Index != "" {
				refusal.Index = ""
				break
			}
			refusal.Index = index.Name
		}
	}
	return refusal
}

// replicatedParticipantDataRefusal is a participant prepare or single-group
// commit that the shard refused for its data. It aborts the transaction like
// a conflict, but reports the violation instead of a serialization failure.
func replicatedParticipantDataRefusal(code uint32) error {
	return &ReplicatedDataRefusalError{Code: code, cause: errReplicatedParticipantRefused}
}

var errReplicatedParticipantRefused = errors.New("gateway: participant refused the transaction's data")

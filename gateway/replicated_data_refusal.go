package gateway

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// ReplicatedDataRefusalError is a write the shard refused for its data: a
// duplicate key, a NOT NULL or column-type violation, or a unique-index entry
// another row owns. The refusal is deterministic, so retrying the same write
// fails the same way; it is never reported as a serialization failure.
// Table and Index name the relation when the gateway knows them without a read.
type ReplicatedDataRefusalError struct {
	Code  uint32
	Table string
	Index string
	cause error
}

func (err *ReplicatedDataRefusalError) Error() string {
	table := "the written table"
	if err.Table != "" {
		table = fmt.Sprintf("table %q", err.Table)
	}
	switch err.Code {
	case replicatedstate.ResultKeyExists:
		return "duplicate key value violates the primary key of " + table
	case replicatedstate.ResultUniqueIndexViolation:
		if err.Index != "" {
			return fmt.Sprintf("duplicate key value violates unique index %q of %s", err.Index, table)
		}
		return "duplicate key value violates a unique index of " + table
	case replicatedstate.ResultNotNullViolation:
		return "null value violates a NOT NULL column of " + table
	case replicatedstate.ResultTypeViolation:
		return "a value does not match its declared column type or CHECK constraint in " + table
	}
	return fmt.Sprintf("the shard refused the written data (result %d)", err.Code)
}

// SQLState is the class the embedded server reports for the same violation.
func (err *ReplicatedDataRefusalError) SQLState() string {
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
	return newReplicatedDataRefusal(code, snapshot, table, err)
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

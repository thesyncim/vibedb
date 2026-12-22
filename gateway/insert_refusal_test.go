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
	} {
		p := &postgresWriteStatement{kind: c.kind, insertOneRow: c.oneRow}
		if got := p.refusedUnexplained(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// An UPDATE that hands a unique value from one row to another repeats a key
// of the index, which one request cannot carry.
func TestUpdateHandingOverUniqueValueRunsInTransaction(t *testing.T) {
	refused := fmt.Errorf("write: %w", ErrReplicatedSQLTransactionDuplicate)
	for kind, want := range map[sqlast.Kind]bool{sqlast.KindUpdate: true, sqlast.KindInsert: false} {
		p := &postgresWriteStatement{kind: kind}
		if got := p.autocommitNeedsTransaction(refused); got != want {
			t.Errorf("kind %v: %v, want %v", kind, got, want)
		}
		if p.autocommitNeedsTransaction(errors.Join(durable.ErrCommitOutcomeUnknown, refused)) {
			t.Errorf("kind %v ran again after an unknown outcome", kind)
		}
	}
}

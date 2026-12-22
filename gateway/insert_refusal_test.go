package gateway

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestInsertRefusedUnexplained(t *testing.T) {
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
		{"UPDATE", sqlast.KindUpdate, false, refused(replicatedstate.ResultTypeViolation), false},
		{"refused, but the outcome is unknown", sqlast.KindInsert, false, errors.Join(durable.ErrCommitOutcomeUnknown, refused(replicatedstate.ResultTypeViolation)), false},
		{"other error", sqlast.KindInsert, false, errors.New("lost"), false},
		{"success", sqlast.KindInsert, false, nil, false},
	} {
		p := &postgresWriteStatement{kind: c.kind, insertOneRow: c.oneRow}
		if got := p.insertRefusedUnexplained(c.err); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

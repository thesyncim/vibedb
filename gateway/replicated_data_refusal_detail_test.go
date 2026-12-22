package gateway

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

func TestReplicatedDataRefusalDetailAndSQLState(t *testing.T) {
	cases := []struct {
		name     string
		code     uint32
		state    [5]byte
		detail   string
		rowIndex uint32
		wantText string
	}{
		{
			name:     "check constraint",
			code:     replicatedstate.ResultTypeViolation,
			state:    replicatedstate.SQLStateCheckViolation,
			detail:   "positive_amount",
			rowIndex: 2,
			wantText: `check constraint "positive_amount"`,
		},
		{
			name:     "not null column",
			code:     replicatedstate.ResultNotNullViolation,
			state:    replicatedstate.SQLStateNotNullViolation,
			detail:   "email",
			rowIndex: 1,
			wantText: `column "email"`,
		},
		{
			name:     "invalid type",
			code:     replicatedstate.ResultTypeViolation,
			state:    replicatedstate.SQLStateInvalidTextRep,
			detail:   "age",
			rowIndex: 0,
			wantText: `column "age"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mr replicatedstate.MutationRefusal
			mr.Relation = 1
			mr.RowIndex = tc.rowIndex
			mr.Code = tc.code
			mr.SQLState = tc.state
			mr.SetDetailString(tc.detail)

			err := fmt.Errorf("direct: %w", durableSQLAbortedWithRefusal(tc.code, mr, true))
			got := replicatedDataRefusal(err, nil, "orders")
			refusal, ok := got.(*ReplicatedDataRefusalError)
			if !ok {
				t.Fatalf("got %T %v, want *ReplicatedDataRefusalError", got, got)
			}
			if !refusal.HasDetail || refusal.Relation != 1 || refusal.RowIndex != int(tc.rowIndex) {
				t.Fatalf("unexpected refusal metadata: %+v", refusal)
			}
			if refusal.SQLState() != string(tc.state[:]) {
				t.Fatalf("SQLState = %q, want %q", refusal.SQLState(), string(tc.state[:]))
			}
			if !strings.Contains(refusal.Error(), tc.wantText) {
				t.Fatalf("Error = %q, want substring %q", refusal.Error(), tc.wantText)
			}
		})
	}
}

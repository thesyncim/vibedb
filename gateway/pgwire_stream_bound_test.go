package gateway

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
)

func TestMaterializedReadBound(t *testing.T) {
	for _, err := range []error{
		ErrResultLimit,
		fmt.Errorf("wrapped: %w", query.ErrResultBudget),
		query.ErrIntermediateBudget,
		&query.ResultBudgetError{Rows: 2, RowLimit: 1},
		resultLimitError{},
	} {
		if !materializedReadBound(err) {
			t.Errorf("%v is a materialization bound", err)
		}
	}
	for _, err := range []error{errors.New("other"), ErrStaleGeneration, nil} {
		if materializedReadBound(err) {
			t.Errorf("%v is not a materialization bound", err)
		}
	}
}

// An autocommit SELECT whose pushed-down plan exceeded a fixed bound
// continues on the snapshot stream with no result quota: a session quota of
// one page still returns every row, and the read-only stream transaction is
// not limited by the transaction key bound.
func TestAutocommitStreamAfterBound(t *testing.T) {
	const n = 5*readPageRows + 3
	s, st := prepareStreamSelect(t, n)
	ctx := t.Context()
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s.rows, s.bytes = readPageRows, 1<<10
	p := st.(*postgresStatement)
	for range 2 {
		var rows pgwire.BackendRows
		rows.AllowStreaming(true)
		cur, err := s.beginStatement(ctx)
		if err != nil {
			t.Fatal(err)
		}
		handled, err := s.streamAfterBound(cur, p, nil, &rows)
		if !handled || err != nil {
			t.Fatalf("handled=%t err=%v", handled, err)
		}
		seen := make(map[int64]bool, n)
		for rows.Next() {
			v, err := strconv.ParseInt(string(rows.Cell(0).JSON()), 10, 64)
			if err != nil || seen[v] || v < 0 || v >= n {
				t.Fatalf("invalid value %d (%v)", v, err)
			}
			seen[v] = true
		}
		if err := rows.Close(); err != nil || len(seen) != n {
			t.Fatalf("rows=%d err=%v", len(seen), err)
		}
		if s.stmtCtxActive || s.distTx != nil {
			t.Fatal("stream left its statement or transaction open")
		}
	}
	// A shape with no streaming form reports the original bound.
	var rows pgwire.BackendRows
	if handled, _ := s.streamAfterBound(ctx, p, nil, &rows); handled {
		t.Fatal("streamed into a destination that does not allow streaming")
	}
}

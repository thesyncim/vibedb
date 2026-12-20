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

func TestAutocommitStreamWideRelations(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	const n = 1050
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("k-%05d", i), int64(i), int64(1), fmt.Sprintf("%04096d", i)}); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s.bytes = 4 << 20
	for _, sql := range []string{"SELECT v FROM messages WHERE n<501 UNION ALL SELECT v FROM messages WHERE n>=501", "SELECT DISTINCT v FROM messages", "SELECT DISTINCT v FROM messages ORDER BY v DESC", "SELECT v FROM (SELECT v FROM messages) AS x", "WITH x AS (SELECT v FROM messages) SELECT v FROM x"} {
		t.Run(sql, func(t *testing.T) {
			st, err := s.Prepare(ctx, sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			var rows pgwire.BackendRows
			rows.AllowStreaming(true)
			cur, err := s.beginStatement(ctx)
			if err != nil {
				t.Fatal(err)
			}
			handled, err := s.streamAfterBound(cur, st.(*postgresStatement), nil, &rows)
			if !handled || err != nil {
				t.Fatal(handled, err)
			}
			count := 0
			var seen [n]bool
			for rows.Next() {
				raw := rows.Cell(0).JSON()
				if len(raw) != 4098 {
					t.Fatal(len(raw))
				}
				k, err := strconv.Atoi(string(raw[len(raw)-5 : len(raw)-1]))
				if err != nil || k >= n || seen[k] {
					t.Fatal(k, err)
				}
				seen[k] = true
				count++
			}
			if err := rows.Close(); err != nil || count != n {
				t.Fatal(count, err)
			}
		})
	}
}

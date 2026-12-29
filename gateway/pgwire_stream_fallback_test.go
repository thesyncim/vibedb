package gateway

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestStreamSelectEligibleFallbackShapes(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	for _, tc := range []struct {
		name     string
		sql      string
		eligible bool
		pageFast bool
	}{
		{"union_distinct", "SELECT v FROM messages UNION SELECT v FROM messages", true, false},
		{"intersect_distinct", "SELECT v FROM messages INTERSECT SELECT v FROM messages", true, false},
		{"except_distinct", "SELECT v FROM messages EXCEPT SELECT v FROM messages", true, false},
		{"union_order_tail", "SELECT v FROM messages UNION SELECT v FROM messages ORDER BY v", true, false},
		{"in_subquery", "SELECT v FROM messages WHERE n IN (SELECT n FROM messages)", true, false},
		{"not_in_subquery", "SELECT v FROM messages WHERE n NOT IN (SELECT g FROM messages)", true, false},
		{"exists_subquery", "SELECT v FROM messages WHERE EXISTS (SELECT 1 FROM messages m WHERE m.n = messages.n)", true, false},
		{"not_exists_subquery", "SELECT v FROM messages WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.n = -1)", true, false},
		{"scalar_where_subquery", "SELECT v FROM messages WHERE n = (SELECT MAX(n) FROM messages)", true, false},
		{"scalar_select_subquery", "SELECT n, (SELECT MAX(n) FROM messages) FROM messages", true, false},
		{"recursive_cte", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 5) SELECT n FROM r", true, false},
		{"recursive_cte_table", "WITH RECURSIVE r(n, v) AS (SELECT n, v FROM messages WHERE n = 0 UNION ALL SELECT m.n, m.v FROM messages m JOIN r ON m.n = r.n + 1) SELECT v FROM r", true, false},
		{"union_all_fast", "SELECT v FROM messages WHERE n < 1 UNION ALL SELECT v FROM messages WHERE n >= 1", true, true},
		{"for_update_excluded", "SELECT v FROM messages WHERE n IN (SELECT n FROM messages) FOR UPDATE", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("Prepare(%q): %v", tc.sql, err)
			}
			defer st.Close()
			p := st.(*postgresStatement)
			if got := streamSelectEligible(p.tree, p.compiled); got != tc.eligible {
				t.Fatalf("streamSelectEligible=%t, want %t", got, tc.eligible)
			}
			if got := pageDriverStreamEligible(p.tree, p.compiled); got != tc.pageFast {
				t.Fatalf("pageDriverStreamEligible=%t, want %t", got, tc.pageFast)
			}
		})
	}
}

func TestAutocommitStreamFallbackWideShapes(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	const n = 1050 // 1050 * ~4098 bytes > 4 MiB
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("k-%05d", i), int64(i), int64(1), fmt.Sprintf("%04096d", i)}); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s.bytes = 4 << 20

	for _, tc := range []struct {
		name string
		sql  string
		want int
	}{
		{"union_distinct", "SELECT v FROM messages WHERE n < 600 UNION SELECT v FROM messages WHERE n >= 500", n},
		{"intersect_distinct", "SELECT v FROM messages INTERSECT SELECT v FROM messages WHERE n >= 0", n},
		{"except_distinct", "SELECT v FROM messages EXCEPT SELECT v FROM messages WHERE n < 0", n},
		{"in_subquery", "SELECT v FROM messages WHERE n IN (SELECT n FROM messages WHERE g = 1)", n},
		{"exists_subquery", "SELECT v FROM messages WHERE EXISTS (SELECT 1 FROM messages m WHERE m.n = messages.n)", n},
		{"scalar_subquery", "SELECT v FROM messages WHERE g = (SELECT MAX(g) FROM messages)", n},
		{"recursive_cte", fmt.Sprintf("WITH RECURSIVE r(n, v) AS (SELECT n, v FROM messages WHERE n = 0 UNION ALL SELECT m.n, m.v FROM messages m JOIN r ON m.n = r.n + 1 WHERE r.n < %d) SELECT v FROM r", n-1), n},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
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
				t.Fatalf("handled=%t err=%v", handled, err)
			}
			seen := make(map[int]bool, tc.want)
			totalBytes := 0
			for rows.Next() {
				raw := rows.Cell(0).JSON()
				if len(raw) != 4098 {
					t.Fatalf("unexpected cell byte len %d", len(raw))
				}
				totalBytes += len(raw)
				k, err := strconv.Atoi(string(raw[len(raw)-5 : len(raw)-1]))
				if err != nil || k < 0 || k >= n || seen[k] {
					t.Fatalf("invalid or duplicate row %d (%v)", k, err)
				}
				seen[k] = true
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("rows.Close: %v", err)
			}
			if len(seen) != tc.want {
				t.Fatalf("rows=%d, want %d", len(seen), tc.want)
			}
			if totalBytes <= 4<<20 {
				t.Fatalf("totalBytes=%d, expected >4 MiB", totalBytes)
			}
			if s.stmtCtxActive || s.distTx != nil {
				t.Fatal("stream left statement or transaction open")
			}
		})
	}
}

func TestAutocommitStreamFallbackTempFileLimit(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	const n = 200 // ~820 KiB > 256 KiB spill threshold and > 512 KiB limit
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("k-%05d", i), int64(i), int64(1), fmt.Sprintf("%04096d", i)}); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"union_distinct", "SELECT v FROM messages WHERE n < 150 UNION SELECT v FROM messages WHERE n >= 50"},
		{"in_subquery", "SELECT v FROM messages WHERE n IN (SELECT n FROM messages)"},
		{"recursive_cte", fmt.Sprintf("WITH RECURSIVE r(n, v) AS (SELECT n, v FROM messages WHERE n = 0 UNION ALL SELECT m.n, m.v FROM messages m JOIN r ON m.n = r.n + 1 WHERE r.n < %d) SELECT v FROM r", n-1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := s.Prepare(ctx, tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			p := st.(*postgresStatement)

			// Tiny temp_file_limit must fail with SpillBudgetError (PG 53400).
			if err := s.SetTempFileLimit(512 << 10); err != nil {
				t.Fatal(err)
			}
			cur, err := s.beginStatement(ctx)
			if err != nil {
				t.Fatal(err)
			}
			dtx, err := s.beginStandaloneTx(cur, driver.TxOptions{ReadOnly: true})
			if err != nil {
				s.endStatement()
				t.Fatal(err)
			}
			opts := s.execOptions(false, nil)
			opts.SpillDirectory = dir
			stream, err := p.newRowStream(cur, dtx, true, nil, opts)
			if err != nil {
				_ = dtx.Rollback(cur)
				s.endStatement()
				t.Fatal(err)
			}
			_, _, err = stream.NextBatch()
			var spillErr *query.SpillBudgetError
			if !errors.Is(err, query.ErrSpillBudget) || !errors.As(err, &spillErr) || spillErr.Limit != 512<<10 {
				_ = stream.Close()
				t.Fatalf("got err=%v, want SpillBudgetError with limit %d", err, 512<<10)
			}
			if closeErr := stream.Close(); closeErr != nil {
				t.Fatalf("stream.Close: %v", closeErr)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Fatalf("leftover spill files: %v (%v)", entries, err)
			}

			// Unlimited temp_file_limit (-1) must succeed.
			if err := s.SetTempFileLimit(-1); err != nil {
				t.Fatal(err)
			}
			var rows pgwire.BackendRows
			rows.AllowStreaming(true)
			cur, err = s.beginStatement(ctx)
			if err != nil {
				t.Fatal(err)
			}
			handled, err := s.streamAfterBound(cur, p, nil, &rows)
			if !handled || err != nil {
				t.Fatalf("unlimited: handled=%t err=%v", handled, err)
			}
			count := 0
			for rows.Next() {
				count++
			}
			if err := rows.Close(); err != nil || count != n {
				t.Fatalf("unlimited: count=%d err=%v", count, err)
			}
		})
	}
}

func TestStreamFallbackRespectsExplicitResultBytes(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	const n = 300
	for i := range n {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("k-%05d", i), int64(i), int64(1), fmt.Sprintf("%04096d", i)}); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := s.Prepare(ctx, "SELECT v FROM messages UNION SELECT v FROM messages")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	p := st.(*postgresStatement)

	// Explicit positive ResultBytes is honored on the fallback path.
	cur, err := s.beginStatement(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dtx, err := s.beginStandaloneTx(cur, driver.TxOptions{ReadOnly: true})
	if err != nil {
		s.endStatement()
		t.Fatal(err)
	}
	opts := query.ExecOptions{ResultRows: -1, ResultBytes: 256 << 10, SpillBytes: -1}
	stream, err := p.newRowStream(cur, dtx, true, nil, opts)
	if err != nil {
		_ = dtx.Rollback(cur)
		s.endStatement()
		t.Fatal(err)
	}
	_, _, err = stream.NextBatch()
	_ = stream.Close()
	if !errors.Is(err, query.ErrResultBudget) {
		t.Fatalf("explicit ResultBytes: err=%v, want query.ErrResultBudget", err)
	}

	// Zero / -1 ResultBytes allows full streaming.
	for _, limit := range []int64{0, -1} {
		cur, err = s.beginStatement(ctx)
		if err != nil {
			t.Fatal(err)
		}
		dtx, err = s.beginStandaloneTx(cur, driver.TxOptions{ReadOnly: true})
		if err != nil {
			s.endStatement()
			t.Fatal(err)
		}
		stream, err = p.newRowStream(cur, dtx, true, nil, query.ExecOptions{ResultRows: -1, ResultBytes: limit, SpillBytes: -1})
		if err != nil {
			_ = dtx.Rollback(cur)
			s.endStatement()
			t.Fatal(err)
		}
		count := 0
		for {
			page, ok, err := stream.NextBatch()
			if err != nil {
				_ = stream.Close()
				t.Fatalf("limit=%d: %v", limit, err)
			}
			if !ok {
				break
			}
			for page.Next() {
				count++
			}
		}
		if err := stream.Close(); err != nil || count != n {
			t.Fatalf("limit=%d: count=%d err=%v", limit, count, err)
		}
	}
}

func TestStreamFallbackEmptyAndEarlyClose(t *testing.T) {
	s, _ := prepareStreamSelect(t, 0)
	ctx := t.Context()
	put, err := s.Prepare(ctx, "INSERT INTO messages(id,n,g,v) VALUES(?,?,?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer put.Close()
	for i := range 200 {
		if _, err := put.Exec(ctx, []any{fmt.Sprintf("k-%05d", i), int64(i), int64(1), fmt.Sprintf("%04096d", i)}); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// Empty result
	emptySt, err := s.Prepare(ctx, "SELECT v FROM messages WHERE n < 0 UNION SELECT v FROM messages WHERE n < 0")
	if err != nil {
		t.Fatal(err)
	}
	defer emptySt.Close()
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	cur, err := s.beginStatement(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if handled, err := s.streamAfterBound(cur, emptySt.(*postgresStatement), nil, &rows); !handled || err != nil {
		t.Fatalf("empty: handled=%t err=%v", handled, err)
	}
	if rows.Next() {
		t.Fatal("expected 0 rows")
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}

	// Early close after 1 row on a spilled stream
	dir := t.TempDir()
	wideSt, err := s.Prepare(ctx, "SELECT v FROM messages WHERE n IN (SELECT n FROM messages)")
	if err != nil {
		t.Fatal(err)
	}
	defer wideSt.Close()
	cur, err = s.beginStatement(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dtx, err := s.beginStandaloneTx(cur, driver.TxOptions{ReadOnly: true})
	if err != nil {
		s.endStatement()
		t.Fatal(err)
	}
	stream, err := wideSt.(*postgresStatement).newRowStream(cur, dtx, true, nil, query.ExecOptions{SpillDirectory: dir, SpillBytes: -1})
	if err != nil {
		_ = dtx.Rollback(cur)
		s.endStatement()
		t.Fatal(err)
	}
	page, ok, err := stream.NextBatch()
	if err != nil || !ok || !page.Next() {
		_ = stream.Close()
		t.Fatalf("first row: ok=%t err=%v", ok, err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if s.stmtCtxActive || s.distTx != nil {
		t.Fatal("early close left statement or tx open")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatalf("leftover spill files: %v (%v)", entries, err)
	}
}

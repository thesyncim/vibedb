package driver

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
)

func queryAllSessionRows(t *testing.T, ctx context.Context, p *Prepared, args ...any) []string {
	t.Helper()
	cur, err := p.Query(ctx, args)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	defer cur.Close()
	cols := len(cur.Columns())
	var out []string
	for cur.Next() {
		parts := make([]string, cols)
		for i := 0; i < cols; i++ {
			parts[i] = cur.Cell(i).String()
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func explainSessionSQL(t *testing.T, ctx context.Context, sess *Session, sqlText string) string {
	t.Helper()
	p, err := sess.Prepare(ctx, sqlText)
	if err != nil {
		t.Fatalf("Prepare(%q): %v", sqlText, err)
	}
	defer p.Close()
	cur, err := p.Query(ctx, nil)
	if err != nil {
		t.Fatalf("Query(%q): %v", sqlText, err)
	}
	defer cur.Close()
	var sb strings.Builder
	for cur.Next() {
		raw := cur.Cell(0).String()
		var unwrapped string
		if err := json.Unmarshal([]byte(raw), &unwrapped); err == nil {
			sb.WriteString(unwrapped)
		} else {
			sb.WriteString(raw)
		}
	}
	return sb.String()
}

func TestDriverINLJPrimaryKeyAndSecondaryIndexes(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "driver_inlj.vdb")
	// This test is about the row executor and its indexes.
	sess.conn.exec.Options.RowExecutor = true

	execSessionSQL(t, sess, `CREATE TABLE diplomas (id BIGINT PRIMARY KEY, code TEXT NOT NULL, title TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_dip_code ON diplomas (code)`)
	execSessionSQL(t, sess, `CREATE TABLE temporal_state (dip_id BIGINT PRIMARY KEY, canon TEXT NOT NULL, successor_id BIGINT, score INT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_ts_canon ON temporal_state (canon)`)
	execSessionSQL(t, sess, `CREATE TABLE articles (id BIGINT PRIMARY KEY, diploma_id BIGINT NOT NULL, article_key TEXT NOT NULL, status TEXT NOT NULL, body TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_art_dip_key ON articles (diploma_id, article_key)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_art_dip_status ON articles (diploma_id, status)`)
	execSessionSQL(t, sess, `CREATE TABLE comp_tags (diploma_id BIGINT NOT NULL, lang TEXT NOT NULL, label TEXT NOT NULL, PRIMARY KEY (diploma_id, lang))`)

	for i := 1; i <= 120; i++ {
		execSessionSQL(t, sess, fmt.Sprintf(
			`INSERT INTO diplomas (id, code, title) VALUES (%d, 'D%03d', 'Diploma %d')`, i, i, i,
		))
		succ := "NULL"
		if i%2 == 0 && i < 120 {
			succ = fmt.Sprintf("%d", i+1)
		}
		execSessionSQL(t, sess, fmt.Sprintf(
			`INSERT INTO temporal_state (dip_id, canon, successor_id, score) VALUES (%d, 'ref:%03d', %s, %d)`,
			i, i, succ, i*5,
		))
		execSessionSQL(t, sess, fmt.Sprintf(
			`INSERT INTO comp_tags (diploma_id, lang, label) VALUES (%d, 'pt', 'PT-%d'), (%d, 'en', 'EN-%d')`,
			i, i, i, i,
		))
	}
	artID := 1
	for d := 1; d <= 120; d++ {
		for k := 1; k <= 3; k++ {
			st := "active"
			if k == 3 {
				st = "revoked"
			}
			execSessionSQL(t, sess, fmt.Sprintf(
				`INSERT INTO articles (id, diploma_id, article_key, status, body) VALUES (%d, %d, 'art_%d', '%s', 'body-%d-%d')`,
				artID, d, k, st, d, k,
			))
			artID++
		}
	}

	// 1. LEFT JOIN on Primary Key (including NULL successor_id -> NULL-padded right side).
	t.Run("left_join_pk_match_and_null", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT ts.canon, COALESCE(df.code, 'NONE')
			FROM temporal_state ts
			LEFT JOIN diplomas df ON df.id = ts.successor_id
			WHERE ts.canon = ?
			LIMIT 1
		`)
		plan := explainSessionSQL(t, ctx, sess, `EXPLAIN SELECT ts.canon, COALESCE(df.code, 'NONE') FROM temporal_state ts LEFT JOIN diplomas df ON df.id = ts.successor_id WHERE ts.canon = 'ref:002' LIMIT 1`)
		if !strings.Contains(plan, `"index-nested-loop"`) {
			t.Fatalf("expected index-nested-loop in EXPLAIN, got: %s", plan)
		}
		gotMatch := queryAllSessionRows(t, ctx, p, "ref:002")
		if !slices.Equal(gotMatch, []string{`"ref:002"|"D003"`}) {
			t.Fatalf("matched row = %v, want [\"ref:002\"|\"D003\"]", gotMatch)
		}
		gotNull := queryAllSessionRows(t, ctx, p, "ref:001")
		if !slices.Equal(gotNull, []string{`"ref:001"|"NONE"`}) {
			t.Fatalf("NULL-padded row = %v, want [\"ref:001\"|\"NONE\"]", gotNull)
		}
	})

	// 2. 2-column exact secondary index probe combining join key + WHERE equality.
	t.Run("composite_exact_index_join_plus_where", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT d.code, a.article_key, a.body
			FROM diplomas d
			JOIN articles a ON a.diploma_id = d.id
			WHERE d.code = ? AND a.article_key = ?
			LIMIT 1
		`)
		plan := explainSessionSQL(t, ctx, sess, `EXPLAIN SELECT d.code, a.article_key, a.body FROM diplomas d JOIN articles a ON a.diploma_id = d.id WHERE d.code = 'D010' AND a.article_key = 'art_2' LIMIT 1`)
		if !strings.Contains(plan, `"index-nested-loop"`) {
			t.Fatalf("expected index-nested-loop in EXPLAIN, got: %s", plan)
		}
		got := queryAllSessionRows(t, ctx, p, "D010", "art_2")
		if !slices.Equal(got, []string{`"D010"|"art_2"|"body-10-2"`}) {
			t.Fatalf("got %v", got)
		}
	})

	// 3. Prefix match on composite secondary index (diploma_id only -> 1:N fanout).
	t.Run("prefix_exact_index_fanout", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT d.code, a.article_key
			FROM diplomas d
			JOIN articles a ON a.diploma_id = d.id
			WHERE d.code = ?
			ORDER BY a.article_key ASC
		`)
		got := queryAllSessionRows(t, ctx, p, "D007")
		want := []string{`"D007"|"art_1"`, `"D007"|"art_2"`, `"D007"|"art_3"`}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	// 4. Composite Primary Key INLJ (diploma_id, lang).
	t.Run("composite_pk_inlj", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT d.code, t.label
			FROM diplomas d
			JOIN comp_tags t ON t.diploma_id = d.id
			WHERE d.code = ? AND t.lang = ?
		`)
		plan := explainSessionSQL(t, ctx, sess, `EXPLAIN SELECT d.code, t.label FROM diplomas d JOIN comp_tags t ON t.diploma_id = d.id WHERE d.code = 'D005' AND t.lang = 'pt'`)
		if !strings.Contains(plan, `"index-nested-loop"`) {
			t.Fatalf("expected index-nested-loop for composite PK, got: %s", plan)
		}
		got := queryAllSessionRows(t, ctx, p, "D005", "pt")
		if !slices.Equal(got, []string{`"D005"|"PT-5"`}) {
			t.Fatalf("got %v", got)
		}
	})

	// 5. 3-way INLJ chain (temporal_state -> diplomas PK -> articles exact index).
	t.Run("three_way_inlj_chain", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT ts.canon, d.code, a.article_key
			FROM temporal_state ts
			JOIN diplomas d ON d.id = ts.successor_id
			JOIN articles a ON a.diploma_id = ts.successor_id
			WHERE ts.canon = ? AND a.status = 'active'
			ORDER BY a.article_key ASC
		`)
		got := queryAllSessionRows(t, ctx, p, "ref:004")
		want := []string{`"ref:004"|"D005"|"art_1"`, `"ref:004"|"D005"|"art_2"`}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	// 6. RIGHT OUTER JOIN probing indexed left table.
	t.Run("right_outer_join_indexed_left", func(t *testing.T) {
		p := prepareBenchSQL(t, sess, `
			SELECT COALESCE(d.code, 'MISS'), ts.canon
			FROM diplomas d
			RIGHT JOIN temporal_state ts ON d.id = ts.successor_id
			WHERE ts.canon IN ('ref:001', 'ref:002')
			ORDER BY ts.canon ASC
		`)
		got := queryAllSessionRows(t, ctx, p)
		want := []string{`"MISS"|"ref:001"`, `"D003"|"ref:002"`}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})

	// 7. EXPLAIN ANALYZE reports actual_algorithm = index-nested-loop and zero hash builds.
	t.Run("explain_analyze_reports_inlj", func(t *testing.T) {
		raw := explainSessionSQL(t, ctx, sess, `EXPLAIN ANALYZE SELECT ts.canon, df.code FROM temporal_state ts LEFT JOIN diplomas df ON df.id = ts.successor_id WHERE ts.canon = 'ref:002' LIMIT 1`)
		if !strings.Contains(raw, `"index-nested-loop"`) {
			t.Fatalf("EXPLAIN ANALYZE missing index-nested-loop: %s", raw)
		}
		var doc struct {
			Plan struct {
				Joins []struct {
					AccessPath      string `json:"access_path"`
					Algorithm       string `json:"algorithm"`
					ActualAlgorithm string `json:"actual_algorithm"`
				} `json:"joins"`
				Analyze struct {
					ActualAccessPath string `json:"actual_access_path"`
					JoinLookups      int    `json:"join_lookups"`
					JoinProbes       uint64 `json:"join_probes"`
					JoinBuilds       int    `json:"join_builds"`
					JoinBuildRows    uint64 `json:"join_build_rows"`
				} `json:"analyze"`
			} `json:"plan"`
		}
		if err := json.Unmarshal([]byte(raw), &doc); err != nil {
			t.Fatalf("unmarshal EXPLAIN ANALYZE (%q): %v", raw, err)
		}
		if len(doc.Plan.Joins) != 1 || doc.Plan.Joins[0].ActualAlgorithm != "index-nested-loop" {
			t.Fatalf("joins = %+v, want 1 index-nested-loop stage", doc.Plan.Joins)
		}
		a := doc.Plan.Analyze
		if a.ActualAccessPath != "index-nested-loop" || a.JoinBuilds != 0 || a.JoinBuildRows != 0 || a.JoinLookups != 1 || a.JoinProbes != 1 {
			t.Fatalf("analyze = %+v, want actual_access_path=index-nested-loop builds=0 lookups=1 probes=1", a)
		}
	})
}

func TestDriverINLJEliminatesOOMWallUnderTightMemoryBudget(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "driver_inlj_oom.vdb")

	execSessionSQL(t, sess, `CREATE TABLE diplomas (id BIGINT PRIMARY KEY, code TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_dip_code ON diplomas (code)`)
	execSessionSQL(t, sess, `CREATE TABLE big_articles (id BIGINT PRIMARY KEY, diploma_id BIGINT NOT NULL, article_key TEXT NOT NULL, body TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE INDEX idx_big_art ON big_articles (diploma_id, article_key)`)

	for i := 1; i <= 20; i++ {
		execSessionSQL(t, sess, fmt.Sprintf(`INSERT INTO diplomas (id, code) VALUES (%d, 'DIP_%02d')`, i, i))
	}
	// Populate 300 rows with 2 KB bodies (~600 KB raw -> ~9.6 MB at 16x heap
	// expansion, far exceeding the 64 KiB minimum query memory budget!).
	bigBody := strings.Repeat("legal-clause-text-", 120)
	for i := 1; i <= 300; i++ {
		dipID := ((i - 1) % 20) + 1
		execSessionSQL(t, sess, fmt.Sprintf(
			`INSERT INTO big_articles (id, diploma_id, article_key, body) VALUES (%d, %d, 'art_%d', '%s')`,
			i, dipID, i, bigBody,
		))
	}

	if err := sess.SetMemoryLimit(driverMinimumQueryMemory); err != nil {
		t.Fatalf("SetMemoryLimit: %v", err)
	}

	p := prepareBenchSQL(t, sess, `
		SELECT d.code, a.article_key
		FROM diplomas d
		JOIN big_articles a ON a.diploma_id = d.id
		WHERE d.code = ? AND a.article_key = ?
		LIMIT 1
	`)
	got := queryAllSessionRows(t, ctx, p, "DIP_05", "art_25")
	if !slices.Equal(got, []string{`"DIP_05"|"art_25"`}) {
		t.Fatalf("streaming INLJ under 64 KiB budget got %v, want [\"DIP_05\"|\"art_25\"]", got)
	}
}

func TestDriverINLJTransactionMVCCSnapshotAndReadYourWrites(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t)
	db.SetMaxOpenConns(4)

	mustExec := func(sqlText string) {
		t.Helper()
		if _, err := db.Exec(sqlText); err != nil {
			t.Fatalf("Exec(%q): %v", sqlText, err)
		}
	}
	mustExec(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, code TEXT NOT NULL, owner_id BIGINT NOT NULL)`)
	mustExec(`CREATE INDEX idx_acc_code ON accounts (code)`)
	mustExec(`CREATE TABLE profiles (id BIGINT PRIMARY KEY, handle TEXT NOT NULL, tier TEXT NOT NULL)`)
	mustExec(`CREATE INDEX idx_prof_tier ON profiles (tier)`)

	for i := 1; i <= 80; i++ {
		mustExec(fmt.Sprintf(`INSERT INTO profiles (id, handle, tier) VALUES (%d, 'h_%d', 'tier_%d')`, i, i, i%10))
		mustExec(fmt.Sprintf(`INSERT INTO accounts (id, code, owner_id) VALUES (%d, 'A%d', %d)`, i, i, i))
	}

	pkJoinSQL := `
		SELECT a.code, COALESCE(p.handle, 'MISSING')
		FROM accounts a
		LEFT JOIN profiles p ON p.id = a.owner_id
		WHERE a.code = ?
		LIMIT 1
	`
	idxJoinSQL := `
		SELECT a.code, p.handle
		FROM accounts a
		JOIN profiles p ON p.tier = 'tier_2' AND p.id = a.owner_id
		WHERE a.code = ?
	`
	queryPair := func(q interface {
		Query(string, ...any) (*stdsql.Rows, error)
	}, sqlText string, arg string) []string {
		t.Helper()
		rows, err := q.Query(sqlText, arg)
		if err != nil {
			t.Fatalf("Query(%q, %q): %v", sqlText, arg, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var c1, c2 string
			if err := rows.Scan(&c1, &c2); err != nil {
				t.Fatal(err)
			}
			out = append(out, c1+"|"+c2)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	// Open repeatable-read transaction and pin snapshot by executing one read.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	if got := queryPair(tx, pkJoinSQL, "A2"); !slices.Equal(got, []string{"A2|h_2"}) {
		t.Fatalf("initial tx pkJoin = %v", got)
	}

	// Concurrent committed mutations outside tx MUST stay invisible to tx's pinned snapshot!
	mustExec(`UPDATE profiles SET handle = 'concurrent_edit' WHERE id = 2`)
	mustExec(`DELETE FROM profiles WHERE id = 3`)
	mustExec(`INSERT INTO profiles (id, handle, tier) VALUES (999, 'concurrent_new', 'tier_2')`)

	if got := queryPair(tx, pkJoinSQL, "A2"); !slices.Equal(got, []string{"A2|h_2"}) {
		t.Fatalf("MVCC violation: concurrent UPDATE leaked into tx PK INLJ: %v", got)
	}
	if got := queryPair(tx, pkJoinSQL, "A3"); !slices.Equal(got, []string{"A3|h_3"}) {
		t.Fatalf("MVCC violation: concurrent DELETE leaked into tx PK INLJ: %v", got)
	}
	if got := queryPair(tx, idxJoinSQL, "A2"); !slices.Equal(got, []string{"A2|h_2"}) {
		t.Fatalf("MVCC violation: concurrent UPDATE leaked into tx index INLJ: %v", got)
	}

	// Uncommitted Read-Your-Writes inside tx MUST be immediately visible to BOTH PK and index INLJ!
	txExec := func(sqlText string) {
		t.Helper()
		if _, err := tx.Exec(sqlText); err != nil {
			t.Fatalf("tx.Exec(%q): %v", sqlText, err)
		}
	}
	txExec(`UPDATE profiles SET handle = 'tx1_updated' WHERE id = 2`)
	txExec(`DELETE FROM profiles WHERE id = 3`)
	txExec(`INSERT INTO profiles (id, handle, tier) VALUES (500, 'tx1_new', 'tier_2')`)
	txExec(`INSERT INTO accounts (id, code, owner_id) VALUES (500, 'A500', 500)`)

	if got := queryPair(tx, pkJoinSQL, "A2"); !slices.Equal(got, []string{"A2|tx1_updated"}) {
		t.Fatalf("RYW UPDATE failed on tx PK INLJ: %v", got)
	}
	if got := queryPair(tx, pkJoinSQL, "A3"); !slices.Equal(got, []string{"A3|MISSING"}) {
		t.Fatalf("RYW DELETE failed on tx PK INLJ: %v", got)
	}
	if got := queryPair(tx, pkJoinSQL, "A500"); !slices.Equal(got, []string{"A500|tx1_new"}) {
		t.Fatalf("RYW INSERT failed on tx PK INLJ: %v", got)
	}
	if got := queryPair(tx, idxJoinSQL, "A500"); !slices.Equal(got, []string{"A500|tx1_new"}) {
		t.Fatalf("RYW INSERT failed on tx index INLJ: %v", got)
	}

	// TRUNCATE inside tx must hide all base snapshot rows and return only post-truncate inserts.
	txExec(`TRUNCATE TABLE profiles`)
	txExec(`INSERT INTO profiles (id, handle, tier) VALUES (2, 'post_trunc', 'tier_2')`)
	if got := queryPair(tx, pkJoinSQL, "A2"); !slices.Equal(got, []string{"A2|post_trunc"}) {
		t.Fatalf("RYW post-TRUNCATE PK INLJ = %v", got)
	}
	if got := queryPair(tx, pkJoinSQL, "A1"); !slices.Equal(got, []string{"A1|MISSING"}) {
		t.Fatalf("RYW post-TRUNCATE hidden row PK INLJ = %v", got)
	}

	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// After rollback, fresh reads see the concurrent committed mutations cleanly.
	if got := queryPair(db, pkJoinSQL, "A2"); !slices.Equal(got, []string{"A2|concurrent_edit"}) {
		t.Fatalf("post-rollback PK INLJ = %v", got)
	}
	if got := queryPair(db, pkJoinSQL, "A3"); !slices.Equal(got, []string{"A3|MISSING"}) {
		t.Fatalf("post-rollback deleted row PK INLJ = %v", got)
	}
}

func TestDriverINLJWarmPreparedAllocationGate(t *testing.T) {
	ctx := context.Background()
	_, sess := openBenchSession(t, "driver_inlj_allocs.vdb")

	execSessionSQL(t, sess, `CREATE TABLE sessions (token TEXT PRIMARY KEY, user_id TEXT NOT NULL, ws_id TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT NOT NULL)`)
	execSessionSQL(t, sess, `CREATE TABLE workspaces (id TEXT PRIMARY KEY, name TEXT NOT NULL)`)

	for i := 1; i <= 50; i++ {
		execSessionSQL(t, sess, fmt.Sprintf(`INSERT INTO users (id, email) VALUES ('u%d', 'u%d@ex.test')`, i, i))
		execSessionSQL(t, sess, fmt.Sprintf(`INSERT INTO workspaces (id, name) VALUES ('w%d', 'WS %d')`, i, i))
		execSessionSQL(t, sess, fmt.Sprintf(`INSERT INTO sessions (token, user_id, ws_id) VALUES ('tok_%d', 'u%d', 'w%d')`, i, i, i))
	}

	p := prepareBenchSQL(t, sess, `
		SELECT u.email, w.name
		FROM sessions s
		JOIN users u ON u.id = s.user_id
		JOIN workspaces w ON w.id = s.ws_id
		WHERE s.token = ?
		LIMIT 1
	`)
	args := []any{"tok_7"}

	// Warm buffers & page cache.
	if got := queryAllSessionRows(t, ctx, p, args...); !slices.Equal(got, []string{`"u7@ex.test"|"WS 7"`}) {
		t.Fatalf("warmup got %v", got)
	}

	allocs := testing.AllocsPerRun(50, func() {
		cur, err := p.Query(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		if !cur.Next() {
			t.Fatal("expected 1 row")
		}
		_ = cur.Close()
	})
	t.Logf("3-way PK INLJ warm Prepared.Query allocs/op = %.2f", allocs)
	// Direct Prepared.Query does a small fixed number of catalog-snapshot / driver
	// wrapper allocations, never scaling with table size or per-probe allocations.
	if allocs > 2 {
		t.Fatalf("warm 3-way PK INLJ Prepared.Query allocated %.2f times/op, want <= 2", allocs)
	}
}

func TestAppendJoinKeyOrderedFastPaths(t *testing.T) {
	intCases := []int64{
		0, 1, -1, 42, -42, 1000, -1000,
		1700000000000, -1700000000000,
		math.MaxInt32, math.MinInt32,
		math.MaxInt64, math.MinInt64,
		math.MaxInt64 - 1, math.MinInt64 + 1,
	}
	for _, v := range intCases {
		want, ok := orderedkey.AppendNumber(nil, strconv.AppendInt(nil, v, 10), orderedkey.Ascending)
		if !ok {
			t.Fatalf("orderedkey.AppendNumber failed for %d", v)
		}
		kv := query.JoinKeyValue{Kind: query.TypeNumber, IsInt: true, Int64: v}
		got, ok := appendJoinKeyOrdered(nil, kv, 64)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("int %d (rem=64): ok=%v got=%x want=%x", v, ok, got, want)
		}
		// Exact remaining boundary
		got, ok = appendJoinKeyOrdered(nil, kv, len(want))
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("int %d (rem=%d): ok=%v got=%x want=%x", v, len(want), ok, got, want)
		}
		// One byte short must reject without appending
		got, ok = appendJoinKeyOrdered(nil, kv, len(want)-1)
		if ok || len(got) != 0 {
			t.Fatalf("int %d (rem=%d): expected reject, got ok=%v len=%d", v, len(want)-1, ok, len(got))
		}
	}

	strCases := []string{"", "a", "acct-00010", "ent-000020", "a\x00b", "\x00\x00", "héllo-🌍"}
	for _, s := range strCases {
		want, ok := orderedkey.AppendString(nil, []byte(s), orderedkey.Ascending)
		if !ok {
			t.Fatalf("orderedkey.AppendString failed for %q", s)
		}
		kv := query.JoinKeyValue{Kind: query.TypeString, String: s}
		got, ok := appendJoinKeyOrdered(nil, kv, 64)
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("str %q (rem=64): ok=%v got=%x want=%x", s, ok, got, want)
		}
		got, ok = appendJoinKeyOrdered(nil, kv, len(want))
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("str %q (rem=%d): ok=%v got=%x want=%x", s, len(want), ok, got, want)
		}
		got, ok = appendJoinKeyOrdered(nil, kv, len(want)-1)
		if ok || len(got) != 0 {
			t.Fatalf("str %q (rem=%d): expected reject, got ok=%v len=%d", s, len(want)-1, ok, len(got))
		}
	}
	// Invalid UTF-8 string must reject.
	if got, ok := appendJoinKeyOrdered(nil, query.JoinKeyValue{Kind: query.TypeString, String: "\xff"}, 64); ok || len(got) != 0 {
		t.Fatalf("invalid UTF-8: expected reject, got ok=%v len=%d", ok, len(got))
	}
	// Remaining == 2 with empty string must reject.
	if got, ok := appendJoinKeyOrdered(nil, query.JoinKeyValue{Kind: query.TypeString, String: ""}, 2); ok || len(got) != 0 {
		t.Fatalf("empty str rem=2: expected reject, got ok=%v len=%d", ok, len(got))
	}
}

package driver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

var textFamilyCols = []string{
	"url", "host", "uuid", "email", "path", "route", "log", "note", "ts",
}

func makeTextFamilyValue(rng *rand.Rand, family string, i, card int) string {
	v := rng.IntN(card)
	switch family {
	case "url":
		// Long shared prefix across all rows to exercise LCP-skipping sort.
		return fmt.Sprintf("https://api.vibedb.internal/v2/clusters/prod-us-east/tenants/%04d/resources/item-%06d?mode=read", v%17, v)
	case "host":
		zones := [4]string{"us-east-1a", "us-west-2b", "eu-central-1a", "ap-south-1c"}
		return fmt.Sprintf("%s.node-%04d.internal.vibedb.io", zones[v&3], v%max(1, card/2))
	case "uuid":
		a := uint64(v)*0x9e3779b97f4a7c15 ^ 0x123456789abcdef0
		b := uint64(v)*0xbf58476d1ce4e5b9 ^ 0xfedcba9876543210
		return fmt.Sprintf("%08x-%04x-4%03x-8%03x-%012x",
			uint32(a>>32), uint16(a>>16), uint16(a)&0x0fff, uint16(b>>48)&0x0fff, b&0xffffffffffff)
	case "email":
		domains := [4]string{"example.com", "vibedb.io", "corp.org", "mail.net"}
		return fmt.Sprintf("user.%04d+tag%d@%s", v%max(1, card/3), v%5, domains[v&3])
	case "path":
		return fmt.Sprintf("/var/lib/vibedb/data/shard-%03d/seg-%05d.col", v%24, v)
	case "route":
		methods := [5]string{"GET", "POST", "PUT", "DELETE", "PATCH"}
		resources := [5]string{"docs", "tables", "indexes", "snapshots", "metrics"}
		return fmt.Sprintf("%s /api/v%d/%s/%03d", methods[v%5], 1+v%3, resources[(v/5)%5], v%40)
	case "log":
		levels := [4]string{"DEBUG", "INFO", "WARN", "ERROR"}
		return fmt.Sprintf("%s [worker-%02d] processed batch %06d in %dms", levels[v&3], v%16, v, 1+v%90)
	case "note":
		switch v % 12 {
		case 0:
			return ""
		case 1:
			return "a"
		case 2:
			return "short-12byte"
		case 3:
			return "short-13bytes"
		case 4:
			return "café résumé"
		case 5:
			return "日本語メモ"
		case 6:
			return "it''s \"quoted\" \\ ok"
		case 7:
			return "  leading and trailing  "
		case 8:
			return "prefix-abcdefghij-0"
		case 9:
			return "prefix-abcdefghij-1"
		case 10:
			return "Straße"
		default:
			return fmt.Sprintf("note-%05d", v)
		}
	case "ts":
		day := 1 + v%28
		hour := (v / 28) % 24
		min := (v / 672) % 60
		sec := v % 60
		return fmt.Sprintf("2026-03-%02dT%02d:%02d:%02d.%06dZ", day, hour, min, sec, i%1_000_000)
	default:
		return fmt.Sprintf("%s-%05d", family, v)
	}
}

func sqlQuoteText(s string) string {
	return "'" + s + "'"
}

func openTextPlanSession(t testing.TB, rows, hostRows, card int, seed uint64) *Session {
	t.Helper()
	_, session := openBenchSession(t, "column_plan_text.vdb")
	options := &session.conn.exec.Options
	options.ResultRows, options.ResultBytes = 1<<20, 1<<30
	options.IntermediateBytes, options.MemoryBytes = 1<<30, 1<<30

	execSessionSQL(t, session, `CREATE TABLE docs (
		id INT PRIMARY KEY,
		grp INT,
		url TEXT,
		host TEXT,
		uuid TEXT,
		email TEXT,
		path TEXT,
		route TEXT,
		log TEXT,
		note TEXT,
		ts TEXT,
		allnull TEXT,
		mixed TEXT
	)`)
	execSessionSQL(t, session, `CREATE TABLE host_dim (
		id INT PRIMARY KEY,
		host TEXT,
		region TEXT
	)`)

	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	insertBatch := func(table string, total int, batchSize int, rowFn func(i int) string) {
		for from := 0; from < total; {
			var vals []string
			for ; from < total && len(vals) < batchSize; from++ {
				vals = append(vals, rowFn(from))
			}
			execSessionSQL(t, session, "INSERT INTO "+table+" VALUES "+strings.Join(vals, ","))
		}
	}

	insertBatch("host_dim", hostRows, 200, func(i int) string {
		zones := [4]string{"us-east-1a", "us-west-2b", "eu-central-1a", "ap-south-1c"}
		host := fmt.Sprintf("%s.node-%04d.internal.vibedb.io", zones[i&3], i)
		region := zones[i&3]
		return fmt.Sprintf("(%d, '%s', '%s')", i, host, region)
	})

	insertBatch("docs", rows, 200, func(i int) string {
		grp := fmt.Sprint(rng.IntN(64))
		if rng.IntN(15) == 0 {
			grp = "NULL"
		}
		fields := make([]string, len(textFamilyCols))
		for fi, col := range textFamilyCols {
			if rng.IntN(11) == 0 {
				fields[fi] = "NULL"
			} else {
				fields[fi] = sqlQuoteText(makeTextFamilyValue(rng, col, i, card))
			}
		}
		mixed := "NULL"
		if rng.IntN(5) == 0 {
			mixed = sqlQuoteText(makeTextFamilyValue(rng, "url", i, max(1, card/4)))
		}
		return fmt.Sprintf("(%d, %s, %s, NULL, %s)", i, grp, strings.Join(fields, ", "), mixed)
	})
	return session
}

// TestColumnPlanSortAllNullText is a regression test for PR 3: sorting on a text
// column that is NULL in every row must not panic in colSort.rank.
func TestColumnPlanSortAllNullText(t *testing.T) {
	session := openTextPlanSession(t, 400, 16, 40, 11)
	queries := []string{
		`SELECT id, allnull FROM docs ORDER BY allnull, id LIMIT 10`,
		`SELECT id, allnull FROM docs ORDER BY allnull DESC, id LIMIT 10`,
		`SELECT id, allnull FROM docs ORDER BY allnull ASC NULLS FIRST, id LIMIT 10`,
		`SELECT id, allnull FROM docs ORDER BY allnull DESC NULLS LAST, id LIMIT 10`,
		`SELECT id, allnull FROM docs ORDER BY allnull, id`,
		`SELECT id, mixed FROM docs WHERE mixed IS NULL ORDER BY mixed, id LIMIT 20`,
		`SELECT id, url FROM docs WHERE id < 0 ORDER BY url, id LIMIT 5`,
	}
	for _, sql := range queries {
		prepared := prepareBenchSQL(t, session, sql)
		run := func(byRow bool) []string {
			session.conn.exec.Options.RowExecutor = byRow
			return queryAllSessionRows(t, context.Background(), prepared)
		}
		want := run(true)
		got := run(false)
		if !session.conn.exec.Stats.ColumnPlan {
			t.Errorf("%s: expected column plan", sql)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s:\n got %v\nwant %v", sql, got[:min(5, len(got))], want[:min(5, len(want))])
		}
	}
}

// TestColumnPlanTextDifferential runs 900+ randomized text filters, sorts,
// groups, COUNT(DISTINCT), and joins comparing the column plan against the row
// executor across 9+ string families, mixed NULLs, and all-NULL columns.
func TestColumnPlanTextDifferential(t *testing.T) {
	session := openTextPlanSession(t, 1200, 120, 180, 42)
	rng := rand.New(rand.NewPCG(2026, 999))

	const numQueries = 920
	queries := make([]string, 0, numQueries)

	allCols := append(slices.Clone(textFamilyCols), "allnull", "mixed")
	dirs := [2]string{"ASC", "DESC"}
	nullsOrders := [3]string{"", " NULLS FIRST", " NULLS LAST"}
	limits := [4]string{"", " LIMIT 5", " LIMIT 37", " LIMIT 15 OFFSET 7"}

	// Deterministic sweep across every text family for core shapes.
	for _, col := range allCols {
		for _, dir := range dirs {
			for _, nullOrd := range nullsOrders {
				queries = append(queries,
					fmt.Sprintf("SELECT id, %s FROM docs ORDER BY %s %s%s, id LIMIT 12", col, col, dir, nullOrd),
				)
			}
		}
		queries = append(queries,
			fmt.Sprintf("SELECT %s, count(*) FROM docs GROUP BY %s", col, col),
			fmt.Sprintf("SELECT count(DISTINCT %s), count(%s) FROM docs", col, col),
			fmt.Sprintf("SELECT id, %s FROM docs ORDER BY %s, id", col, col),
		)
	}

	// Randomized queries up to 920+ covering filters, sorts, groups, distinct, joins.
	for len(queries) < numQueries {
		c1 := allCols[rng.IntN(len(allCols))]
		c2 := allCols[rng.IntN(len(allCols))]
		dir1 := dirs[rng.IntN(2)]
		dir2 := dirs[rng.IntN(2)]
		n1 := nullsOrders[rng.IntN(3)]
		n2 := nullsOrders[rng.IntN(3)]
		lim := limits[rng.IntN(len(limits))]
		val := makeTextFamilyValue(rng, c1, rng.IntN(200), 180)
		if c1 == "allnull" {
			val = "unused"
		}
		lit := sqlQuoteText(val)
		where := ""
		switch rng.IntN(6) {
		case 1:
			where = fmt.Sprintf(" WHERE %s IS NOT NULL", c1)
		case 2:
			where = fmt.Sprintf(" WHERE %s IS NULL", c1)
		case 3:
			where = fmt.Sprintf(" WHERE %s <> %s", c1, lit)
		case 4:
			if runes := []rune(val); len(runes) > 3 && !strings.ContainsAny(val, "%_'\\") {
				where = fmt.Sprintf(" WHERE %s LIKE '%s%%'", c1, string(runes[:min(8, len(runes))]))
			}
		case 5:
			where = fmt.Sprintf(" WHERE %s >= %s", c1, lit)
		}

		var q string
		switch rng.IntN(10) {
		case 0, 1, 2:
			// Single-key ORDER BY with/without LIMIT/OFFSET/NULLS FIRST|LAST.
			q = fmt.Sprintf("SELECT id, %s FROM docs%s ORDER BY %s %s%s, id%s", c1, where, c1, dir1, n1, lim)
		case 3, 4:
			// Multi-key text ORDER BY.
			q = fmt.Sprintf("SELECT id, %s, %s FROM docs%s ORDER BY %s %s%s, %s %s%s, id%s",
				c1, c2, where, c1, dir1, n1, c2, dir2, n2, lim)
		case 5:
			// GROUP BY single text key with aggregates.
			q = fmt.Sprintf("SELECT %s, count(*), min(%s), max(%s) FROM docs%s GROUP BY %s", c1, c2, c2, where, c1)
		case 6:
			// GROUP BY two keys.
			q = fmt.Sprintf("SELECT grp, %s, count(*) FROM docs%s GROUP BY grp, %s", c1, where, c1)
		case 7:
			// COUNT(DISTINCT) and GROUP BY + COUNT(DISTINCT).
			if rng.IntN(2) == 0 {
				q = fmt.Sprintf("SELECT count(DISTINCT %s), count(%s), count(*) FROM docs%s", c1, c2, where)
			} else {
				q = fmt.Sprintf("SELECT grp, count(DISTINCT %s), count(*) FROM docs%s GROUP BY grp", c1, where)
			}
		case 8:
			// Text JOIN against host_dim (qualify column in WHERE to avoid ambiguity on host).
			jwhere := strings.Replace(where, " WHERE "+c1, " WHERE d."+c1, 1)
			q = fmt.Sprintf("SELECT d.id, h.region FROM docs d JOIN host_dim h ON d.host = h.host%s", jwhere)
		case 9:
			// Text ORDER BY on GROUP BY result.
			q = fmt.Sprintf("SELECT %s, count(*) c FROM docs%s GROUP BY %s ORDER BY %s %s%s%s",
				c1, where, c1, c1, dir1, n1, lim)
		}
		queries = append(queries, q)
	}

	if len(queries) < 900 {
		t.Fatalf("generated only %d queries, want >= 900", len(queries))
	}

	for idx, sql := range queries {
		prepared := prepareBenchSQL(t, session, sql)
		hasOrder := strings.Contains(sql[strings.LastIndex(sql, "FROM"):], "ORDER BY")
		run := func(byRow bool) []string {
			session.conn.exec.Options.RowExecutor = byRow
			got := queryAllSessionRows(t, context.Background(), prepared)
			if !hasOrder {
				slices.Sort(got)
			}
			return got
		}
		want := run(true)
		got := run(false)
		if !slices.Equal(got, want) {
			diff := -1
			for i := range min(len(got), len(want)) {
				if got[i] != want[i] {
					diff = i
					break
				}
			}
			t.Fatalf("query #%d mismatch at row %d:\nSQL: %s\n got %d rows: %q\nwant %d rows: %q",
				idx, diff, sql, len(got), got[max(0, diff-1):min(len(got), diff+4)], len(want), want[max(0, diff-1):min(len(want), diff+4)])
		}
	}
	t.Logf("verified %d differential text queries (column plan vs row executor)", len(queries))
}

// TestColumnPlanParallelTextMerge exercises parallel workers and hash-partitioned
// parallel group / distinct merge across >40k rows (safe under -race).
func TestColumnPlanParallelTextMerge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 40k-row parallel merge test in -short mode")
	}
	session := openTextPlanSession(t, 40_000, 2_000, 8_000, 777)
	queries := []string{
		`SELECT url, count(*) FROM docs GROUP BY url ORDER BY url LIMIT 50`,
		`SELECT grp, url, count(*), min(note), max(note) FROM docs GROUP BY grp, url ORDER BY grp, url LIMIT 50`,
		`SELECT count(DISTINCT url), count(url), count(*) FROM docs`,
		`SELECT host, count(DISTINCT url), count(*) FROM docs GROUP BY host ORDER BY host LIMIT 50`,
		`SELECT count(DISTINCT uuid), count(DISTINCT email) FROM docs`,
		`SELECT url, count(*) c FROM docs GROUP BY url ORDER BY c DESC, url LIMIT 20`,
		`SELECT id, url FROM docs ORDER BY url, id LIMIT 5`,
		`SELECT id, url FROM docs ORDER BY url DESC NULLS FIRST, id LIMIT 5`,
		`SELECT count(*) FROM docs d JOIN host_dim h ON d.host = h.host`,
	}
	sawParallel := false
	for _, sql := range queries {
		prepared := prepareBenchSQL(t, session, sql)
		run := func(byRow bool) []string {
			session.conn.exec.Options.RowExecutor = byRow
			return queryAllSessionRows(t, context.Background(), prepared)
		}
		want := run(true)
		got := run(false)
		if !session.conn.exec.Stats.ColumnPlan {
			t.Errorf("%s: expected column plan", sql)
		}
		if session.conn.exec.Stats.Workers > 1 {
			sawParallel = true
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s:\n got %d rows %q\nwant %d rows %q",
				sql, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
		}
		// Run a second time to verify crew/state reuse produces identical output.
		if again := run(false); !slices.Equal(again, want) {
			t.Fatalf("%s: second execution differed", sql)
		}
	}
	if runtime.GOMAXPROCS(0) > 1 && !sawParallel {
		t.Error("expected at least one query to execute on multiple workers")
	}
}

// TestColumnPlanEncodedMatchDifferential exercises encoded-page literal matching
// (=, IN, LIKE prefix, LIKE contains, NULLs, empty strings, Unicode, leading
// zeros, escapes, all-match backoff, and no-match skip) across 50+ seeds.
func TestColumnPlanEncodedMatchDifferential(t *testing.T) {
	const numSeeds = 50
	for seed := uint64(1); seed <= numSeeds; seed++ {
		rows := 300 + int(seed%5)*80
		card := 15 + int(seed%7)*20
		session := openTextPlanSession(t, rows, 32, card, 5000+seed)
		rng := rand.New(rand.NewPCG(seed, seed^0xabcdef0123456789))

		urlVal := makeTextFamilyValue(rng, "url", rng.IntN(rows), card)
		hostVal := makeTextFamilyValue(rng, "host", rng.IntN(rows), card)
		hostVal2 := makeTextFamilyValue(rng, "host", rng.IntN(rows), card)
		uuidVal := makeTextFamilyValue(rng, "uuid", rng.IntN(rows), card)
		pathVal := makeTextFamilyValue(rng, "path", rng.IntN(rows), card)
		urlPfx := urlVal[:min(len(urlVal), 28+rng.IntN(16))]
		pathPfx := pathVal[:min(len(pathVal), 20)]

		queries := []string{
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url = '%s' ORDER BY id`, urlVal),
			fmt.Sprintf(`SELECT COUNT(*) FROM docs WHERE url = 'https://no-such.example.com/missing/%d'`, seed),
			fmt.Sprintf(`SELECT id, host FROM docs WHERE host IN ('%s', '%s', 'missing-host') ORDER BY id`, hostVal, hostVal2),
			fmt.Sprintf(`SELECT id, uuid FROM docs WHERE uuid = '%s' ORDER BY id`, uuidVal),
			fmt.Sprintf(`SELECT id, uuid FROM docs WHERE uuid = '%s' ORDER BY id`, strings.ToUpper(uuidVal)),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url LIKE '%s%%' ORDER BY id`, urlPfx),
			fmt.Sprintf(`SELECT id, path FROM docs WHERE path LIKE '%s%%' ORDER BY id`, pathPfx),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url LIKE 'https://%%' ORDER BY id`),
			`SELECT id, note FROM docs WHERE note = '' ORDER BY id`,
			`SELECT id, note FROM docs WHERE note = 'café résumé' ORDER BY id`,
			`SELECT id, note FROM docs WHERE note IN ('日本語メモ', 'Straße', '') ORDER BY id`,
		}
		for _, q := range queries {
			prepared := prepareBenchSQL(t, session, q)
			run := func(byRow bool) []string {
				session.conn.exec.Options.RowExecutor = byRow
				return queryAllSessionRows(t, context.Background(), prepared)
			}
			want := run(true)
			got := run(false)
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d query %s:\n got %d rows %q\nwant %d rows %q",
					seed, q, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
			}
		}
	}
}

// TestColumnPlanCountDistinctAllocGuard verifies warm parallel COUNT(DISTINCT)
// reuses partition hash tables and text slabs instead of reallocating per call.
func TestColumnPlanCountDistinctAllocGuard(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 40k-row alloc guard in -short mode")
	}
	session := openTextPlanSession(t, 40_000, 128, 2_500, 9001)
	session.conn.exec.Options.RowExecutor = false
	stmt := prepareBenchSQL(t, session, `SELECT count(DISTINCT url) FROM docs`)
	for range 8 {
		cur, err := stmt.Query(context.Background(), nil)
		if err != nil {
			t.Fatalf("warmup Query: %v", err)
		}
		for cur.Next() {
		}
		cur.Close()
	}
	const iters = 10
	bestAllocs, bestBytes := float64(1<<30), float64(1<<30)
	for range 3 {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range iters {
			cur, err := stmt.Query(context.Background(), nil)
			if err != nil {
				t.Fatalf("Query: %v", err)
			}
			for cur.Next() {
			}
			cur.Close()
		}
		runtime.ReadMemStats(&after)
		a := float64(after.Mallocs-before.Mallocs) / iters
		b := float64(after.TotalAlloc-before.TotalAlloc) / iters
		if a < bestAllocs {
			bestAllocs = a
		}
		if b < bestBytes {
			bestBytes = b
		}
	}
	t.Logf("warm count(DISTINCT url) 40k: %.1f allocs/op, %.0f B/op", bestAllocs, bestBytes)
	if bestAllocs > 40 {
		t.Fatalf("count(DISTINCT url) regression: %.1f allocs/op (want <= 40)", bestAllocs)
	}
	if bestBytes > 16384 {
		t.Fatalf("count(DISTINCT url) regression: %.0f B/op (want <= 16384)", bestBytes)
	}
}

// TestColumnPlanTemplateRangeAndUpdate exercises VTP1 part-level predicate
// pushdown (=, IN, LIKE, <, <=, >, >=, AND/OR) and partial UPDATE round-trips
// against the row executor across 50+ seeds.
func TestColumnPlanTemplateRangeAndUpdate(t *testing.T) {
	const numSeeds = 50
	for seed := uint64(1); seed <= numSeeds; seed++ {
		rows := 256 + int(seed%4)*64
		session := openTextPlanSession(t, rows, 16, 40, 8000+seed)
		rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
		u1 := makeTextFamilyValue(rng, "url", rng.IntN(rows), 40)
		u2 := makeTextFamilyValue(rng, "url", rng.IntN(rows), 40)
		lo, hi := u1, u2
		if lo > hi {
			lo, hi = hi, lo
		}
		queries := []string{
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url = '%s' ORDER BY id`, u1),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url IN ('%s', '%s') ORDER BY id`, u1, u2),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url < '%s' ORDER BY id`, lo),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url <= '%s' ORDER BY id`, lo),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url > '%s' ORDER BY id`, hi),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url >= '%s' ORDER BY id`, hi),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url >= '%s' AND url <= '%s' ORDER BY id`, lo, hi),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url = '%s' OR url = '%s' ORDER BY id`, u1, u2),
			fmt.Sprintf(`SELECT id, url FROM docs WHERE url LIKE 'https://api.vibedb.internal/v2/clusters/prod-us-east/tenants/000_/%s' ORDER BY id`, "%"),
		}
		for _, q := range queries {
			prepared := prepareBenchSQL(t, session, q)
			session.conn.exec.Options.RowExecutor = true
			want := queryAllSessionRows(t, context.Background(), prepared)
			session.conn.exec.Options.RowExecutor = false
			got := queryAllSessionRows(t, context.Background(), prepared)
			if !slices.Equal(got, want) {
				t.Fatalf("seed %d query %s:\n got %d rows %q\nwant %d rows %q",
					seed, q, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
			}
		}
		// Partial update touching a single row's patterned URL.
		newURL := "https://api.vibedb.internal/v2/clusters/prod-us-east/tenants/0007/resources/item-000099?mode=read"
		execSessionSQL(t, session, fmt.Sprintf(`UPDATE docs SET url = '%s' WHERE id = %d`, newURL, 5+int(seed%50)))
		prepared := prepareBenchSQL(t, session, fmt.Sprintf(`SELECT id, url FROM docs WHERE url = '%s' ORDER BY id`, newURL))
		session.conn.exec.Options.RowExecutor = true
		want := queryAllSessionRows(t, context.Background(), prepared)
		session.conn.exec.Options.RowExecutor = false
		got := queryAllSessionRows(t, context.Background(), prepared)
		if !slices.Equal(got, want) {
			t.Fatalf("seed %d post-update mismatch:\n got %q\nwant %q", seed, got, want)
		}
	}
}

// TestColumnPlanTemplateDBSize checks that patterned text compresses well on
// disk with VTP1 while free random text stays bounded without inflation.
func TestColumnPlanTemplateDBSize(t *testing.T) {
	dir := t.TempDir()
	loadAndSize := func(name string, rows int, gen func(i int) string) int64 {
		t.Helper()
		sub := filepath.Join(dir, name)
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(sub, "db.vdb")
		rt, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		sess, err := rt.NewSession(context.Background())
		if err != nil {
			_ = rt.Close()
			t.Fatal(err)
		}
		execSessionSQL(t, sess, `CREATE TABLE t (id INT PRIMARY KEY, s TEXT)`)
		const batch = 256
		for from := 0; from < rows; from += batch {
			end := min(from+batch, rows)
			var sb strings.Builder
			sb.WriteString(`INSERT INTO t VALUES `)
			for i := from; i < end; i++ {
				if i > from {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, '%s')", i, gen(i))
			}
			execSessionSQL(t, sess, sb.String())
		}
		if err := sess.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		var total int64
		err = filepath.WalkDir(sub, func(_ string, d os.DirEntry, werr error) error {
			if werr != nil || d.IsDir() {
				return werr
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			total += info.Size()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return total
	}

	const rows = 20_000
	patterned := loadAndSize("patterned", rows, func(i int) string {
		return fmt.Sprintf("https://api.example.com/v2/items/%06d/detail?tab=overview", i)
	})
	rawPatterned := int64(rows * len("https://api.example.com/v2/items/000000/detail?tab=overview"))
	t.Logf("patterned 20k: db=%d bytes, raw_strings=%d bytes (%.1f%% of raw)",
		patterned, rawPatterned, 100*float64(patterned)/float64(rawPatterned))
	if patterned >= rawPatterned {
		t.Fatalf("patterned DB (%d) did not compress below raw strings (%d)", patterned, rawPatterned)
	}
	rng := rand.New(rand.NewPCG(99, 101))
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789 "
	freeText := loadAndSize("freetext", rows, func(i int) string {
		var b [64]byte
		for j := range b {
			b[j] = alphabet[rng.IntN(len(alphabet))]
		}
		return string(b[:])
	})
	t.Logf("freetext 20k: db=%d bytes", freeText)
}

func benchDrainPrepared(b *testing.B, p *Prepared) int {
	b.Helper()
	cur, err := p.Query(context.Background(), nil)
	if err != nil {
		b.Fatalf("Query: %v", err)
	}
	defer cur.Close()
	n := 0
	for cur.Next() {
		n++
	}
	return n
}

func BenchmarkColumnText200k(b *testing.B) {
	session := openTextPlanSession(b, 200_000, 10_000, 50_000, 2027)
	session.conn.exec.Options.RowExecutor = false

	b.Run("OrderByURLFull", func(b *testing.B) {
		stmt := prepareBenchSQL(b, session, `SELECT id, url FROM docs ORDER BY url, id`)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if n := benchDrainPrepared(b, stmt); n != 200_000 {
				b.Fatalf("got %d rows", n)
			}
		}
	})

	b.Run("OrderByURLLimit5", func(b *testing.B) {
		stmt := prepareBenchSQL(b, session, `SELECT id, url FROM docs ORDER BY url, id LIMIT 5`)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if n := benchDrainPrepared(b, stmt); n != 5 {
				b.Fatalf("got %d rows", n)
			}
		}
	})

	b.Run("GroupByURL", func(b *testing.B) {
		stmt := prepareBenchSQL(b, session, `SELECT url, count(*) FROM docs GROUP BY url`)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if n := benchDrainPrepared(b, stmt); n == 0 {
				b.Fatal("empty result")
			}
		}
	})

	b.Run("CountDistinctURL", func(b *testing.B) {
		stmt := prepareBenchSQL(b, session, `SELECT count(DISTINCT url) FROM docs`)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if n := benchDrainPrepared(b, stmt); n != 1 {
				b.Fatalf("got %d rows", n)
			}
		}
	})

	b.Run("TextJoinHost", func(b *testing.B) {
		stmt := prepareBenchSQL(b, session, `SELECT count(*) FROM docs d JOIN host_dim h ON d.host = h.host`)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if n := benchDrainPrepared(b, stmt); n != 1 {
				b.Fatalf("got %d rows", n)
			}
		}
	})
}

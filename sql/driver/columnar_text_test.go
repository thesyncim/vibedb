package driver_test

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func openPairedTextDBs(t *testing.T, createBody string) (docDB, colDB *sql.DB) {
	t.Helper()
	dir := t.TempDir()
	var err error
	docDB, err = sql.Open("vibedb", filepath.Join(dir, "doc.vdb"))
	if err != nil {
		t.Fatalf("open doc: %v", err)
	}
	colDB, err = sql.Open("vibedb", filepath.Join(dir, "col.vdb"))
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	t.Cleanup(func() {
		_ = docDB.Close()
		_ = colDB.Close()
	})
	if _, err := docDB.Exec(createBody); err != nil {
		t.Fatalf("create doc table: %v", err)
	}
	if _, err := colDB.Exec(createBody + " USING columnar"); err != nil {
		t.Fatalf("create col table: %v", err)
	}
	return docDB, colDB
}

func queryRowsCanonical(t *testing.T, db *sql.DB, q string) []string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query %q: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns %q: %v", q, err)
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	var out []string
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan %q: %v", q, err)
		}
		var sb strings.Builder
		for i, v := range vals {
			if i > 0 {
				sb.WriteByte('|')
			}
			if v == nil {
				sb.WriteString("<NULL>")
			} else if b, ok := v.([]byte); ok {
				fmt.Fprintf(&sb, "s:%q", string(b))
			} else if s, ok := v.(string); ok {
				fmt.Fprintf(&sb, "s:%q", s)
			} else {
				fmt.Fprintf(&sb, "%v", v)
			}
		}
		out = append(out, sb.String())
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", q, err)
	}
	return out
}

func assertQueriesEqual(t *testing.T, docDB, colDB *sql.DB, q string, ordered bool) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic for query %s: %v", q, r)
		}
	}()
	gotDoc := queryRowsCanonical(t, docDB, q)
	gotCol := queryRowsCanonical(t, colDB, q)
	if !ordered {
		slices.Sort(gotDoc)
		slices.Sort(gotCol)
	}
	if !slices.Equal(gotDoc, gotCol) {
		t.Fatalf("mismatch for %s\ndoc (%d rows): %v\ncol (%d rows): %v",
			q, len(gotDoc), sampleRows(gotDoc), len(gotCol), sampleRows(gotCol))
	}
}

func sampleRows(rows []string) []string {
	if len(rows) > 8 {
		return rows[:8]
	}
	return rows
}

func TestColumnarUppercaseUUIDCaseSensitivity(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE uuids (
			id BIGINT PRIMARY KEY,
			u TEXT,
			grp TEXT
		)
	`)

	const (
		lower = "550e8400-e29b-41d4-a716-446655440000"
		upper = "550E8400-E29B-41D4-A716-446655440000"
		mixed = "550e8400-E29B-41d4-A716-446655440000"
		other = "660e8400-e29b-41d4-a716-446655440000"
	)
	var sb strings.Builder
	sb.WriteString(`INSERT INTO uuids (id, u, grp) VALUES `)
	for id := 1; id <= 1200; id++ {
		if id > 1 {
			sb.WriteByte(',')
		}
		var u string
		switch id % 6 {
		case 0:
			u = "NULL"
		case 1:
			u = `'` + lower + `'`
		case 2:
			u = `'` + upper + `'`
		case 3:
			u = `'` + mixed + `'`
		case 4:
			u = `'` + other + `'`
		default:
			u = fmt.Sprintf(`'%08x-e29b-41d4-a716-446655440000'`, id)
		}
		fmt.Fprintf(&sb, "(%d, %s, 'g%d')", id, u, id%3)
	}
	stmt := sb.String()
	for _, db := range []*sql.DB{docDB, colDB} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u = '%s'`, lower), false},
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u = '%s'`, upper), false},
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u = '%s'`, mixed), false},
		{fmt.Sprintf(`SELECT id, u FROM uuids WHERE u = '%s' ORDER BY id`, upper), true},
		{fmt.Sprintf(`SELECT id, u FROM uuids WHERE u = '%s' ORDER BY id`, lower), true},
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u != '%s'`, lower), false},
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u < '%s'`, lower), false},
		{fmt.Sprintf(`SELECT COUNT(*) FROM uuids WHERE u > '%s'`, upper), false},
		{fmt.Sprintf(`SELECT id, u FROM uuids WHERE u IN ('%s', '%s') ORDER BY id`, upper, other), true},
		{`SELECT id, u FROM uuids ORDER BY u, id LIMIT 30`, true},
		{`SELECT u, COUNT(*) FROM uuids GROUP BY u ORDER BY u`, true},
	}
	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}
}

func TestColumnarTextPrintAndFilteredFallback(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE events (
			id BIGINT PRIMARY KEY,
			url TEXT,
			tag TEXT,
			host TEXT
		)
	`)
	var sb strings.Builder
	sb.WriteString(`INSERT INTO events (id, url, tag, host) VALUES `)
	for id := 1; id <= 1500; id++ {
		if id > 1 {
			sb.WriteByte(',')
		}
		var urlSQL, tagSQL, hostSQL string
		switch {
		case id%17 == 0:
			urlSQL = "NULL"
		case id%13 == 0:
			urlSQL = "''"
		default:
			urlSQL = fmt.Sprintf(`'https://api.example.com/v2/items/%04d/detail'`, id%100)
		}
		switch {
		case id%19 == 0:
			tagSQL = "NULL"
		case id%7 == 0:
			tagSQL = "''"
		default:
			tagSQL = fmt.Sprintf(`'tag-%d'`, id%25)
		}
		if id%11 == 0 {
			hostSQL = "NULL"
		} else {
			hostSQL = fmt.Sprintf(`'h-%02d.ex'`, id%10)
		}
		fmt.Fprintf(&sb, "(%d, %s, %s, %s)", id, urlSQL, tagSQL, hostSQL)
	}
	for _, db := range []*sql.DB{docDB, colDB} {
		if _, err := db.Exec(sb.String()); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		{`SELECT COUNT(*) FROM events WHERE url = ''`, false},
		{`SELECT id, url FROM events WHERE url = '' ORDER BY id`, true},
		{`SELECT COUNT(*) FROM events WHERE url = 'https://api.example.com/v2/items/0042/detail'`, false},
		{`SELECT id, url, tag FROM events WHERE url = 'https://api.example.com/v2/items/0042/detail' ORDER BY id`, true},
		{`SELECT id, tag FROM events WHERE tag = 'tag-7'`, false},
		{`SELECT id, tag FROM events WHERE tag = 'tag-7' LIMIT 5`, false},
		{`SELECT id, url, host FROM events WHERE host = 'h-03.ex' ORDER BY id`, true},
		{`SELECT id, url, host FROM events WHERE host = 'h-03.ex' OR url = '' ORDER BY id`, true},
		{`SELECT id, url, host FROM events WHERE url LIKE '%/0012/%' AND host IS NOT NULL ORDER BY id`, true},
		{`SELECT id, url, host FROM events WHERE tag IS NULL ORDER BY id`, true},
		{`SELECT id, tag FROM events WHERE tag = '' ORDER BY id LIMIT 10`, true},
	}
	for _, tc := range queries {
		// Run twice so warm cached strPrints path is exercised as well.
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered && strings.Contains(tc.q, "ORDER BY"))
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered && strings.Contains(tc.q, "ORDER BY"))
	}
}

func TestColumnarTextDifferential(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE docs (
			id BIGINT PRIMARY KEY,
			url TEXT,
			host TEXT,
			uuid TEXT,
			email TEXT,
			path TEXT,
			route TEXT,
			log TEXT,
			note TEXT,
			ts TEXT
		)
	`)

	const totalRows = 2048
	hosts := []string{
		"api-01.prod.example.com",
		"api-02.prod.example.com",
		"cdn-01.edge.example.net",
		"web-01.internal.org",
		"auth.example.io",
		"API-01.PROD.EXAMPLE.COM",
		"",
	}
	routes := []string{
		"/v1/users",
		"/v1/users/:id",
		"/v2/items/search",
		"/health",
		"/api/orders",
		"/api/orders/:id/cancel",
		"",
	}
	notes := []string{
		"ok",
		"retry_needed",
		"timeout",
		"50% load",
		"cache_miss",
		"OK",
		"short",
		"",
	}
	times := []string{
		"2026-01-01T00:00:00Z",
		"2026-01-01T01:15:30Z",
		"2026-01-02T12:00:00.500000Z",
		"2026-06-15 08:30:00+02:00",
		"2026-12-31T23:59:59Z",
	}

	var urls, uuids, emails, paths, logs []string
	rng := rand.New(rand.NewSource(20270101))
	const chunk = 256
	for start := 1; start <= totalRows; start += chunk {
		end := min(start+chunk-1, totalRows)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO docs (id, url, host, uuid, email, path, route, log, note, ts) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			url := fmt.Sprintf("https://%s%s?q=%d", hosts[id%5], routes[id%6], id%40)
			if len(urls) < 32 {
				urls = append(urls, url)
			}
			u := fmt.Sprintf("%08x-e29b-41d4-a716-%012x", id%12+1, (id%12+1)*100)
			if id%5 == 0 {
				u = strings.ToUpper(u)
			}
			if len(uuids) < 24 {
				uuids = append(uuids, u)
			}
			email := fmt.Sprintf("user%d@example.com", id%30)
			if len(emails) < 24 {
				emails = append(emails, email)
			}
			p := fmt.Sprintf("/var/log/svc-%d/app-%d.log", id%8, id%20)
			if len(paths) < 24 {
				paths = append(paths, p)
			}
			logLine := fmt.Sprintf("level=%s msg=req_%d ms=%d", []string{"INFO", "WARN", "ERROR"}[id%3], id%15, id%9)
			if len(logs) < 24 {
				logs = append(logs, logLine)
			}
			nullable := func(val string, nullMod int) string {
				if id%nullMod == 0 {
					return "NULL"
				}
				return `'` + strings.ReplaceAll(val, "'", "''") + `'`
			}
			fmt.Fprintf(&sb, "(%d,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
				id,
				nullable(url, 17),
				nullable(hosts[rng.Intn(len(hosts))], 19),
				nullable(u, 23),
				nullable(email, 29),
				nullable(p, 31),
				nullable(routes[rng.Intn(len(routes))], 13),
				nullable(logLine, 37),
				nullable(notes[rng.Intn(len(notes))], 11),
				nullable(times[rng.Intn(len(times))], 41),
			)
		}
		stmt := sb.String()
		if _, err := docDB.Exec(stmt); err != nil {
			t.Fatalf("doc insert %d..%d: %v", start, end, err)
		}
		if _, err := colDB.Exec(stmt); err != nil {
			t.Fatalf("col insert %d..%d: %v", start, end, err)
		}
	}

	colNames := []string{"url", "host", "uuid", "email", "path", "route", "log", "note", "ts"}
	poolByCol := map[string][]string{
		"url":   urls,
		"host":  hosts,
		"uuid":  uuids,
		"email": emails,
		"path":  paths,
		"route": routes,
		"log":   logs,
		"note":  notes,
		"ts":    times,
	}
	ops := []string{"=", "!=", "<", "<=", ">", ">="}
	likePatterns := []string{
		"https://api%",
		"%/v2/%",
		"%ERROR%",
		"%example.com",
		"user1%",
		"%/orders%",
		"OK%",
		"2026-01%",
		"%app-1.log",
		"",
		"%",
	}

	const numSeeds = 50
	const queriesPerSeed = 20 // 1000 random queries total (> 900 required)
	queryCount := 0
	for seed := int64(1); seed <= numSeeds; seed++ {
		r := rand.New(rand.NewSource(seed * 9973))
		makePred := func() string {
			col := colNames[r.Intn(len(colNames))]
			vals := poolByCol[col]
			pick := func() string {
				return `'` + strings.ReplaceAll(vals[r.Intn(len(vals))], "'", "''") + `'`
			}
			switch r.Intn(8) {
			case 0, 1:
				return fmt.Sprintf("%s %s %s", col, ops[r.Intn(len(ops))], pick())
			case 2:
				k := 1 + r.Intn(4)
				parts := make([]string, k)
				for i := range k {
					parts[i] = pick()
				}
				return fmt.Sprintf("%s IN (%s)", col, strings.Join(parts, ", "))
			case 3:
				pat := likePatterns[r.Intn(len(likePatterns))]
				return fmt.Sprintf("%s LIKE '%s'", col, pat)
			case 4:
				pat := likePatterns[r.Intn(len(likePatterns))]
				return fmt.Sprintf("%s NOT LIKE '%s'", col, pat)
			case 5:
				return fmt.Sprintf("%s IS NULL", col)
			case 6:
				return fmt.Sprintf("%s IS NOT NULL", col)
			default:
				return fmt.Sprintf("%s = %s", col, pick())
			}
		}

		for qi := range queriesPerSeed {
			var where string
			switch r.Intn(4) {
			case 0:
				where = makePred()
			case 1:
				where = "(" + makePred() + " AND " + makePred() + ")"
			case 2:
				where = "(" + makePred() + " OR " + makePred() + ")"
			default:
				where = "(" + makePred() + " AND (" + makePred() + " OR " + makePred() + "))"
			}

			projCol := colNames[r.Intn(len(colNames))]
			var q string
			ordered := false
			switch qi % 5 {
			case 0:
				q = fmt.Sprintf("SELECT COUNT(*) FROM docs WHERE %s", where)
			case 1:
				q = fmt.Sprintf("SELECT id, %s FROM docs WHERE %s ORDER BY id LIMIT %d", projCol, where, 1+r.Intn(40))
				ordered = true
			case 2:
				q = fmt.Sprintf("SELECT id, %s FROM docs WHERE %s ORDER BY %s, id LIMIT %d", projCol, where, projCol, 1+r.Intn(25))
				ordered = true
			case 3:
				q = fmt.Sprintf("SELECT id, %s FROM docs WHERE %s ORDER BY id", projCol, where)
				ordered = true
			default:
				q = fmt.Sprintf("SELECT id, %s FROM docs WHERE %s", projCol, where)
			}
			assertQueriesEqual(t, docDB, colDB, q, ordered)
			queryCount++
		}
	}
	t.Logf("verified %d differential text queries across %d seeds", queryCount, numSeeds)
}

func TestColumnarFullOrderMinMaxDistinctJoin(t *testing.T) {
	docDB, colDB := openPairedTextDBs(t, `
		CREATE TABLE items_colplan (
			id BIGINT PRIMARY KEY,
			url TEXT,
			host TEXT,
			sku TEXT,
			amt BIGINT
		)
	`)
	for _, pair := range []struct {
		db   *sql.DB
		opts string
	}{{docDB, ""}, {colDB, " USING columnar"}} {
		if _, err := pair.db.Exec(`CREATE TABLE host_dim (id BIGINT PRIMARY KEY, host TEXT, label TEXT)` + pair.opts); err != nil {
			t.Fatalf("create host_dim: %v", err)
		}
		if _, err := pair.db.Exec(`CREATE TABLE all_null_txt (id BIGINT PRIMARY KEY, txt TEXT)` + pair.opts); err != nil {
			t.Fatalf("create all_null_txt: %v", err)
		}
	}

	hosts := []string{
		"alpha.example.com",
		"beta.example.net",
		"gamma.example.org",
		"ALPHA.EXAMPLE.COM",
		"delta.edge.io",
		"",
	}
	var dimSB strings.Builder
	dimSB.WriteString(`INSERT INTO host_dim (id, host, label) VALUES `)
	for i := 0; i < 12; i++ {
		if i > 0 {
			dimSB.WriteByte(',')
		}
		var h string
		switch i {
		case 0:
			h = "NULL"
		case 1:
			h = "'alpha.example.com'"
		case 2:
			h = "'alpha.example.com'" // duplicate key for multi-match
		case 3:
			h = "'unmatched.example.invalid'"
		default:
			h = `'` + hosts[i%len(hosts)] + `'`
		}
		fmt.Fprintf(&dimSB, "(%d, %s, 'lbl-%d')", i, h, i)
	}
	for _, db := range []*sql.DB{docDB, colDB} {
		if _, err := db.Exec(dimSB.String()); err != nil {
			t.Fatalf("insert host_dim: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO all_null_txt (id, txt) VALUES (1, NULL), (2, NULL), (3, NULL)`); err != nil {
			t.Fatalf("insert all_null_txt: %v", err)
		}
	}

	const totalRows = 3000
	const chunk = 300
	for start := 1; start <= totalRows; start += chunk {
		end := min(start+chunk-1, totalRows)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO items_colplan (id, url, host, sku, amt) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			var urlSQL, hostSQL, skuSQL string
			switch {
			case id%17 == 0:
				urlSQL = "NULL"
			case id%13 == 0:
				urlSQL = "''"
			default:
				urlSQL = fmt.Sprintf(`'https://%s/v%d/item/%04d'`, hosts[id%len(hosts)], id%3, id%150)
			}
			switch {
			case id%19 == 0:
				hostSQL = "NULL"
			case id%23 == 0:
				hostSQL = "'only-fact.example.invalid'"
			default:
				hostSQL = `'` + hosts[id%len(hosts)] + `'`
			}
			switch {
			case id%11 == 0:
				skuSQL = "NULL"
			case id%7 == 0:
				skuSQL = "''"
			default:
				skuSQL = fmt.Sprintf(`'SKU-%04d'`, id%200)
			}
			fmt.Fprintf(&sb, "(%d, %s, %s, %s, %d)", id, urlSQL, hostSQL, skuSQL, int64(id%100)*5)
		}
		stmt := sb.String()
		if _, err := docDB.Exec(stmt); err != nil {
			t.Fatalf("doc insert: %v", err)
		}
		if _, err := colDB.Exec(stmt); err != nil {
			t.Fatalf("col insert: %v", err)
		}
	}

	queries := []struct {
		q       string
		ordered bool
	}{
		// Full ORDER BY (unbounded, ASC/DESC, NULLS FIRST/LAST, multi-key, filtered, with LIMIT).
		{`SELECT id, url FROM items_colplan ORDER BY url ASC, id ASC`, true},
		{`SELECT id, url FROM items_colplan ORDER BY url DESC, id ASC`, true},
		{`SELECT id, url FROM items_colplan ORDER BY url ASC NULLS FIRST, id ASC`, true},
		{`SELECT id, url FROM items_colplan ORDER BY url DESC NULLS LAST, id ASC`, true},
		{`SELECT id, host, sku FROM items_colplan ORDER BY host ASC, sku DESC, id ASC`, true},
		{`SELECT id, url, amt FROM items_colplan WHERE amt >= 250 ORDER BY url ASC, id DESC`, true},
		{`SELECT id, url FROM items_colplan WHERE host = 'alpha.example.com' ORDER BY url DESC, id ASC`, true},
		{`SELECT id, url FROM items_colplan ORDER BY url ASC, id ASC LIMIT 25`, true},
		// MIN / MAX / COUNT(DISTINCT) text.
		{`SELECT MIN(url), MAX(url), COUNT(DISTINCT url) FROM items_colplan`, false},
		{`SELECT MIN(sku), MAX(sku), COUNT(DISTINCT sku), COUNT(*) FROM items_colplan`, false},
		{`SELECT MIN(url), MAX(url), SUM(amt), COUNT(*) FROM items_colplan WHERE host = 'beta.example.net'`, false},
		{`SELECT MIN(url), MAX(url), COUNT(DISTINCT url) FROM items_colplan WHERE id < 0`, false},
		{`SELECT MIN(txt), MAX(txt), COUNT(DISTINCT txt) FROM all_null_txt`, false},
		{`SELECT MIN(host), MAX(host), COUNT(DISTINCT host) FROM items_colplan WHERE host IS NOT NULL`, false},
		// Text JOIN (with NULLs, unmatched rows, multi-match).
		{`SELECT COUNT(*) FROM items_colplan i JOIN host_dim d ON i.host = d.host`, false},
		{`SELECT d.host, COUNT(*) FROM items_colplan i JOIN host_dim d ON i.host = d.host GROUP BY d.host ORDER BY d.host`, true},
		{`SELECT COUNT(*) FROM items_colplan i JOIN host_dim d ON i.host = d.host WHERE d.host = 'alpha.example.com'`, false},
		{`SELECT COUNT(*) FROM items_colplan i JOIN host_dim d ON i.host = d.host WHERE d.host = ''`, false},
		{`SELECT COUNT(*) FROM items_colplan i JOIN host_dim d ON i.host = d.host WHERE d.host = 'no-match'`, false},
		// Standalone COUNT(DISTINCT text) fast path and edge cases.
		{`SELECT COUNT(DISTINCT url) FROM items_colplan`, false},
		{`SELECT COUNT(DISTINCT url) AS distinct_urls FROM items_colplan`, false},
		{`SELECT COUNT(DISTINCT url) FROM items_colplan WHERE host = 'alpha.example.com'`, false},
		{`SELECT COUNT(DISTINCT url) FROM items_colplan WHERE id < 0`, false},
		{`SELECT COUNT(DISTINCT txt) FROM all_null_txt`, false},
		{`SELECT COUNT(DISTINCT url) FROM items_colplan LIMIT 1`, false},
		{`SELECT COUNT(DISTINCT url) FROM items_colplan LIMIT 0`, false},
		{`SELECT COUNT(DISTINCT url) FROM items_colplan OFFSET 1`, false},
		{`SELECT COUNT(DISTINCT id) FROM items_colplan`, false},
	}
	for _, tc := range queries {
		assertQueriesEqual(t, docDB, colDB, tc.q, tc.ordered)
	}
}

func TestColumnarTextWorkloadsWarmZeroAlloc(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "col.vdb")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, url TEXT, host TEXT, sku TEXT, amount BIGINT) USING columnar`); err != nil {
		_ = db.Close()
		t.Fatalf("create: %v", err)
	}
	const totalRows = 12000
	const chunk = 400
	for start := 1; start <= totalRows; start += chunk {
		end := min(start+chunk-1, totalRows)
		var sb strings.Builder
		sb.WriteString(`INSERT INTO items (id, url, host, sku, amount) VALUES `)
		for id := start; id <= end; id++ {
			if id > start {
				sb.WriteByte(',')
			}
			var urlSQL, hostSQL, skuSQL string
			if id%29 == 0 {
				urlSQL = "NULL"
			} else {
				urlSQL = fmt.Sprintf(`'https://api.example.com/v2/items/%06d/detail?tab=overview'`, id%5000)
			}
			if id%23 == 0 {
				hostSQL = "NULL"
			} else {
				hostSQL = fmt.Sprintf(`'svc-%02d.edge.example.net'`, id%32)
			}
			if id%19 == 0 {
				skuSQL = "NULL"
			} else {
				skuSQL = fmt.Sprintf(`'SKU-%06d'`, id%500)
			}
			fmt.Fprintf(&sb, "(%d,%s,%s,%s,%d)", id, urlSQL, hostSQL, skuSQL, int64(id%1000)*10)
		}
		if _, err := db.Exec(sb.String()); err != nil {
			_ = db.Close()
			t.Fatalf("insert %d..%d: %v", start, end, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close after load: %v", err)
	}

	ctx := context.Background()
	rt, err := sqldriver.Open(path)
	if err != nil {
		t.Fatalf("runtime open: %v", err)
	}
	defer func() { _ = rt.Close() }()
	sess, err := rt.NewSession(ctx)
	if err != nil {
		t.Fatalf("new session: %v", err)
	}
	defer func() { _ = sess.Close() }()

	queries := []struct {
		name string
		sql  string
	}{
		{"count_distinct_url", `SELECT COUNT(DISTINCT url) FROM items`},
		{"count_distinct_url_where", `SELECT COUNT(DISTINCT url) FROM items WHERE host = 'svc-03.edge.example.net'`},
		{"group_by_url", `SELECT url, COUNT(*) FROM items GROUP BY url`},
		{"group_by_host", `SELECT host, COUNT(*), SUM(amount) FROM items GROUP BY host`},
		{"order_by_url_full", `SELECT id, url FROM items ORDER BY url`},
		{"order_by_url_limit5", `SELECT id, url FROM items ORDER BY url DESC LIMIT 5`},
		{"minmax_url", `SELECT MIN(url), MAX(url) FROM items`},
	}

	var cur sqldriver.Cursor
	for _, tc := range queries {
		ps, err := sess.Prepare(ctx, tc.sql)
		if err != nil {
			t.Fatalf("prepare %s: %v", tc.name, err)
		}
		drain := func() {
			if err := ps.QueryInto(ctx, nil, &cur); err != nil {
				t.Fatalf("QueryInto %s: %v", tc.name, err)
			}
			for cur.Next() {
			}
			if err := cur.Close(); err != nil {
				t.Fatalf("cur.Close %s: %v", tc.name, err)
			}
		}
		drain()
		drain()
		allocs := testing.AllocsPerRun(10, drain)
		_ = ps.Close()
		if allocs != 0 {
			t.Errorf("%s warm allocs=%v, want 0", tc.name, allocs)
		}
	}
}

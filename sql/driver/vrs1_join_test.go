package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

func seedVRS1JoinDB(tb testing.TB, nOrders, nItems, nCats int, sparseDim bool) (*Database, *sql.DB) {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "starjoin.vdb")
	db, err := Open(dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	tb.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	ddls := []string{
		"CREATE TABLE categories (id BIGINT PRIMARY KEY, name TEXT, tier BIGINT)",
		"CREATE TABLE items (id BIGINT PRIMARY KEY, cat_id BIGINT, price DOUBLE PRECISION, active BOOLEAN, label TEXT)",
		"CREATE TABLE orders (id BIGINT PRIMARY KEY, item_id BIGINT, amount BIGINT, qty BIGINT, discount DOUBLE PRECISION, note TEXT)",
	}
	for _, ddl := range ddls {
		if _, err := sqlDB.Exec(ddl); err != nil {
			tb.Fatal(err)
		}
	}

	catIDOf := func(i int) int64 {
		if sparseDim {
			return int64(i+1) * 1_000_000
		}
		return int64(i + 1)
	}
	itemIDOf := func(i int) int64 {
		if sparseDim {
			return int64(i+1) * 100_000
		}
		return int64(i + 1)
	}

	// Categories
	{
		tx, err := sqlDB.Begin()
		if err != nil {
			tb.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO categories (id, name, tier) VALUES (?, ?, ?)")
		if err != nil {
			_ = tx.Rollback()
			tb.Fatal(err)
		}
		for i := 0; i < nCats; i++ {
			var name any = fmt.Sprintf("cat-%03d", i)
			if !sparseDim && i == 0 {
				name = nil
			}
			if _, err := ins.Exec(catIDOf(i), name, int64((i%5)+1)); err != nil {
				_ = ins.Close()
				_ = tx.Rollback()
				tb.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			tb.Fatal(err)
		}
	}

	// Items (in batches)
	const batch = 256
	for start := 0; start < nItems; start += batch {
		end := min(start+batch, nItems)
		tx, err := sqlDB.Begin()
		if err != nil {
			tb.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO items (id, cat_id, price, active, label) VALUES (?, ?, ?, ?, ?)")
		if err != nil {
			_ = tx.Rollback()
			tb.Fatal(err)
		}
		for i := start; i < end; i++ {
			var catID any = catIDOf(i % nCats)
			if i == nItems-1 && nCats > 2 {
				// Unmatched foreign key
				catID = int64(999_999_999)
			} else if i%97 == 0 {
				catID = nil
			}
			price := float64(((i*31+7)%5000)+10) * 0.25
			active := i%4 != 0
			label := fmt.Sprintf("item-%05d", i)
			if _, err := ins.Exec(itemIDOf(i), catID, price, active, label); err != nil {
				_ = ins.Close()
				_ = tx.Rollback()
				tb.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			tb.Fatal(err)
		}
	}

	// Orders (in batches)
	for start := 0; start < nOrders; start += batch {
		end := min(start+batch, nOrders)
		tx, err := sqlDB.Begin()
		if err != nil {
			tb.Fatal(err)
		}
		ins, err := tx.Prepare("INSERT INTO orders (id, item_id, amount, qty, discount, note) VALUES (?, ?, ?, ?, ?, ?)")
		if err != nil {
			_ = tx.Rollback()
			tb.Fatal(err)
		}
		for i := start; i < end; i++ {
			var itemID any = itemIDOf(int((int64(i)*2654435761 + 17) % int64(nItems)))
			if i%113 == 0 {
				itemID = nil
			} else if i%151 == 0 {
				itemID = int64(888_888_888)
			}
			amount := int64(((i*97 + 13) % 10000) + 1)
			qty := int64((i % 20) + 1)
			discount := float64(i%10) * 0.5
			note := fmt.Sprintf("ord-%06d", i)
			if _, err := ins.Exec(int64(i+1), itemID, amount, qty, discount, note); err != nil {
				_ = ins.Close()
				_ = tx.Rollback()
				tb.Fatal(err)
			}
		}
		_ = ins.Close()
		if err := tx.Commit(); err != nil {
			tb.Fatal(err)
		}
	}

	return db, sqlDB
}

func execDirectBoth(tb testing.TB, db *Database, query string, args []any, wantHandled bool) (fastRows, baseRows [][]any, fastCols, baseCols []string) {
	tb.Helper()
	dc, err := db.connector.Connect(context.Background())
	if err != nil {
		tb.Fatal(err)
	}
	c := dc.(*conn)
	defer c.Close()
	c.exec.Options.RowExecutor = true // so that a missing copy is built

	ds, err := c.Prepare(query)
	if err != nil {
		tb.Fatalf("prepare %q: %v", query, err)
	}
	s := ds.(*stmt)
	defer s.Close()

	argsCopy1 := append([]any(nil), args...)
	fr, ok, err := s.tryExecVRS1JoinQuery(context.Background(), argsCopy1)
	if err != nil {
		tb.Fatalf("tryExecVRS1JoinQuery %q: %v", query, err)
	}
	if ok != wantHandled {
		if ok {
			_ = fr.Close()
		}
		tb.Fatalf("query %q: handled=%v, want %v", query, ok, wantHandled)
	}
	if ok {
		fastCols = append([]string(nil), fr.Columns()...)
		fastRows = drainDriverRows(tb, fr)
	}

	argsCopy2 := append([]any(nil), args...)
	br, err := s.queryRows(context.Background(), argsCopy2)
	if err != nil {
		tb.Fatalf("queryRows %q: %v", query, err)
	}
	baseCols = append([]string(nil), br.Columns()...)
	baseRows = drainDriverRows(tb, br)
	return fastRows, baseRows, fastCols, baseCols
}

func drainDriverRows(tb testing.TB, r sqldriver.Rows) [][]any {
	tb.Helper()
	defer r.Close()
	nCols := len(r.Columns())
	var out [][]any
	dest := make([]sqldriver.Value, nCols)
	for {
		err := r.Next(dest)
		if err == io.EOF {
			break
		}
		if err != nil {
			tb.Fatal(err)
		}
		row := make([]any, nCols)
		for i, v := range dest {
			if b, ok := v.([]byte); ok {
				cp := make([]byte, len(b))
				copy(cp, b)
				row[i] = cp
			} else {
				row[i] = v
			}
		}
		out = append(out, row)
	}
	return out
}

func assertJoinParity(tb testing.TB, label string, fastCols, baseCols []string, fastRows, baseRows [][]any) {
	tb.Helper()
	if !reflect.DeepEqual(fastCols, baseCols) {
		tb.Fatalf("%s columns mismatch: fast=%v base=%v", label, fastCols, baseCols)
	}
	if len(fastRows) != len(baseRows) {
		tb.Fatalf("%s row count mismatch: fast=%d base=%d", label, len(fastRows), len(baseRows))
	}
	for i := range fastRows {
		if len(fastRows[i]) != len(baseRows[i]) {
			tb.Fatalf("%s row %d width mismatch", label, i)
		}
		for j := range fastRows[i] {
			if approxEqualCell(fastRows[i][j], baseRows[i][j]) {
				continue
			}
			a := normValForParity(fastRows[i][j])
			b := normValForParity(baseRows[i][j])
			tb.Fatalf("%s row %d col %d mismatch: fast=%#v (%T) base=%#v (%T)", label, i, j, a, a, b, b)
		}
	}
}

func TestVRS1JoinExactParity(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sparse bool
	}{
		{"dense", false},
		{"sparse", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, sqlDB := seedVRS1JoinDB(t, 2000, 400, 25, tc.sparse)
			// Refresh explicitly on all tables.
			for _, tbl := range []string{"orders", "items", "categories"} {
				if _, err := db.RefreshTableVRS1(tbl); err != nil {
					t.Fatal(err)
				}
			}

			cases := []struct {
				name string
				sql  string
				args []any
			}{
				{
					name: "3way_sum_order_limit",
					sql:  `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`,
				},
				{
					name: "3way_all_aggs",
					sql:  `SELECT c.name, COUNT(*), COUNT(o.amount), SUM(o.amount), AVG(o.amount), MIN(o.amount), MAX(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 1 ASC NULLS FIRST`,
				},
				{
					name: "3way_with_fact_and_dim_filters",
					sql:  `SELECT c.name, SUM(o.amount), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE o.amount > ? AND i.active = true AND c.tier IN (1, 3, 5) GROUP BY c.name ORDER BY 2 DESC LIMIT 5`,
					args: []any{int64(2500)},
				},
				{
					name: "3way_multi_in_int64",
					sql:  `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE o.qty IN (1, 2, 3, 4) AND c.tier IN (2, 4) GROUP BY c.name ORDER BY 2 DESC`,
				},
				{
					name: "2way_bool_groupby",
					sql:  `SELECT i.active, COUNT(*), SUM(o.amount), AVG(i.price) FROM orders o INNER JOIN items i ON o.item_id = i.id GROUP BY i.active ORDER BY 1 ASC`,
				},
				{
					name: "ungrouped_3way",
					sql:  `SELECT COUNT(*), SUM(o.amount), AVG(o.amount), MIN(o.qty), MAX(o.qty) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id`,
				},
				{
					name: "ungrouped_empty_match",
					sql:  `SELECT COUNT(*), SUM(o.amount), AVG(o.amount), MIN(o.amount), MAX(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE o.amount < 0`,
				},
				{
					name: "limit_zero_ungrouped",
					sql:  `SELECT COUNT(*), SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id LIMIT 0`,
				},
				{
					name: "nulls_last_order",
					sql:  `SELECT c.name, COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY c.name ASC NULLS LAST`,
				},
				{
					name: "dim_agg_general_path",
					sql:  `SELECT c.name, SUM(i.price), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC`,
				},
			}

			for _, qc := range cases {
				t.Run(qc.name, func(t *testing.T) {
					fastRows, baseRows, fastCols, baseCols := execDirectBoth(t, db, qc.sql, qc.args, true)
					assertJoinParity(t, qc.name, fastCols, baseCols, fastRows, baseRows)
				})
			}

			// Verify write invalidation (INSERT + UPDATE) produces exact updated results.
			if !tc.sparse {
				if _, err := sqlDB.Exec("UPDATE categories SET tier = 5 WHERE id = 2"); err != nil {
					t.Fatal(err)
				}
				if _, err := sqlDB.Exec("INSERT INTO orders (id, item_id, amount, qty, discount, note) VALUES (99999, 2, 500000, 1, 0.0, 'fresh')"); err != nil {
					t.Fatal(err)
				}
				q := `SELECT c.name, SUM(o.amount), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id WHERE c.tier = 5 GROUP BY c.name ORDER BY 2 DESC`
				fastRows, baseRows, fastCols, baseCols := execDirectBoth(t, db, q, nil, true)
				assertJoinParity(t, "after_mutation", fastCols, baseCols, fastRows, baseRows)
			}
		})
	}
}

func TestVRS1JoinNegativeAndFallbackCases(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "negjoin.vdb")
	db, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	t.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	for _, ddl := range []string{
		"CREATE TABLE d_neg (id BIGINT PRIMARY KEY, name TEXT)",
		"CREATE TABLE d_dup (id BIGINT PRIMARY KEY, key_col BIGINT, name TEXT)",
		"CREATE TABLE f_tbl (id BIGINT PRIMARY KEY, dk BIGINT, amount BIGINT)",
	} {
		if _, err := sqlDB.Exec(ddl); err != nil {
			t.Fatal(err)
		}
	}

	tx, _ := sqlDB.Begin()
	for i := -10; i < 10; i++ {
		_, err := tx.Exec("INSERT INTO d_neg (id, name) VALUES (?, ?)", int64(i), fmt.Sprintf("neg-%d", i))
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 10; i++ {
		// Duplicate key_col = 1 for rows 0 and 1
		k := int64(i)
		if i == 1 {
			k = 0
		}
		_, err := tx.Exec("INSERT INTO d_dup (id, key_col, name) VALUES (?, ?, ?)", int64(i+1), k, fmt.Sprintf("dup-%d", i))
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 200; i++ {
		_, err := tx.Exec("INSERT INTO f_tbl (id, dk, amount) VALUES (?, ?, ?)", int64(i+1), int64((i%20)-10), int64(i+1))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// Negative dense PKs must match exactly.
	fastRows, baseRows, fastCols, baseCols := execDirectBoth(
		t, db,
		`SELECT d.name, SUM(f.amount), COUNT(*) FROM f_tbl f INNER JOIN d_neg d ON f.dk = d.id GROUP BY d.name ORDER BY 2 DESC`,
		nil, true,
	)
	assertJoinParity(t, "negative_pk", fastCols, baseCols, fastRows, baseRows)

	// Duplicate non-unique dim join key must cleanly decline (handled=false).
	_, _, _, _ = execDirectBoth(
		t, db,
		`SELECT d.name, SUM(f.amount) FROM f_tbl f INNER JOIN d_dup d ON f.dk = d.key_col GROUP BY d.name ORDER BY 1 ASC`,
		nil, false,
	)
}

func TestVRS1JoinZeroAllocsWarm(t *testing.T) {
	db, _ := seedVRS1JoinDB(t, 2000, 400, 25, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			t.Fatal(err)
		}
	}

	dc, err := db.connector.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c := dc.(*conn)
	defer c.Close()

	q := `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`
	ds, err := c.Prepare(q)
	if err != nil {
		t.Fatal(err)
	}
	s := ds.(*stmt)
	defer s.Close()

	// Pin strictly 0.00 allocs/run inside VRS1 columnar join execution itself
	// (tryExecVRS1JoinQuery + Close), before database/sql/driver.Value boxing in Next.
	execOnly := func() {
		r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
		if err != nil || !ok {
			t.Fatalf("expected handled=true, got ok=%v err=%v", ok, err)
		}
		_ = r.Close()
	}
	for i := 0; i < 5; i++ {
		execOnly()
	}
	allocs := testing.AllocsPerRun(50, execOnly)
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run warm on collapsed VRS1 join exec, got %.2f", allocs)
	}
	// Verify Next() only boxes the exact 10x2 sqldriver.Value slots (0 extra engine allocs).
	dest := make([]sqldriver.Value, 2)
	runWithNext := func() {
		r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
		if err != nil || !ok {
			t.Fatalf("expected handled=true, got ok=%v err=%v", ok, err)
		}
		for {
			if err := r.Next(dest); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
		}
		_ = r.Close()
	}
	for i := 0; i < 5; i++ {
		runWithNext()
	}
	nextAllocs := testing.AllocsPerRun(50, runWithNext)
	if nextAllocs > 20 {
		t.Fatalf("expected <= 20 sqldriver.Value boxing allocs for 10x2 rows, got %.2f", nextAllocs)
	}
}

func TestVRS1JoinConcurrentRace(t *testing.T) {
	db, _ := seedVRS1JoinDB(t, 500, 100, 15, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			t.Fatal(err)
		}
	}
	q := `SELECT c.name, SUM(o.amount), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 5`
	done := make(chan error, 8)
	for g := 0; g < 8; g++ {
		go func() {
			dc, err := db.connector.Connect(context.Background())
			if err != nil {
				done <- err
				return
			}
			c := dc.(*conn)
			defer c.Close()
			ds, err := c.Prepare(q)
			if err != nil {
				done <- err
				return
			}
			s := ds.(*stmt)
			defer s.Close()
			dest := make([]sqldriver.Value, 3)
			for i := 0; i < 20; i++ {
				r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
				if err != nil {
					done <- err
					return
				}
				if !ok {
					done <- fmt.Errorf("expected handled=true")
					return
				}
				for {
					if err := r.Next(dest); err == io.EOF {
						break
					} else if err != nil {
						_ = r.Close()
						done <- err
						return
					}
				}
				_ = r.Close()
			}
			done <- nil
		}()
	}
	for g := 0; g < 8; g++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkVRS1ThreeWayStarJoin(b *testing.B) {
	db, _ := seedVRS1JoinDB(b, 20000, 10000, 200, false)
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			b.Fatal(err)
		}
	}
	q := `SELECT c.name, SUM(o.amount) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`

	b.Run("baseline-queryRows", func(b *testing.B) {
		dc, err := db.connector.Connect(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		c := dc.(*conn)
		defer c.Close()
		ds, err := c.Prepare(q)
		if err != nil {
			b.Fatal(err)
		}
		s := ds.(*stmt)
		defer s.Close()
		dest := make([]sqldriver.Value, 2)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, err := s.queryRows(context.Background(), nil)
			if err != nil {
				b.Fatal(err)
			}
			for {
				if err := r.Next(dest); err == io.EOF {
					break
				} else if err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	})

	b.Run("vrs1-collapsed-warm", func(b *testing.B) {
		dc, err := db.connector.Connect(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		c := dc.(*conn)
		defer c.Close()
		ds, err := c.Prepare(q)
		if err != nil {
			b.Fatal(err)
		}
		s := ds.(*stmt)
		defer s.Close()
		dest := make([]sqldriver.Value, 2)
		// Warm up stmt cache & collapsed dim mapping.
		r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
		if err != nil || !ok {
			b.Fatalf("warmup ok=%v err=%v", ok, err)
		}
		_ = r.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
			if err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
			for {
				if err := r.Next(dest); err == io.EOF {
					break
				} else if err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	})

	b.Run("vrs1-general-warm", func(b *testing.B) {
		qGen := `SELECT c.name, SUM(i.price) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 2 DESC LIMIT 10`
		dc, err := db.connector.Connect(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		c := dc.(*conn)
		defer c.Close()
		ds, err := c.Prepare(qGen)
		if err != nil {
			b.Fatal(err)
		}
		s := ds.(*stmt)
		defer s.Close()
		dest := make([]sqldriver.Value, 2)
		r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
		if err != nil || !ok {
			b.Fatalf("warmup ok=%v err=%v", ok, err)
		}
		_ = r.Close()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
			if err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
			for {
				if err := r.Next(dest); err == io.EOF {
					break
				} else if err != nil {
					b.Fatal(err)
				}
			}
			_ = r.Close()
		}
	})
}

func seedVRS1AdaptiveDB(tb testing.TB, nOrders, nItems, nCats int, hitEvery int, skewAndNull bool) *Database {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "adaptive_starjoin.vdb")
	db, err := Open(dbPath)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	sqlDB := sql.OpenDB(db.connector)
	tb.Cleanup(func() { _ = sqlDB.Close() })
	sqlDB.SetMaxOpenConns(1)

	for _, ddl := range []string{
		"CREATE TABLE categories (id BIGINT PRIMARY KEY, name TEXT)",
		"CREATE TABLE items (id BIGINT PRIMARY KEY, cat_id BIGINT, price DOUBLE PRECISION)",
		"CREATE TABLE orders (id BIGINT PRIMARY KEY, item_id BIGINT, amount BIGINT)",
	} {
		if _, err := sqlDB.Exec(ddl); err != nil {
			tb.Fatal(err)
		}
	}
	ctx := context.Background()
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		tb.Fatal(err)
	}
	for c := range nCats {
		if _, err := tx.Exec(`INSERT INTO categories (id, name) VALUES ($1, $2)`, int64(c+1), fmt.Sprintf("cat-%03d", c)); err != nil {
			tb.Fatal(err)
		}
	}
	// Sparse PK stride forces hash table + semi-filter bitset (!dt.isDense).
	const itemStride = 100_003
	for i := range nItems {
		itemID := int64(i+1) * itemStride
		catID := int64(i%max(1, nCats) + 1)
		if _, err := tx.Exec(`INSERT INTO items (id, cat_id, price) VALUES ($1, $2, $3)`, itemID, catID, float64(10+i%50)); err != nil {
			tb.Fatal(err)
		}
	}
	for o := range nOrders {
		var itemID any
		switch {
		case skewAndNull && o%11 == 0:
			itemID = nil
		case skewAndNull && o%5 != 0 && nItems > 0:
			itemID = int64(1) * itemStride
		case nItems > 0 && hitEvery > 0 && o%hitEvery == 0:
			itemID = int64((o%nItems)+1) * itemStride
		default:
			itemID = int64(900_000_000_000) + int64(o)
		}
		if _, err := tx.Exec(`INSERT INTO orders (id, item_id, amount) VALUES ($1, $2, $3)`, int64(o+1), itemID, int64(o%97+1)); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	for _, tbl := range []string{"orders", "items", "categories"} {
		if _, err := db.RefreshTableVRS1(tbl); err != nil {
			tb.Fatal(err)
		}
	}
	return db
}

func runVRS1GeneralModeTest(
	t testing.TB,
	s *stmt,
	adaptive bool,
	forced query.AdaptiveMorselStrategy,
) (strategy query.AdaptiveMorselStrategy, flipped bool, pilotRows uint64, cols []string, rows [][]any) {
	t.Helper()
	jc := s.vrs1JoinCache
	sel := s.tree.Select
	var idxs [vrs1JoinMaxTables]*durable.TableVRS1Index
	var dimTables [vrs1JoinMaxTables]*vrs1DimTable
	s.conn.db.mu.RLock()
	for i := range jc.plan.numTables {
		idx := s.conn.db.tables.get(sel.From[i].Name).collection.AttachedVRS1Live()
		if idx == nil {
			s.conn.db.mu.RUnlock()
			t.Fatalf("table %d missing VRS1 index", i)
		}
		idxs[i] = idx
	}
	s.conn.db.mu.RUnlock()
	for i := 1; i < jc.plan.numTables; i++ {
		dt, err := getOrBuildVRS1DimTable(idxs[i], jc.plan.tables[i].rightCol)
		if err != nil {
			t.Fatal(err)
		}
		dimTables[i] = dt
	}
	r := vrs1JoinRowsPool.Get().(*vrs1JoinRows)
	r.reset(s.conn, s, jc.plan)
	r.factCache = getOrBuildVRS1FactCache(idxs[0])
	r.boundPreds = r.boundPreds[:0]
	ok, err := r.execGeneralWithMode(idxs, dimTables, &jc.plan, -1, adaptive, forced)
	if err != nil || !ok {
		r.releaseToPool()
		t.Fatalf("execGeneralWithMode failed: ok=%v err=%v", ok, err)
	}
	strategy, flipped, pilotRows = r.adaptiveStrategy, r.adaptiveFlipped, r.adaptivePilotRows
	cols = append([]string(nil), r.Columns()...)
	rows = drainDriverRows(t, r)
	return strategy, flipped, pilotRows, cols, rows
}

func TestVRS1AdaptiveMorselParityAndZeroAllocs(t *testing.T) {
	const qGen = `SELECT c.name, SUM(i.price), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 1 ASC`

	cases := []struct {
		name         string
		nOrders      int
		nItems       int
		nCats        int
		hitEvery     int
		skewAndNull  bool
		wantStrategy query.AdaptiveMorselStrategy
		wantFlipped  bool
		checkZero    bool
	}{
		{"empty_fact", 0, 128, 8, 1, false, query.StrategyOriginal, false, false},
		{"selective_1pct", 4096, 512, 16, 100, false, query.StrategySemiJoinBitset, true, true},
		{"selective_0_5pct", 4096, 1024, 16, 200, false, query.StrategySemiJoinBitset, true, false},
		{"dense_100pct", 4096, 512, 16, 1, false, query.StrategyOriginal, false, true},
		{"dense_50pct", 4096, 512, 16, 2, false, query.StrategyOriginal, false, false},
		{"skewed_with_nulls", 4096, 512, 16, 1, true, query.StrategyOriginal, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := seedVRS1AdaptiveDB(t, tc.nOrders, tc.nItems, tc.nCats, tc.hitEvery, tc.skewAndNull)
			dc, err := db.connector.Connect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			c := dc.(*conn)
			defer c.Close()
			ds, err := c.Prepare(qGen)
			if err != nil {
				t.Fatal(err)
			}
			s := ds.(*stmt)
			defer s.Close()

			// Baseline non-VRS1 queryRows oracle.
			baseRows, err := s.queryRows(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			wantCols := append([]string(nil), baseRows.Columns()...)
			want := drainDriverRows(t, baseRows)

			// Populate stmt join cache via live tryExecVRS1JoinQuery entry point.
			r0, ok0, err0 := s.tryExecVRS1JoinQuery(context.Background(), nil)
			if err0 != nil {
				t.Fatalf("%s tryExecVRS1JoinQuery err=%v", tc.name, err0)
			}
			if !ok0 {
				if tc.nOrders == 0 {
					// Empty fact table cleanly falls back to baseline queryRows.
					return
				}
				t.Fatalf("%s tryExecVRS1JoinQuery unexpectedly returned ok=false", tc.name)
			}
			_ = r0.Close()

			// Adaptive execution.
			gotStrat, gotFlipped, gotPilot, adaptCols, gotAdapt := runVRS1GeneralModeTest(t, s, true, query.StrategyOriginal)
			assertJoinParity(t, tc.name+"/adaptive", adaptCols, wantCols, gotAdapt, want)
			if tc.nOrders > vrs1AdaptivePilotRows {
				if gotPilot == 0 || gotPilot > vrs1AdaptivePilotRows || (!tc.skewAndNull && gotPilot != vrs1AdaptivePilotRows) {
					t.Fatalf("%s pilotRows=%d, want <= %d (exact when no nulls)", tc.name, gotPilot, vrs1AdaptivePilotRows)
				}
				if gotStrat != tc.wantStrategy || gotFlipped != tc.wantFlipped {
					t.Fatalf("%s strategy=(%s,%v), want (%s,%v)", tc.name, gotStrat, gotFlipped, tc.wantStrategy, tc.wantFlipped)
				}
			}

			// Forced direct hash probe parity check.
			_, _, _, dirCols, gotDir := runVRS1GeneralModeTest(t, s, false, query.StrategyOriginal)
			assertJoinParity(t, tc.name+"/direct", dirCols, wantCols, gotDir, want)

			// Strict 0.00 allocs/run warm gate on tryExecVRS1JoinQuery + Close.
			if tc.checkZero {
				execOnly := func() {
					r, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
					if err != nil || !ok {
						t.Fatalf("expected handled=true, got ok=%v err=%v", ok, err)
					}
					_ = r.Close()
				}
				for range 5 {
					execOnly()
				}
				if allocs := testing.AllocsPerRun(50, execOnly); allocs != 0 {
					t.Fatalf("%s warm exec allocs = %.2f, want 0", tc.name, allocs)
				}
			}
		})
	}
}

func BenchmarkVRS1AdaptiveMorselJoin(b *testing.B) {
	const qGen = `SELECT c.name, SUM(i.price), COUNT(*) FROM orders o INNER JOIN items i ON o.item_id = i.id INNER JOIN categories c ON i.cat_id = c.id GROUP BY c.name ORDER BY 1 ASC`
	runBench := func(b *testing.B, name string, nOrders, nItems, nCats, hitEvery int) {
		b.Helper()
		db := seedVRS1AdaptiveDB(b, nOrders, nItems, nCats, hitEvery, false)
		dc, err := db.connector.Connect(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		c := dc.(*conn)
		defer c.Close()
		ds, err := c.Prepare(qGen)
		if err != nil {
			b.Fatal(err)
		}
		s := ds.(*stmt)
		defer s.Close()
		// Populate stmt caches once.
		r0, ok, err := s.tryExecVRS1JoinQuery(context.Background(), nil)
		if err != nil || !ok {
			b.Fatalf("warmup ok=%v err=%v", ok, err)
		}
		_ = r0.Close()
		jc := s.vrs1JoinCache
		sel := s.tree.Select
		var idxs [vrs1JoinMaxTables]*durable.TableVRS1Index
		var dimTables [vrs1JoinMaxTables]*vrs1DimTable
		c.db.mu.RLock()
		for i := range jc.plan.numTables {
			idxs[i] = c.db.tables.get(sel.From[i].Name).collection.AttachedVRS1Live()
		}
		c.db.mu.RUnlock()
		for i := 1; i < jc.plan.numTables; i++ {
			dimTables[i], err = getOrBuildVRS1DimTable(idxs[i], jc.plan.tables[i].rightCol)
			if err != nil {
				b.Fatal(err)
			}
		}
		factCache := getOrBuildVRS1FactCache(idxs[0])
		b.Run(name+"/direct_hash", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r := vrs1JoinRowsPool.Get().(*vrs1JoinRows)
				r.reset(c, s, jc.plan)
				r.factCache = factCache
				r.boundPreds = r.boundPreds[:0]
				ok, err := r.execGeneralWithMode(idxs, dimTables, &jc.plan, -1, false, query.StrategyOriginal)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
				r.releaseToPool()
			}
		})
		b.Run(name+"/adaptive_morsel", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r := vrs1JoinRowsPool.Get().(*vrs1JoinRows)
				r.reset(c, s, jc.plan)
				r.factCache = factCache
				r.boundPreds = r.boundPreds[:0]
				ok, err := r.execGeneralWithMode(idxs, dimTables, &jc.plan, -1, true, query.StrategyOriginal)
				if err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
				r.releaseToPool()
			}
		})
	}
	runBench(b, "selective_0_5pct_131k_x_65k", 131_072, 65_536, 64, 200)
	runBench(b, "selective_0_5pct_262k_x_262k", 262_144, 262_144, 64, 200)
	runBench(b, "dense_100pct_65k_x_8k", 65_536, 8_192, 64, 1)
}

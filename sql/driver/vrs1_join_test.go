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

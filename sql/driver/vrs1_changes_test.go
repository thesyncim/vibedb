package driver

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// aliased names the columns of items as those of alias i.
var aliased = strings.NewReplacer("val ", "i.val ", "score ", "i.score ", "name ", "i.name ", "flag", "i.flag", "id ", "i.id ", "grp ", "i.grp ")

// TestVRS1QueriesAfterChanges runs queries on the columnar copies of two
// tables between random writes, and the same queries inside a transaction,
// which reads the tables themselves.
func TestVRS1QueriesAfterChanges(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "changes.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	session.conn.exec.Options.RowExecutor = true // which copies the table
	exec := func(statement string) {
		t.Helper()
		if _, err := session.Exec(ctx, statement); err != nil {
			t.Fatalf("%.200s: %v", statement, err)
		}
	}
	rng := rand.New(rand.NewPCG(3, 4))
	const ids = 3000
	item := func(id int) string {
		grp, val, name := fmt.Sprint(rng.IntN(12)), fmt.Sprint(rng.IntN(500)-250), fmt.Sprintf("'n%d'", rng.IntN(30))
		if rng.IntN(9) == 0 {
			val = "NULL"
		}
		if rng.IntN(9) == 0 {
			name = "NULL"
		}
		return fmt.Sprintf("(%d, %s, %s, %g, %s, %s)", id, grp, val, float64(rng.IntN(100))/4, name, []string{"true", "false"}[rng.IntN(2)])
	}
	exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT, score DOUBLE PRECISION NOT NULL, name TEXT, flag BOOLEAN NOT NULL)`)
	exec(`CREATE TABLE grps (id BIGINT PRIMARY KEY, code BIGINT NOT NULL, label TEXT NOT NULL)`)
	rows := make([]string, 0, ids)
	for id := 1; id <= ids; id += 2 {
		rows = append(rows, item(id))
	}
	exec(`INSERT INTO items VALUES ` + strings.Join(rows, ","))
	for g := range 10 {
		exec(fmt.Sprintf(`INSERT INTO grps VALUES (%d, %d, 'g%d')`, g, g*1_000_000, g%4))
	}

	queries := []string{
		`SELECT COUNT(*) FROM items`,
		`SELECT SUM(val), COUNT(val) FROM items`,
		`SELECT COUNT(*), SUM(val) FROM items`,
		`SELECT MIN(val), MAX(val) FROM items`,
		`SELECT MIN(grp), MAX(grp), COUNT(*) FROM items`,
		`SELECT MIN(score), MAX(name) FROM items WHERE val > 0`,
		`SELECT COUNT(*) FROM items WHERE val < 10 AND grp = 3`,
		`SELECT COUNT(*) FROM items WHERE name IS NULL`,
		`SELECT SUM(val) FROM items WHERE id BETWEEN 500 AND 1500`,
		`SELECT grp, COUNT(*), SUM(id) FROM items GROUP BY grp`,
		`SELECT grp, SUM(id) FROM items GROUP BY grp`,
		`SELECT name, AVG(score) FROM items WHERE flag = true GROUP BY name`,
		`SELECT val FROM items ORDER BY val DESC LIMIT 7`,
		`SELECT val FROM items ORDER BY val LIMIT 40`,
		`SELECT val FROM items ORDER BY val DESC NULLS LAST LIMIT 7`,
		`SELECT score FROM items ORDER BY score DESC LIMIT 9`,
		`SELECT name FROM items ORDER BY name LIMIT 9`,
		`SELECT id FROM items ORDER BY id DESC LIMIT 9`,
		`SELECT grp FROM items WHERE val > 100 ORDER BY grp LIMIT 5`,
		`SELECT id, val, name, score, flag FROM items WHERE id BETWEEN 700 AND 760 ORDER BY id DESC`,
		`SELECT id, name FROM items WHERE val = 17`,
		`SELECT id, val, name FROM items`,
		`SELECT id, val, name FROM items WHERE id = 701`,
		`SELECT id, val, name FROM items WHERE id = 702`,
		`SELECT COUNT(*) FROM items i JOIN grps g ON i.grp = g.id`,
		`SELECT g.label, SUM(i.val), COUNT(*) FROM items i JOIN grps g ON i.grp = g.id GROUP BY g.label`,
		`SELECT g.label, SUM(i.id) FROM items i JOIN grps g ON i.grp = g.id GROUP BY g.label ORDER BY g.label`,
		`SELECT MIN(i.name), MAX(g.label) FROM items i JOIN grps g ON i.grp = g.id WHERE i.val > 5 AND g.code < 7000000`,
		`SELECT COUNT(*) FROM grps g JOIN items i ON i.id = g.code`,
		`SELECT COUNT(*) FROM items i JOIN items j ON i.val = j.id`,
	}
	always := len(queries)
	// Every comparison on every kind of column, in each of the shapes.
	for _, where := range []string{
		`val = 20`, `val <> 20`, `val < 20`, `val <= 20`, `val > 20`, `val >= 20`, `val BETWEEN -20 AND 20`, `val IS NULL`, `val IS NOT NULL`, `val IN (1, 2, 3, 40)`,
		`score = 1.25`, `score <> 1.25`, `score < 5`, `score <= 5.25`, `score > 20`, `score >= 20.5`, `score BETWEEN 3 AND 9.5`,
		`name = 'n3'`, `name <> 'n3'`, `name < 'n3'`, `name >= 'n25'`, `name IS NOT NULL`, `name IN ('n1', 'n2', 'n29')`, `name LIKE 'n1%'`,
		`flag`, `NOT flag`, `flag = false`,
		`id = 77`, `id < 300`, `id > 2800`, `id >= 100 AND id < 900 AND val > 0`, `id IN (5, 6, 7, 3001)`,
		`grp = 2 AND flag = true AND name IS NOT NULL`, `grp = 2 OR val = 7`,
	} {
		queries = append(queries,
			`SELECT COUNT(*) FROM items WHERE `+where,
			`SELECT SUM(id), SUM(val), MIN(val), MAX(val) FROM items WHERE `+where,
			`SELECT grp, COUNT(*), SUM(val) FROM items WHERE `+where+` GROUP BY grp`,
			`SELECT id, val, name FROM items WHERE `+where,
			`SELECT val FROM items WHERE `+where+` ORDER BY val DESC LIMIT 6`,
			`SELECT g.label, COUNT(*), SUM(i.val) FROM items i JOIN grps g ON i.grp = g.id WHERE `+aliased.Replace(where)+` GROUP BY g.label`,
		)
	}
	var prepared []*Prepared
	for _, statement := range queries {
		p, err := session.Prepare(ctx, statement)
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		defer p.Close()
		prepared = append(prepared, p)
	}
	read := func(q int) []string {
		t.Helper()
		cursor, err := prepared[q].Query(ctx, nil)
		if err != nil {
			t.Fatalf("%s: %v", queries[q], err)
		}
		defer cursor.Close()
		out := []string{}
		for cursor.Next() {
			var line strings.Builder
			for column := range cursor.Columns() {
				cell := cursor.Cell(column)
				line.Write(cell.AppendJSON(nil))
				line.WriteByte('|')
			}
			out = append(out, line.String())
		}
		if !strings.Contains(queries[q], "ORDER BY") {
			slices.Sort(out)
		}
		return out
	}

	copies := map[any]bool{}
	for step := range 80 {
		id := rng.IntN(ids) + 1
		switch rng.IntN(8) {
		case 0:
			exec(`INSERT INTO items VALUES ` + item(id) + ` ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, name = EXCLUDED.name`)
		case 1:
			exec(fmt.Sprintf(`UPDATE items SET val = val + 1, grp = %d WHERE id = %d`, rng.IntN(12), id))
		case 2:
			exec(fmt.Sprintf(`UPDATE items SET name = NULL, score = 1.25 WHERE id BETWEEN %d AND %d`, id, id+20))
		case 3:
			exec(fmt.Sprintf(`DELETE FROM items WHERE id BETWEEN %d AND %d`, id, id+9))
		case 4:
			if err := session.Begin(ctx, TxOptions{}); err != nil {
				t.Fatal(err)
			}
			exec(fmt.Sprintf(`DELETE FROM items WHERE id = %d`, id))
			exec(`INSERT INTO items VALUES ` + item(id))
			exec(fmt.Sprintf(`UPDATE grps SET label = 'x%d' WHERE id = %d`, step%3, rng.IntN(10)))
			if err := session.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		case 5:
			exec(fmt.Sprintf(`DELETE FROM grps WHERE id = %d`, rng.IntN(12)))
		case 6:
			g := rng.IntN(12)
			exec(fmt.Sprintf(`INSERT INTO grps VALUES (%d, %d, 'g%d') ON CONFLICT DO NOTHING`, g, rng.IntN(ids), g%4))
		case 7:
			for i := range 30 {
				exec(`INSERT INTO items VALUES ` + item(ids+step*100+i))
			}
		}
		got := make([][]string, len(queries))
		for q := range queries {
			if q < always || rng.IntN(5) == 0 {
				got[q] = read(q)
			}
		}
		if err := session.Begin(ctx, TxOptions{}); err != nil {
			t.Fatal(err)
		}
		for q := range queries {
			if got[q] == nil {
				continue
			}
			if want := read(q); !slices.Equal(got[q], want) {
				t.Fatalf("step %d: %s\n got %.600q\nwant %.600q", step, queries[q], got[q], want)
			}
		}
		if err := session.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if idx, _, ok := db.connector.db.tables.get("items").collection.AttachedVRS1LiveWithDelta(); !ok {
			t.Fatalf("step %d: no columnar copy", step)
		} else {
			copies[idx] = true
		}
	}
	if len(copies) != 1 {
		t.Fatalf("the writes took %d columnar copies, want 1", len(copies))
	}
}

// TestVRS1ReadersDuringChanges moves money between accounts while readers add
// it up. Every reader has to see whole transactions.
func TestVRS1ReadersDuringChanges(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "readers.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if _, err := session.Exec(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, branch BIGINT NOT NULL, amount BIGINT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	const accounts, writers, rounds = 400, 2, 300
	var rows []string
	for id := range accounts {
		rows = append(rows, fmt.Sprintf("(%d, %d, 100)", id, id%4))
	}
	if _, err := session.Exec(ctx, `INSERT INTO accounts VALUES `+strings.Join(rows, ",")); err != nil {
		t.Fatal(err)
	}
	var group sync.WaitGroup
	var done atomic.Bool
	for w := range writers {
		group.Go(func() {
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			for range rounds {
				// Each writer has its own accounts, so none waits for another.
				from, to := rng.IntN(accounts/writers)*writers+w, rng.IntN(accounts/writers)*writers+w
				statement := fmt.Sprintf(`UPDATE accounts SET amount = CASE WHEN id = %d THEN amount - 5 ELSE amount + 5 END WHERE id IN (%d, %d)`, from, from, to)
				if from == to {
					statement = fmt.Sprintf(`UPDATE accounts SET branch = %d WHERE id = %d`, rng.IntN(4), from)
				}
				if _, err := s.Exec(ctx, statement); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	var readers sync.WaitGroup
	for _, statement := range []string{
		`SELECT COUNT(*), SUM(amount) FROM accounts`,
		`SELECT branch, COUNT(*), SUM(amount) FROM accounts GROUP BY branch`,
		`SELECT id, amount, amount FROM accounts`,
		`SELECT a.branch, COUNT(*), SUM(a.amount) FROM accounts a JOIN accounts b ON a.id = b.id GROUP BY a.branch`,
	} {
		readers.Go(func() {
			s, err := db.NewSession(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			p, err := s.Prepare(ctx, statement)
			if err != nil {
				t.Error(err)
				return
			}
			defer p.Close()
			for !done.Load() {
				cursor, err := p.Query(ctx, nil)
				if err != nil {
					t.Error(err)
					return
				}
				last := len(cursor.Columns()) - 1
				count, sum, lines := int64(0), int64(0), int64(0)
				for cursor.Next() {
					n, _ := cursor.Cell(last).Int64()
					sum += n
					n, _ = cursor.Cell(last - 1).Int64()
					count += n
					lines++
				}
				cursor.Close()
				if strings.HasPrefix(statement, "SELECT id") {
					count = lines
				}
				if count != accounts || sum != accounts*100 {
					t.Errorf("%s: %d accounts hold %d", statement, count, sum)
					return
				}
			}
		})
	}
	group.Wait()
	done.Store(true)
	readers.Wait()
}

// TestVRS1AfterAlterTable changes the columns of a table that has a columnar
// copy and rows changed since.
func TestVRS1AfterAlterTable(t *testing.T) {
	ctx := context.Background()
	db, err := Open(filepath.Join(t.TempDir(), "alter.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	session, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	ask := func(statement string) string {
		t.Helper()
		p, err := session.Prepare(ctx, statement)
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		defer p.Close()
		cursor, err := p.Query(ctx, nil)
		if err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
		defer cursor.Close()
		var out strings.Builder
		for cursor.Next() {
			for column := range cursor.Columns() {
				cell := cursor.Cell(column)
				fmt.Fprintf(&out, "%s ", cell.AppendJSON(nil))
			}
		}
		return strings.TrimSpace(out.String())
	}
	for _, step := range []struct{ run, query, want string }{
		{`CREATE TABLE a (id BIGINT PRIMARY KEY, x BIGINT, y BIGINT, z TEXT)`, ``, ``},
		{`INSERT INTO a VALUES (1, 10, 100, 'a'), (2, 20, 200, 'b'), (3, 30, 300, 'c')`, `SELECT SUM(x), SUM(y), MAX(z) FROM a`, `60 600 "c"`},
		{`UPDATE a SET x = 11 WHERE id = 1`, `SELECT SUM(x), SUM(y), MAX(z) FROM a`, `61 600 "c"`},
		{`ALTER TABLE a DROP COLUMN x`, `SELECT SUM(y), MAX(z) FROM a`, `600 "c"`},
		{`INSERT INTO a VALUES (4, 400, 'd')`, `SELECT SUM(y), MAX(z) FROM a`, `1000 "d"`},
		{`ALTER TABLE a ADD COLUMN x TEXT`, `SELECT COUNT(*), COUNT(x), SUM(y) FROM a`, `4 0 1000`},
		{`UPDATE a SET x = 'new' WHERE id = 2`, `SELECT MAX(x), COUNT(x), SUM(y) FROM a`, `"new" 1 1000`},
		{`ALTER TABLE a RENAME COLUMN y TO w`, `SELECT SUM(w), MIN(w) FROM a`, `1000 100`},
		{`UPDATE a SET w = 1 WHERE id = 1`, `SELECT SUM(w), MIN(w), MAX(x) FROM a`, `901 1 "new"`},
		{`ALTER TABLE a ADD COLUMN v BIGINT DEFAULT 7`, `SELECT SUM(v), COUNT(v) FROM a`, `28 4`},
		{`TRUNCATE a`, `SELECT COUNT(*), SUM(v) FROM a`, `0 null`},
		{`INSERT INTO a (id, w, v) VALUES (9, 5, 3)`, `SELECT COUNT(*), SUM(v), MAX(w) FROM a`, `1 3 5`},
	} {
		if _, err := session.Exec(ctx, step.run); err != nil {
			t.Fatalf("%s: %v", step.run, err)
		}
		for range 2 {
			if step.query == "" {
				break
			}
			if got := ask(step.query); got != step.want {
				t.Fatalf("after %s: %s = %s, want %s", step.run, step.query, got, step.want)
			}
		}
	}
}

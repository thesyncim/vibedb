package vibedb_test

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

func TestDenseSecondaryIndexReopenAndRewrite(t *testing.T) {
	for _, step := range []int{1, 10007} {
		t.Run(fmt.Sprintf("step%d", step), func(t *testing.T) { checkDenseRewrite(t, step) })
	}
}
func checkDenseRewrite(t *testing.T, step int) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "dense")
	open := func() *vibedb.Session {
		db, err := vibedb.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	exec := func(q string, args ...any) {
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE TABLE scores(id INTEGER PRIMARY KEY,team TEXT NOT NULL)")
	exec("CREATE INDEX scores_by_team ON scores(team)")
	const n = 2048
	labelFor := func(i int) string { return fmt.Sprintf("%04x", i*step%n) }
	for i := 0; i < n; i += 64 {
		args := make([]any, 128)
		for j := 0; j < 64; j++ {
			args[2*j] = i + j + 1
			args[2*j+1] = labelFor(i + j)
		}
		exec("INSERT INTO scores(id,team) VALUES (?,?)"+strings.Repeat(",(?,?)", 63), args...)
	}
	reopen := func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = open()
	}
	check := func(label string, want ...int64) {
		rows, err := db.Query(ctx, "SELECT id FROM scores WHERE team=? ORDER BY id", label)
		if err != nil {
			t.Fatal(err)
		}

		i := 0
		for rows.Next() {
			x, ok := rows.Cell(0).Int64()
			if !ok || i >= len(want) || x != want[i] {
				t.Fatalf("%s row %d got %d want %v", label, i, x, want)
			}
			i++
		}
		if err := rows.Close(); err != nil || i != len(want) {
			t.Fatalf("%s count %d want %v err %v", label, i, want, err)
		}
	}
	reopen()
	for i := 0; i < n; i++ {
		check(labelFor(i), int64(i+1))
	}
	exec("UPDATE scores SET team=? WHERE id=?", labelFor(256), 1)
	exec("DELETE FROM scores WHERE id=?", 511)
	exec("INSERT INTO scores(id,team) VALUES (?,?)", 511, "new-key")
	for range 2 {
		check(labelFor(0))
		check(labelFor(256), 1, 257)
		check(labelFor(510))
		check("new-key", 511)
		check(labelFor(2047), 2048)
		reopen()
	}
}

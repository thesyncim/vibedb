package driver

import (
	stdsql "database/sql"
	"slices"
	"testing"
)

func TestJoinedReturningAllModes(t *testing.T) {
	for _, mode := range []string{"memory", "file", "file_tx", "temp", "perm_with_temp"} {
		t.Run(mode, func(t *testing.T) {
			db := openParityDB(t, func() string {
				if mode == "memory" {
					return "memory"
				}
				return "file"
			}())
			db.SetMaxOpenConns(1)
			dstDDL := `CREATE TABLE dst (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)`
			srcDDL := `CREATE TABLE src (id INTEGER PRIMARY KEY, delta INTEGER, tag TEXT)`
			if mode == "temp" {
				dstDDL = `CREATE TEMP TABLE dst (id INTEGER PRIMARY KEY, val INTEGER, note TEXT)`
				srcDDL = `CREATE TEMP TABLE src (id INTEGER PRIMARY KEY, delta INTEGER, tag TEXT)`
			} else if mode == "perm_with_temp" {
				srcDDL = `CREATE TEMP TABLE src (id INTEGER PRIMARY KEY, delta INTEGER, tag TEXT)`
			}
			for _, q := range []string{
				dstDDL,
				srcDDL,
				`INSERT INTO dst (id, val, note) VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')`,
				`INSERT INTO src (id, delta, tag) VALUES (1, 5, 'x'), (3, -2, 'z')`,
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(q, err)
				}
			}

			var runner interface {
				Query(string, ...any) (*stdsql.Rows, error)
				Exec(string, ...any) (stdsql.Result, error)
			} = db
			var tx *stdsql.Tx
			if mode == "file_tx" {
				var err error
				tx, err = db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				runner = tx
			}

			// 1. UPDATE ... FROM ... RETURNING *
			rows, err := runner.Query(`UPDATE dst AS t SET val = t.val + s.delta FROM src AS s WHERE t.id = s.id RETURNING *`)
			if err != nil {
				t.Fatalf("UPDATE FROM RETURNING *: %v", err)
			}
			cols, err := rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
				rows.Close()
				t.Fatalf("UPDATE * cols = %v, %v", cols, err)
			}
			type updRow struct {
				id, val, sid, delta int
				note, tag           string
			}
			var gotUpd []updRow
			for rows.Next() {
				var r updRow
				if err := rows.Scan(&r.id, &r.val, &r.note, &r.sid, &r.delta, &r.tag); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				gotUpd = append(gotUpd, r)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			wantUpd := []updRow{
				{1, 15, 1, 5, "a", "x"},
				{3, 28, 3, -2, "c", "z"},
			}
			if !slices.Equal(gotUpd, wantUpd) {
				t.Fatalf("UPDATE * rows = %+v, want %+v", gotUpd, wantUpd)
			}

			// 2. UPDATE ... FROM ... RETURNING s.*, expressions, aliases
			rows, err = runner.Query(`UPDATE dst AS t SET val = t.val + 1 FROM src AS s WHERE t.id = s.id RETURNING s.*, t.val + s.delta AS sum_val, s.tag AS src_tag`)
			if err != nil {
				t.Fatalf("UPDATE FROM RETURNING s.*, expr: %v", err)
			}
			cols, err = rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "delta", "tag", "sum_val", "src_tag"}) {
				rows.Close()
				t.Fatalf("UPDATE s.* cols = %v, %v", cols, err)
			}
			var count int
			for rows.Next() {
				var sid, delta, sum int
				var tag, srcTag string
				if err := rows.Scan(&sid, &delta, &tag, &sum, &srcTag); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				if sid == 1 && (delta != 5 || tag != "x" || sum != 21 || srcTag != "x") {
					rows.Close()
					t.Fatalf("row 1 = (%d,%d,%q,%d,%q)", sid, delta, tag, sum, srcTag)
				}
				if sid == 3 && (delta != -2 || tag != "z" || sum != 27 || srcTag != "z") {
					rows.Close()
					t.Fatalf("row 3 = (%d,%d,%q,%d,%q)", sid, delta, tag, sum, srcTag)
				}
				count++
			}
			rows.Close()
			if count != 2 {
				t.Fatalf("UPDATE s.* count = %d, want 2", count)
			}

			// 3. UPDATE ... FROM ... RETURNING t.*, s.* (overlapping id column)
			rows, err = runner.Query(`UPDATE dst AS t SET note = s.tag FROM src AS s WHERE t.id = s.id RETURNING t.*, s.*`)
			if err != nil {
				t.Fatalf("UPDATE FROM RETURNING t.*, s.*: %v", err)
			}
			cols, err = rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
				rows.Close()
				t.Fatalf("UPDATE t.*, s.* cols = %v, %v", cols, err)
			}
			rows.Close()

			// 4. DELETE ... USING ... RETURNING * (with aliases/expressions tested next)
			rows, err = runner.Query(`DELETE FROM dst AS t USING src AS s WHERE t.id = s.id RETURNING t.id, t.val, s.delta AS del_delta, s.tag, t.val + s.delta AS total`)
			if err != nil {
				t.Fatalf("DELETE USING RETURNING expr: %v", err)
			}
			cols, err = rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "val", "del_delta", "tag", "total"}) {
				rows.Close()
				t.Fatalf("DELETE expr cols = %v, %v", cols, err)
			}
			type delRow struct {
				id, val, delta, total int
				tag                   string
			}
			var gotDel []delRow
			for rows.Next() {
				var r delRow
				if err := rows.Scan(&r.id, &r.val, &r.delta, &r.tag, &r.total); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				gotDel = append(gotDel, r)
			}
			rows.Close()
			wantDel := []delRow{
				{1, 16, 5, 21, "x"},
				{3, 29, -2, 27, "z"},
			}
			if !slices.Equal(gotDel, wantDel) {
				t.Fatalf("DELETE expr rows = %+v, want %+v", gotDel, wantDel)
			}

			// 5. Re-insert and test DELETE ... USING ... RETURNING * and s.*
			if _, err := runner.Exec(`INSERT INTO dst (id, val, note) VALUES (1, 100, 'r1'), (3, 300, 'r3')`); err != nil {
				t.Fatal(err)
			}
			rows, err = runner.Query(`DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND t.id = 1 RETURNING *`)
			if err != nil {
				t.Fatalf("DELETE USING RETURNING *: %v", err)
			}
			cols, err = rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "val", "note", "id", "delta", "tag"}) {
				rows.Close()
				t.Fatalf("DELETE * cols = %v, %v", cols, err)
			}
			if !rows.Next() {
				rows.Close()
				t.Fatal("DELETE * returned 0 rows")
			}
			var id, val, sid, delta int
			var note, tag string
			if err := rows.Scan(&id, &val, &note, &sid, &delta, &tag); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			rows.Close()
			if id != 1 || val != 100 || note != "r1" || sid != 1 || delta != 5 || tag != "x" {
				t.Fatalf("DELETE * row = (%d,%d,%q,%d,%d,%q)", id, val, note, sid, delta, tag)
			}

			rows, err = runner.Query(`DELETE FROM dst AS t USING src AS s WHERE t.id = s.id AND t.id = 3 RETURNING s.*`)
			if err != nil {
				t.Fatalf("DELETE USING RETURNING s.*: %v", err)
			}
			cols, err = rows.Columns()
			if err != nil || !slices.Equal(cols, []string{"id", "delta", "tag"}) {
				rows.Close()
				t.Fatalf("DELETE s.* cols = %v, %v", cols, err)
			}
			if !rows.Next() || rows.Scan(&sid, &delta, &tag) != nil || sid != 3 || delta != -2 || tag != "z" {
				rows.Close()
				t.Fatalf("DELETE s.* row = (%d,%d,%q), err=%v", sid, delta, tag, rows.Err())
			}
			rows.Close()

			// 6. Zero-row DELETE ... USING ... RETURNING *
			rows, err = runner.Query(`DELETE FROM dst AS t USING src AS s WHERE t.id = s.id RETURNING *`)
			if err != nil {
				t.Fatalf("0-row DELETE USING RETURNING *: %v", err)
			}
			if rows.Next() {
				rows.Close()
				t.Fatal("expected 0 rows")
			}
			rows.Close()

			if tx != nil {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

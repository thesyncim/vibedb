package driver

import (
	"database/sql"
	"fmt"
	"testing"
)

// ON CONFLICT DO NOTHING without a target arbitrates every unique index, not
// only the primary key: a row that collides on any of them is skipped.
func TestConflictDoNothingWithoutTargetUsesEveryUniqueIndex(t *testing.T) {
	for _, engine := range []string{"memory", "file"} {
		for _, explicit := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/tx=%t", engine, explicit), func(t *testing.T) {
				for _, tc := range []struct{ name, seed, insert, want string }{
					{"stored row", `INSERT INTO u VALUES (1, 'a')`, `INSERT INTO u VALUES (2, 'a')`, "1:a "},
					{"second row", `INSERT INTO u VALUES (1, 'a')`, `INSERT INTO u VALUES (2, 'b'), (3, 'a'), (4, 'c')`, "1:a 2:b 4:c "},
					{"empty table", ``, `INSERT INTO u VALUES (1, 'a'), (2, 'a')`, "1:a "},
					{"skipped row claims nothing", `INSERT INTO u VALUES (1, 'a')`, `INSERT INTO u VALUES (1, 'b'), (2, 'b')`, "1:a 2:b "},
					{"repeated key", `INSERT INTO u VALUES (1, 'a')`, `INSERT INTO u VALUES (2, 'a'), (2, 'b')`, "1:a 2:b "},
					{"null", `INSERT INTO u VALUES (1, NULL)`, `INSERT INTO u VALUES (2, NULL), (3, NULL)`, "1:NULL 2:NULL 3:NULL "},
				} {
					t.Run(tc.name, func(t *testing.T) {
						db := openParityDB(t, engine)
						if _, err := db.Exec(`CREATE TABLE u (id INTEGER PRIMARY KEY, code TEXT UNIQUE)`); err != nil {
							t.Fatal(err)
						}
						if tc.seed != "" {
							if _, err := db.Exec(tc.seed); err != nil {
								t.Fatal(err)
							}
						}
						if explicit {
							tx, err := db.Begin()
							if err != nil {
								t.Fatal(err)
							}
							defer tx.Rollback()
							if _, err := tx.Exec(tc.insert + ` ON CONFLICT DO NOTHING`); err != nil {
								t.Errorf("insert: %v", err)
							}
							if err := tx.Commit(); err != nil {
								t.Errorf("commit: %v", err)
							}
						} else if _, err := db.Exec(tc.insert + ` ON CONFLICT DO NOTHING`); err != nil {
							t.Errorf("insert: %v", err)
						}
						rows, err := db.Query(`SELECT id, code FROM u ORDER BY id`)
						if err != nil {
							t.Fatal(err)
						}
						defer rows.Close()
						got := ""
						for rows.Next() {
							var id int
							var code sql.NullString
							if err := rows.Scan(&id, &code); err != nil {
								t.Fatal(err)
							}
							if !code.Valid {
								code.String = "NULL"
							}
							got += fmt.Sprintf("%d:%s ", id, code.String)
						}
						if got != tc.want {
							t.Errorf("rows = %q, want %q", got, tc.want)
						}
					})
				}
			})
		}
	}
}

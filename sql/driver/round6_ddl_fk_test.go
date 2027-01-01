package driver

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

type round6StoreMode struct {
	name   string
	clause string
	memory bool
}

var round6StoreModes = []round6StoreMode{
	{name: "durable"},
	{name: "columnar", clause: " USING columnar"},
	{name: "memory", memory: true},
}

func openRound6DB(t *testing.T, mode round6StoreMode) (*sql.DB, string, func() *sql.DB) {
	t.Helper()
	if mode.memory {
		db := OpenMemory()
		t.Cleanup(func() { _ = db.Close() })
		return db, "", nil
	}
	dbPath := filepath.Join(t.TempDir(), "round6.vdb")
	open := func() *sql.DB {
		db, err := sql.Open("vibedb", dbPath)
		if err != nil {
			t.Fatalf("open %s: %v", dbPath, err)
		}
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	return open(), dbPath, open
}

func TestRound6AlterColumnTypeUsing(t *testing.T) {
	for _, mode := range round6StoreModes {
		t.Run(mode.name, func(t *testing.T) {
			for _, inTx := range []bool{false, true} {
				subName := "autocommit"
				if inTx {
					subName = "tx"
				}
				t.Run(subName, func(t *testing.T) {
					db, _, reopen := openRound6DB(t, mode)
					mustExec := func(q string) {
						t.Helper()
						if _, err := db.Exec(q); err != nil {
							t.Fatalf("%s: %v", q, err)
						}
					}
					execDDL := func(q string) error {
						if !inTx {
							_, err := db.Exec(q)
							return err
						}
						tx, err := db.Begin()
						if err != nil {
							return err
						}
						if _, err := tx.Exec(q); err != nil {
							_ = tx.Rollback()
							return err
						}
						return tx.Commit()
					}

					mustExec(`CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT UNIQUE)` + mode.clause)
					mustExec(`INSERT INTO parents (id, code) VALUES (1, 'A'), (2, 'B')`)
					if mode.memory {
						// Memory backend intentionally forbids ALTER on tables participating in memory FKs.
						mustExec(`CREATE TABLE items (
							id INTEGER PRIMARY KEY,
							label TEXT NOT NULL,
							score INTEGER CHECK (score > 0),
							uniq_tag TEXT UNIQUE,
							p_id INTEGER
						)` + mode.clause)
					} else {
						mustExec(`CREATE TABLE items (
							id INTEGER PRIMARY KEY,
							label TEXT NOT NULL,
							score INTEGER CHECK (score > 0),
							uniq_tag TEXT UNIQUE,
							p_id INTEGER REFERENCES parents(id)
						)` + mode.clause)
					}
					mustExec(`INSERT INTO items (id, label, score, uniq_tag, p_id) VALUES (1, 'alpha', 10, 'u1', 1), (2, 'beta', 20, 'u2', 2)`)

					// Same-type USING must NOT be short-circuited.
					if err := execDDL(`ALTER TABLE items ALTER COLUMN label TYPE TEXT USING (label || '_v2')`); err != nil {
						t.Fatalf("same-type USING: %v", err)
					}
					var gotLabel string
					if err := db.QueryRow(`SELECT label FROM items WHERE id = 1`).Scan(&gotLabel); err != nil || gotLabel != "alpha_v2" {
						t.Fatalf("label after same-type USING = (%q, %v), want alpha_v2", gotLabel, err)
					}

					// Cross-type USING.
					if err := execDDL(`ALTER TABLE items ALTER COLUMN score TYPE TEXT USING ('s_' || score::TEXT)`); err == nil {
						// Expected to fail CHECK (score > 0) or succeed only if check rejects non-numeric.
						// Reset for clean cross-type check on a separate column.
						t.Fatalf("expected CHECK failure changing numeric score to 's_10', got nil")
					}
					mustExec(`CREATE TABLE conv (id INTEGER PRIMARY KEY, raw TEXT, num INTEGER)` + mode.clause)
					mustExec(`INSERT INTO conv (id, raw, num) VALUES (1, 'hello', 5), (2, 'world!', 7)`)
					if err := execDDL(`ALTER TABLE conv ALTER COLUMN raw TYPE INTEGER USING (length(raw))`); err != nil {
						t.Fatalf("cross-type TEXT->INTEGER USING: %v", err)
					}
					var rawLen int64
					if err := db.QueryRow(`SELECT raw FROM conv WHERE id = 2`).Scan(&rawLen); err != nil || rawLen != 6 {
						t.Fatalf("raw after length USING = (%d, %v), want 6", rawLen, err)
					}
					if err := execDDL(`ALTER TABLE conv ALTER COLUMN num TYPE TEXT USING ('n_' || num::TEXT)`); err != nil {
						t.Fatalf("cross-type INTEGER->TEXT USING: %v", err)
					}
					var numText string
					if err := db.QueryRow(`SELECT num FROM conv WHERE id = 1`).Scan(&numText); err != nil || numText != "n_5" {
						t.Fatalf("num after text USING = (%q, %v), want n_5", numText, err)
					}

					// CHECK violation via USING must fail and preserve original rows.
					if err := execDDL(`ALTER TABLE items ALTER COLUMN score TYPE INTEGER USING (-score)`); err == nil {
						t.Fatalf("expected CHECK violation on negative score USING")
					}
					var score int64
					if err := db.QueryRow(`SELECT score FROM items WHERE id = 1`).Scan(&score); err != nil || score != 10 {
						t.Fatalf("score after rejected CHECK USING = (%d, %v), want 10", score, err)
					}

					// UNIQUE violation via USING must fail and preserve original rows.
					if err := execDDL(`ALTER TABLE items ALTER COLUMN uniq_tag TYPE TEXT USING ('same')`); err == nil {
						t.Fatalf("expected UNIQUE violation on constant USING")
					}
					var tag string
					if err := db.QueryRow(`SELECT uniq_tag FROM items WHERE id = 2`).Scan(&tag); err != nil || tag != "u2" {
						t.Fatalf("uniq_tag after rejected UNIQUE USING = (%q, %v), want u2", tag, err)
					}

					if !mode.memory {
						// Outgoing FK violation via USING must fail and preserve original rows.
						if err := execDDL(`ALTER TABLE items ALTER COLUMN p_id TYPE INTEGER USING (p_id + 99)`); err == nil {
							t.Fatalf("expected outgoing FK violation on USING")
						}
						var pid int64
						if err := db.QueryRow(`SELECT p_id FROM items WHERE id = 1`).Scan(&pid); err != nil || pid != 1 {
							t.Fatalf("p_id after rejected outgoing FK USING = (%d, %v), want 1", pid, err)
						}

						// Incoming FK violation via USING must fail and preserve original rows.
						if err := execDDL(`ALTER TABLE parents ALTER COLUMN id TYPE INTEGER USING (id + 100)`); err == nil {
							t.Fatalf("expected incoming FK violation on USING")
						}
						var parentID int64
						if err := db.QueryRow(`SELECT id FROM parents WHERE code = 'A'`).Scan(&parentID); err != nil || parentID != 1 {
							t.Fatalf("parent id after rejected incoming FK USING = (%d, %v), want 1", parentID, err)
						}
					}

					// PK column USING rewrite re-keys rows and rejects duplicate PKs.
					if err := execDDL(`ALTER TABLE conv ALTER COLUMN id TYPE INTEGER USING (1)`); err == nil {
						t.Fatalf("expected duplicate PK error on USING")
					}
					if err := execDDL(`ALTER TABLE conv ALTER COLUMN id TYPE INTEGER USING (id + 10)`); err != nil {
						t.Fatalf("PK USING id+10: %v", err)
					}
					if err := db.QueryRow(`SELECT raw FROM conv WHERE id = 12`).Scan(&rawLen); err != nil || rawLen != 6 {
						t.Fatalf("conv id=12 after PK USING = (%d, %v), want 6", rawLen, err)
					}

					if reopen != nil {
						if err := db.Close(); err != nil {
							t.Fatal(err)
						}
						db = reopen()
						if err := db.QueryRow(`SELECT label FROM items WHERE id = 1`).Scan(&gotLabel); err != nil || gotLabel != "alpha_v2" {
							t.Fatalf("after reopen label = (%q, %v), want alpha_v2", gotLabel, err)
						}
						if err := db.QueryRow(`SELECT raw FROM conv WHERE id = 12`).Scan(&rawLen); err != nil || rawLen != 6 {
							t.Fatalf("after reopen conv id=12 = (%d, %v), want 6", rawLen, err)
						}
					}
				})
			}
		})
	}
}

func TestRound6DropColumnDependenciesAndCleanup(t *testing.T) {
	for _, mode := range round6StoreModes {
		t.Run(mode.name, func(t *testing.T) {
			for _, inTx := range []bool{false, true} {
				subName := "autocommit"
				if inTx {
					subName = "tx"
				}
				t.Run(subName, func(t *testing.T) {
					db, _, reopen := openRound6DB(t, mode)
					mustExec := func(q string) {
						t.Helper()
						if _, err := db.Exec(q); err != nil {
							t.Fatalf("%s: %v", q, err)
						}
					}
					execDDL := func(q string) error {
						if !inTx {
							_, err := db.Exec(q)
							return err
						}
						tx, err := db.Begin()
						if err != nil {
							return err
						}
						if _, err := tx.Exec(q); err != nil {
							_ = tx.Rollback()
							return err
						}
						return tx.Commit()
					}

					mustExec(`CREATE TABLE p (id INTEGER PRIMARY KEY, code TEXT UNIQUE)` + mode.clause)
					if mode.memory {
						mustExec(`CREATE TABLE c (
							id INTEGER PRIMARY KEY,
							p_id INTEGER,
							a INTEGER,
							b INTEGER,
							solo_uniq INTEGER UNIQUE,
							solo_chk INTEGER CHECK (solo_chk > 0),
							CHECK (a < b),
							UNIQUE (a, b)
						)` + mode.clause)
					} else {
						mustExec(`CREATE TABLE c (
							id INTEGER PRIMARY KEY,
							p_id INTEGER REFERENCES p(id),
							a INTEGER,
							b INTEGER,
							solo_uniq INTEGER UNIQUE,
							solo_chk INTEGER CHECK (solo_chk > 0),
							CHECK (a < b),
							UNIQUE (a, b)
						)` + mode.clause)
					}
					mustExec(`CREATE TABLE comp (k1 INTEGER, k2 INTEGER, v TEXT, PRIMARY KEY (k1, k2))` + mode.clause)
					mustExec(`INSERT INTO p (id, code) VALUES (1, 'x')`)
					mustExec(`INSERT INTO c (id, p_id, a, b, solo_uniq, solo_chk) VALUES (1, 1, 1, 10, 42, 5)`)

					if !mode.memory {
						// Reject outgoing FK column drop (including inside tx).
						if err := execDDL(`ALTER TABLE c DROP COLUMN p_id`); !errors.Is(err, ErrDependentObjects) {
							t.Fatalf("drop outgoing FK col err = %v, want ErrDependentObjects", err)
						}
						// Reject incoming FK referenced column drop.
						if err := execDDL(`ALTER TABLE p DROP COLUMN id`); !errors.Is(err, ErrDependentObjects) {
							t.Fatalf("drop incoming FK col err = %v, want ErrDependentObjects", err)
						}
					}
					// Reject non-first composite PK column drop (including inside tx).
					wantPKErr := ErrDependentObjects
					if mode.memory {
						wantPKErr = ErrInvalidTableDefinition
					}
					if err := execDDL(`ALTER TABLE comp DROP COLUMN k2`); !errors.Is(err, wantPKErr) {
						t.Fatalf("drop composite PK col k2 err = %v, want %v", err, wantPKErr)
					}
					// Reject multi-column CHECK / UNIQUE dependency.
					if err := execDDL(`ALTER TABLE c DROP COLUMN a`); !errors.Is(err, ErrDependentObjects) {
						t.Fatalf("drop multi-col CHECK/UNIQUE col err = %v, want ErrDependentObjects", err)
					}
					// Auto-drop single-column UNIQUE and single-column CHECK, then re-add with same name.
					if err := execDDL(`ALTER TABLE c DROP COLUMN solo_uniq`); err != nil {
						t.Fatalf("drop solo_uniq: %v", err)
					}
					if err := execDDL(`ALTER TABLE c DROP COLUMN solo_chk`); err != nil {
						t.Fatalf("drop solo_chk: %v", err)
					}
					if err := execDDL(`ALTER TABLE c ADD COLUMN solo_uniq INTEGER`); err != nil {
						t.Fatalf("re-add solo_uniq: %v", err)
					}
					if err := execDDL(`ALTER TABLE c ADD COLUMN solo_chk INTEGER`); err != nil {
						t.Fatalf("re-add solo_chk: %v", err)
					}
					// Verify no phantom UNIQUE or CHECK remains.
					mustExec(`INSERT INTO c (id, p_id, a, b, solo_uniq, solo_chk) VALUES (2, 1, 2, 20, 42, -99)`)
					mustExec(`INSERT INTO c (id, p_id, a, b, solo_uniq, solo_chk) VALUES (3, 1, 3, 30, 42, -100)`)

					if reopen != nil {
						if err := db.Close(); err != nil {
							t.Fatal(err)
						}
						db = reopen()
						mustExec(`INSERT INTO c (id, p_id, a, b, solo_uniq, solo_chk) VALUES (4, 1, 4, 40, 42, -101)`)
					}
				})
			}
		})
	}
}

func TestRound6TxForeignKeyStrictnessAndRenameColumn(t *testing.T) {
	for _, mode := range round6StoreModes {
		t.Run(mode.name, func(t *testing.T) {
			db, _, reopen := openRound6DB(t, mode)
			mustExec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			mustExec(`CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT UNIQUE)` + mode.clause)
			mustExec(`CREATE TABLE children (id INTEGER PRIMARY KEY, p_code TEXT, p_id INTEGER)` + mode.clause)
			mustExec(`INSERT INTO parents (id, code) VALUES (1, 'A'), (2, 'B')`)
			mustExec(`INSERT INTO children (id, p_code, p_id) VALUES (10, 'A', 1)`)

			// R6H4-P1-3: tx ADD CONSTRAINT FK rejects duplicate FK name & nonexistent columns.
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(`ALTER TABLE children ADD CONSTRAINT fk_p_code FOREIGN KEY (p_code) REFERENCES parents(code)`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("first tx ADD FK: %v", err)
			}
			if _, err := tx.Exec(`ALTER TABLE children ADD CONSTRAINT fk_p_code FOREIGN KEY (p_id) REFERENCES parents(id)`); !errors.Is(err, ErrConstraintExists) {
				_ = tx.Rollback()
				t.Fatalf("duplicate tx FK name err = %v, want ErrConstraintExists", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}

			tx2, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx2.Exec(`ALTER TABLE children ADD CONSTRAINT fk_bad_col FOREIGN KEY (missing_col) REFERENCES parents(code)`); !errors.Is(err, query.ErrUndefinedColumn) {
				_ = tx2.Rollback()
				t.Fatalf("nonexistent child col tx FK err = %v, want ErrUndefinedColumn", err)
			}
			_ = tx2.Rollback()

			tx3, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx3.Exec(`ALTER TABLE children ADD CONSTRAINT fk_bad_ref FOREIGN KEY (p_code) REFERENCES parents(missing_ref)`); !errors.Is(err, query.ErrUndefinedColumn) {
				_ = tx3.Rollback()
				t.Fatalf("nonexistent parent col tx FK err = %v, want ErrUndefinedColumn", err)
			}
			_ = tx3.Rollback()

			if mode.memory {
				// Memory backend intentionally forbids ALTER on tables participating in memory FKs.
				return
			}
			// Add valid FK, then rename referenced column inside a transaction (R6H4-P1-4).
			mustExec(`ALTER TABLE children ADD CONSTRAINT fk_p_code FOREIGN KEY (p_code) REFERENCES parents(code)`)
			mustExec(`CREATE TABLE self_ref (id INTEGER PRIMARY KEY, alt_key TEXT UNIQUE, parent_alt TEXT, FOREIGN KEY (parent_alt) REFERENCES self_ref(alt_key))` + mode.clause)
			mustExec(`INSERT INTO self_ref (id, alt_key, parent_alt) VALUES (1, 'root', NULL), (2, 'leaf', 'root')`)

			tx4, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx4.Exec(`ALTER TABLE parents RENAME COLUMN code TO code_v2`); err != nil {
				_ = tx4.Rollback()
				t.Fatalf("tx RENAME referenced col: %v", err)
			}
			if _, err := tx4.Exec(`ALTER TABLE self_ref RENAME COLUMN alt_key TO alt_key_v2`); err != nil {
				_ = tx4.Rollback()
				t.Fatalf("tx RENAME self-ref col: %v", err)
			}
			if err := tx4.Commit(); err != nil {
				t.Fatalf("commit tx RENAME: %v", err)
			}

			verify := func(extraID int) {
				t.Helper()
				if _, err := db.Exec(`INSERT INTO children (id, p_code, p_id) VALUES (11, 'MISSING', 1)`); !errors.Is(err, ErrForeignKeyViolation) {
					t.Fatalf("child insert with missing renamed parent code err = %v, want ErrForeignKeyViolation", err)
				}
				if _, err := db.Exec(`DELETE FROM parents WHERE code_v2 = 'A'`); !errors.Is(err, ErrForeignKeyViolation) {
					t.Fatalf("delete referenced parent after tx rename err = %v, want ErrForeignKeyViolation", err)
				}
				if _, err := db.Exec(`INSERT INTO children (id, p_code, p_id) VALUES (?, 'B', 2)`, extraID); err != nil {
					t.Fatalf("valid child insert after tx rename: %v", err)
				}
				if _, err := db.Exec(`DELETE FROM self_ref WHERE alt_key_v2 = 'root'`); !errors.Is(err, ErrForeignKeyViolation) {
					t.Fatalf("delete self_ref parent after tx rename err = %v, want ErrForeignKeyViolation", err)
				}
			}
			verify(12)

			if reopen != nil {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = reopen()
				verify(13)
			}
		})
	}
}

func TestRound6FKSetDefaultVolatilePerRow(t *testing.T) {
	for _, mode := range round6StoreModes {
		t.Run(mode.name, func(t *testing.T) {
			db, _, _ := openRound6DB(t, mode)
			mustExec := func(q string) {
				t.Helper()
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}

			mustExec(`CREATE SEQUENCE fk_def_seq START WITH 100`)
			mustExec(`CREATE TABLE parents (id INTEGER PRIMARY KEY)` + mode.clause)
			mustExec(`CREATE TABLE children (
				id INTEGER PRIMARY KEY,
				p_id INTEGER DEFAULT nextval('fk_def_seq') REFERENCES parents(id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT
			)` + mode.clause)
			mustExec(`INSERT INTO parents (id) VALUES (1), (2), (100), (101), (102), (103), (104), (105)`)
			mustExec(`INSERT INTO children (id, p_id) VALUES (1, 1), (2, 1), (3, 1), (4, 2), (5, 2), (6, 2)`)

			// ON DELETE SET DEFAULT must evaluate nextval once per child row.
			mustExec(`DELETE FROM parents WHERE id = 1`)
			rows, err := db.Query(`SELECT p_id FROM children WHERE id IN (1, 2, 3) ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			var delVals []int64
			for rows.Next() {
				var v int64
				if err := rows.Scan(&v); err != nil {
					t.Fatal(err)
				}
				delVals = append(delVals, v)
			}
			_ = rows.Close()
			if !slices.Equal(delVals, []int64{100, 101, 102}) {
				t.Fatalf("ON DELETE SET DEFAULT nextval = %v, want [100 101 102]", delVals)
			}

			// ON UPDATE SET DEFAULT must also evaluate nextval once per child row.
			mustExec(`UPDATE parents SET id = 99 WHERE id = 2`)
			rows2, err := db.Query(`SELECT p_id FROM children WHERE id IN (4, 5, 6) ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			var updVals []int64
			for rows2.Next() {
				var v int64
				if err := rows2.Scan(&v); err != nil {
					t.Fatal(err)
				}
				updVals = append(updVals, v)
			}
			_ = rows2.Close()
			if !slices.Equal(updVals, []int64{103, 104, 105}) {
				t.Fatalf("ON UPDATE SET DEFAULT nextval = %v, want [103 104 105]", updVals)
			}
		})
	}
}

func TestRound6AlterRenameTableRollbackOnPersistFailure(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "rename_rollback.vdb")
	db, err := sql.Open("vibedb", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()

	if _, err := db.Exec(`CREATE TABLE p_orig (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE c_ref (id INTEGER PRIMARY KEY, p_id INTEGER REFERENCES p_orig(id))`); err != nil {
		t.Fatal(err)
	}
	rawConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()

	if err := rawConn.Raw(func(driverConn any) error {
		c := driverConn.(*conn)
		d := c.db
		d.mu.Lock()
		defer d.mu.Unlock()
		// Temporarily swap catalog path target to an uncreatable path under a regular file.
		savedDir := d.path
		blocker := filepath.Join(t.TempDir(), "blocker")
		f, err := os.Create(blocker)
		if err != nil {
			return err
		}
		_ = f.Close()
		d.path = filepath.Join(blocker, "nested", "catalog.json")
		tObj := d.tables.get("p_orig")
		altErr := d.alterRenameTableLocked(tObj, query.AlterTableDefinition{
			Table:   "p_orig",
			NewName: "p_new",
		})
		d.path = savedDir
		if altErr == nil {
			return errors.New("expected persistCatalogLocked failure")
		}
		if _, ok := d.tables.find("p_orig"); !ok {
			return errors.New("expected p_orig restored in d.tables")
		}
		if _, ok := d.tables.find("p_new"); ok {
			return errors.New("expected p_new removed from d.tables")
		}
		if d.catalog.Tables.get("p_orig") == nil || d.catalog.Tables.get("p_new") != nil {
			return errors.New("expected d.catalog.Tables restored")
		}
		cTbl := d.tables.get("c_ref")
		if len(cTbl.meta.ForeignKeys) != 1 || cTbl.meta.ForeignKeys[0].RefTable != "p_orig" {
			return errors.New("expected referencing FK RefTable restored to p_orig")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

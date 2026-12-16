// Package sqlitecheck runs SQLite's high-level SQLLogicTest scripts against
// SQLite and VibeDB. The SQLite driver belongs to the benchmark module only.
package sqlitecheck

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	slt "github.com/thesyncim/vibedb/internal/sqllogictest"
	"github.com/thesyncim/vibedb/sql/driver"
	_ "modernc.org/sqlite"
)

// SQLite SQLLogicTest, mirror commit c93ac416f05635ff5cc490009add936d9753d01d.
// Keep the corpus out of the checkout. See docs/development/testing-strategy.md.
func TestSQLiteSelects(t *testing.T) {
	dir := os.Getenv("VIBEDB_SQLITE_SELECT_DIR")
	if dir == "" {
		t.Skip("set VIBEDB_SQLITE_SELECT_DIR to the SQLite SQLLogicTest test directory")
	}
	for i, digest := range []string{
		"e93b83d64d06f78aee0e690455b6c604e86ad9a339f77d927a782cefb6b0e1d5",
		"a8ecc3d206c4d4b2cd6a154c18999e558ec97168cd7e327a4369e23aaf31be64",
		"d5c321683bfe903c9be95ebe80a8d23da4d8f4a39193b2087dbc34cb4e137623",
		"155ff6bb9bbf7c2dcf1e5659bb1688dec5dab58126f8dc66d23dcae6df43f59e",
		"049a5d0bf90999c56db2d5880ef28febdc88906526f87069cc96af9f84c99869",
	} {
		name := fmt.Sprintf("select%d", i+1)
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, name+".test")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
				t.Fatalf("unexpected SHA-256 for %s", path)
			}
			script, err := slt.ParseBytes(path, data)
			if err != nil {
				t.Fatal(err)
			}
			check(t, script, "SQLite", slt.Options{OpenDB: sqliteDB, Dialects: []string{"sqlite"}})
			if t.Failed() {
				return
			}
			// The fourth and fifth files omit INSERT column lists. This changes
			// setup only and leaves every query and expected result byte-identical.
			if i >= 3 {
				explicitColumns(t, script, i == 3)
			}
			check(t, script, "VibeDB memory", slt.Options{OpenDB: memoryDB})
			check(t, script, "VibeDB file", slt.Options{})
		})
	}
}

func sqliteDB(context.Context) (*sql.DB, func() error, error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, nil, err
	}
	return db, db.Close, nil
}

func memoryDB(context.Context) (*sql.DB, func() error, error) {
	db := driver.OpenMemory()
	return db, db.Close, nil
}

func explicitColumns(t *testing.T, script *slt.Script, wide bool) {
	t.Helper()
	n := 0
	for i := range script.Records {
		rec := &script.Records[i]
		if rec.Kind != slt.RecordStatement || !strings.HasPrefix(rec.SQL, "INSERT INTO t") {
			continue
		}
		table, values, ok := strings.Cut(rec.SQL, " VALUES(")
		if !ok {
			t.Fatalf("unrecognized setup at %s:%d", script.File, rec.Line)
		}
		id := strings.TrimPrefix(table, "INSERT INTO t")
		cols := []string{"a" + id, "b" + id}
		if wide {
			cols = append(cols, "c"+id, "d"+id, "e"+id)
		}
		cols = append(cols, "x"+id)
		rec.SQL = table + "(" + strings.Join(cols, ",") + ") VALUES(" + values
		n++
	}
	t.Logf("added column lists to %d setup statements", n)
}

func check(t *testing.T, script *slt.Script, engine string, opts slt.Options) {
	t.Helper()
	// Count the entire bounded script even when an early statement fails.
	// Report the first example of each failure type to keep CI logs small.
	opts.MaxFailures = len(script.Records)
	report, err := slt.NewRunner(opts).RunScript(t.Context(), script)
	if report == nil || err != nil && len(report.Failures) == 0 {
		t.Fatalf("%s: %v", engine, err)
	}
	t.Logf("%s ran %d setup statements and %d queries with %d failures", engine, report.Statements, report.Queries, len(report.Failures))
	if report.Halted || report.Skipped != 0 {
		t.Errorf("%s halted=%t skipped=%d", engine, report.Halted, report.Skipped)
	}
	failures := make(map[string]int)
	for _, f := range report.Failures {
		if failures[f.Message] == 0 {
			t.Errorf("%s: %s", engine, f.Error())
		}
		failures[f.Message]++
	}
	if len(failures) > 0 {
		t.Logf("%s failure counts %v", engine, failures)
	}
}

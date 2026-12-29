package sqllogictest

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func TestSQLLogicTestEmbeddedCorpus(t *testing.T) {
	files, err := EmbeddedFiles()
	if err != nil {
		t.Fatalf("list embedded corpus: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("embedded corpus is empty")
	}

	runner := NewRunner(Options{})
	for _, file := range files {
		file := file
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()
			data, err := fs.ReadFile(EmbeddedCorpus, file)
			if err != nil {
				t.Fatalf("read embedded %s: %v", file, err)
			}
			script, err := ParseBytes(file, data)
			if err != nil {
				t.Fatalf("parse %s: %v", file, err)
			}
			report, err := runner.RunScript(context.Background(), script)
			if err != nil {
				t.Fatalf("run %s failed:\n%v", file, err)
			}
			if report.Executed == 0 {
				t.Fatalf("%s executed 0 records", file)
			}
			t.Logf("%s: executed=%d (statements=%d, queries=%d), skipped=%d",
				file, report.Executed, report.Statements, report.Queries, report.Skipped)
		})
	}
}

func TestSQLLogicTestExternalCorpus(t *testing.T) {
	dir := strings.TrimSpace(os.Getenv("VIBEDB_SLT_DIR"))
	if dir == "" {
		t.Skip("VIBEDB_SLT_DIR not set; skipping external SQLLogicTest corpus")
	}
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat VIBEDB_SLT_DIR %q: %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("VIBEDB_SLT_DIR %q is not a directory", dir)
	}

	var files []string
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".test") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk VIBEDB_SLT_DIR %q: %v", dir, err)
	}
	if len(files) == 0 {
		t.Fatalf("no .test files found under VIBEDB_SLT_DIR %q", dir)
	}

	runner := NewRunner(Options{})
	for _, path := range files {
		path := path
		rel, relErr := filepath.Rel(dir, path)
		if relErr != nil {
			rel = path
		}
		t.Run(filepath.ToSlash(rel), func(t *testing.T) {
			t.Parallel()
			if _, err := runner.RunFile(context.Background(), path); err != nil {
				t.Fatalf("%v", err)
			}
		})
	}
}

func TestParserSpecDirectivesAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("valid_full_spec", func(t *testing.T) {
		t.Parallel()
		src := `
# Header comment
hash-threshold 25

skipif mysql
onlyif vibedb
statement ok
CREATE TABLE t (id INT PRIMARY KEY, v TEXT)

statement error already exists|duplicate
CREATE TABLE t (id INT PRIMARY KEY)

# Single-value-per-line literal format
query IT rowsort lbl1
SELECT id, v FROM t
----
1
hello
2
(empty)

# Hash format
query I nosort lbl2
SELECT id FROM t ORDER BY id
----
2 values hashing to 60b725f10c9c85c70d97880dfe8191b3

halt

this trailing garbage after halt must be ignored
`
		script, err := ParseBytes("valid.test", []byte(src))
		if err != nil {
			t.Fatalf("ParseBytes: %v", err)
		}
		if len(script.Records) != 6 {
			t.Fatalf("got %d records, want 6", len(script.Records))
		}
		if script.Records[0].Kind != RecordHashThreshold || script.Records[0].HashThreshold != 25 {
			t.Fatalf("record 0 = %+v", script.Records[0])
		}
		if len(script.Records[1].SkipIf) != 1 || script.Records[1].SkipIf[0] != "mysql" {
			t.Fatalf("record 1 SkipIf = %v", script.Records[1].SkipIf)
		}
		if len(script.Records[1].OnlyIf) != 1 || script.Records[1].OnlyIf[0] != "vibedb" {
			t.Fatalf("record 1 OnlyIf = %v", script.Records[1].OnlyIf)
		}
		if !script.Records[2].ExpectError || script.Records[2].ErrorRegex != "already exists|duplicate" {
			t.Fatalf("record 2 = %+v", script.Records[2])
		}
		if script.Records[3].Sort != SortRow || script.Records[3].Label != "lbl1" || len(script.Records[3].ExpectedValues) != 4 {
			t.Fatalf("record 3 = %+v", script.Records[3])
		}
		if script.Records[4].ExpectedHashCount != 2 || script.Records[4].ExpectedHash != "60b725f10c9c85c70d97880dfe8191b3" {
			t.Fatalf("record 4 = %+v", script.Records[4])
		}
		if script.Records[5].Kind != RecordHalt {
			t.Fatalf("record 5 = %+v", script.Records[5])
		}
	})

	invalidCases := []struct {
		name string
		src  string
	}{
		{"unknown_directive", "bogus ok\nSELECT 1\n"},
		{"statement_bad_status", "statement maybe\nSELECT 1\n"},
		{"statement_empty_sql", "statement ok\n\n"},
		{"statement_bad_regex", "statement error [unclosed\nSELECT 1\n"},
		{"statement_with_results", "statement ok\nSELECT 1\n----\n1\n"},
		{"query_bad_coltype", "query IX\nSELECT 1, 2\n"},
		{"query_bad_sortmode", "query I badsort\nSELECT 1\n"},
		{"query_empty_sql", "query I\n\n"},
		{"query_misaligned_values", "query II\nSELECT 1, 2\n----\n1\n2\n3\n"},
		{"bad_hash_threshold", "hash-threshold -5\n"},
		{"halt_with_args", "halt unexpected\n"},
		{"dangling_skipif_eof", "skipif vibedb\n"},
		{"dangling_onlyif_blank", "onlyif vibedb\n\nstatement ok\nSELECT 1\n"},
	}

	for _, tc := range invalidCases {
		tc := tc
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := ParseBytes(tc.name+".test", []byte(tc.src)); err == nil {
				t.Fatalf("expected parse error for %s, got nil", tc.name)
			}
		})
	}
}

func TestRunnerFeaturesAndDiagnostics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	runner := NewRunner(Options{})

	// Compute known MD5 hash for values ["1", "2", "3"]
	wantHash123 := hashValues([]string{"1", "2", "3"})

	t.Run("sort_modes_hash_labels_skipif_onlyif_halt", func(t *testing.T) {
		t.Parallel()
		src := `
hash-threshold 10

statement ok
CREATE TABLE items (id INTEGER PRIMARY KEY, val REAL, name TEXT, active BOOLEAN)

statement ok
INSERT INTO items (id, val, name, active) VALUES
    (3, -0.0, '', false),
    (1, 1.5, 'alpha', true),
    (2, 2.25, NULL, NULL)

# nosort with I, R (%.3f, -0.0 -> 0.000), T ((empty), NULL), B
query IRTB nosort
SELECT id, val, name, active FROM items ORDER BY id
----
1
1.500
alpha
true
2
2.250
NULL
NULL
3
0.000
(empty)
false

# valuesort across multiple columns
query II valuesort
SELECT id, id + 10 FROM items
----
1
11
12
13
2
3

# MD5 hash verification (streaming nosort path)
query I nosort h_ids
SELECT id FROM items ORDER BY id
----
3 values hashing to ` + wantHash123 + `

# Cross-query label equivalence (rowsort matching h_ids)
query I rowsort h_ids
SELECT id FROM items

# statement error with matching regex
statement error (?i)exist|duplicate|already
CREATE TABLE items (id INTEGER PRIMARY KEY)

# skipif vibedb must skip failing statement
skipif vibedb
statement ok
THIS IS INVALID SQL THAT MUST BE SKIPPED

# onlyif mysql must skip failing statement
onlyif mysql
statement ok
ALSO INVALID SQL THAT MUST BE SKIPPED

# onlyif postgresql must execute (active dialect)
onlyif postgresql
query I
SELECT COUNT(*) FROM items
----
3

halt

statement ok
AFTER HALT MUST NOT RUN
`
		rep, err := runner.RunReader(ctx, "features.test", strings.NewReader(src))
		if err != nil {
			t.Fatalf("RunReader failed:\n%v", err)
		}
		if !rep.Halted {
			t.Fatal("expected report.Halted == true")
		}
		if rep.HashThreshold != 10 {
			t.Fatalf("HashThreshold = %d, want 10", rep.HashThreshold)
		}
		if rep.Skipped != 2 {
			t.Fatalf("Skipped = %d, want 2", rep.Skipped)
		}
	})

	t.Run("failure_diagnostics_include_location_and_diff", func(t *testing.T) {
		t.Parallel()
		src := `
statement ok
CREATE TABLE d (id INTEGER PRIMARY KEY)

statement ok
INSERT INTO d (id) VALUES (1), (2)

query I
SELECT id FROM d ORDER BY id
----
1
999

query I nosort lbl_mismatch
SELECT 1
----
1

query I nosort lbl_mismatch
SELECT 2

statement error must_not_match_anything_xyz
SELECT * FROM nonexistent_table_abc
`
		rep, err := runner.RunReader(ctx, "diag.test", strings.NewReader(src))
		if err == nil {
			t.Fatal("expected failure, got nil")
		}
		if len(rep.Failures) != 3 {
			t.Fatalf("got %d failures, want 3:\n%v", len(rep.Failures), err)
		}
		msg := err.Error()
		for _, want := range []string{
			"diag.test:",
			"Expected:",
			"Actual:",
			"999",
			"lbl_mismatch",
			"must_not_match_anything_xyz",
		} {
			if !strings.Contains(msg, want) {
				t.Errorf("error diagnostic missing %q:\n%s", want, msg)
			}
		}
	})

	t.Run("run_file_dir_fs", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		p := filepath.Join(dir, "mini.test")
		content := "query I\nSELECT 40 + 2\n----\n42\n"
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}

		if rep, err := RunFile(ctx, p); err != nil || rep.Queries != 1 {
			t.Fatalf("RunFile: rep=%+v err=%v", rep, err)
		}
		if reps, err := RunDir(ctx, dir); err != nil || len(reps) != 1 {
			t.Fatalf("RunDir: reps=%+v err=%v", reps, err)
		}

		memFS := fstest.MapFS{
			"a.test": {Data: []byte(content)},
		}
		if reps, err := RunFS(ctx, memFS, "*.test"); err != nil || len(reps) != 1 {
			t.Fatalf("RunFS: reps=%+v err=%v", reps, err)
		}
	})

	t.Run("whitespace_expected_results_and_conditional_halt", func(t *testing.T) {
		t.Parallel()
		src := "statement ok\n" +
			"CREATE TABLE ws (id INTEGER PRIMARY KEY, s TEXT)\n\n" +
			"statement ok\n" +
			"INSERT INTO ws (id, s) VALUES (1, ' '), (2, 'x')\n\n" +
			"query T\n" +
			"SELECT s FROM ws ORDER BY id\n" +
			"----\n" +
			" \n" +
			"x\n\n" +
			"onlyif mysql\n" +
			"halt\n\n" +
			"statement ok\n" +
			"BEGIN -- start tx with trailing comment\n\n" +
			"statement ok\n" +
			"INSERT INTO ws (id, s) VALUES (3, 'y')\n\n" +
			"statement ok\n" +
			"COMMIT /* finish tx */\n\n" +
			"query I\n" +
			"SELECT COUNT(*) FROM ws\n" +
			"----\n" +
			"3\n\n" +
			"onlyif vibedb\n" +
			"halt\n\n" +
			"statement ok\n" +
			"THIS MUST NOT RUN AFTER CONDITIONAL HALT\n"

		rep, err := runner.RunReader(ctx, "ws.test", strings.NewReader(src))
		if err != nil {
			t.Fatalf("RunReader failed:\n%v", err)
		}
		if !rep.Halted {
			t.Fatal("expected conditional halt to set report.Halted == true")
		}
		if rep.Skipped != 1 {
			t.Fatalf("Skipped = %d, want 1 (onlyif mysql halt)", rep.Skipped)
		}
	})

	t.Run("format_and_tx_control_edge_cases", func(t *testing.T) {
		t.Parallel()
		for _, bad := range []any{math.NaN(), math.Inf(1), math.Inf(-1), float32(math.NaN()), float64(1e20)} {
			if got, err := formatValue('I', bad); err == nil {
				t.Errorf("formatValue('I', %v) = %q, want error", bad, got)
			}
		}
		if got, err := formatValue('I', "+123456789012345678901234567890"); err != nil || got != "123456789012345678901234567890" {
			t.Errorf("formatValue('I', big +int) = (%q, %v), want stripped '+'", got, err)
		}
		txCases := []struct {
			sql  string
			want txControlKind
		}{
			{"BEGIN -- trailing comment", txControlBegin},
			{"/* lead */ START TRANSACTION /* trail */;", txControlBegin},
			{"COMMIT -- done", txControlCommit},
			{"ROLLBACK /* abort */", txControlRollback},
			{"ROLLBACK TO SAVEPOINT sp1 -- keep on tx", txControlNone},
		}
		for _, tc := range txCases {
			if got := classifyTxControl(tc.sql); got != tc.want {
				t.Errorf("classifyTxControl(%q) = %v, want %v", tc.sql, got, tc.want)
			}
		}
	})

	t.Run("cancelled_context_short_circuits", func(t *testing.T) {
		t.Parallel()
		cctx, cancel := context.WithCancel(context.Background())
		cancel()

		script, err := ParseBytes("c.test", []byte("query I\nSELECT 1\n----\n1\n"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := runner.RunScript(cctx, script); !errors.Is(err, context.Canceled) {
			t.Fatalf("RunScript(cancelled) err = %v, want context.Canceled", err)
		}
		memFS := fstest.MapFS{"a.test": {Data: []byte("query I\nSELECT 1\n----\n1\n")}}
		if _, err := runner.RunFS(cctx, memFS, "*.test"); !errors.Is(err, context.Canceled) {
			t.Fatalf("RunFS(cancelled) err = %v, want context.Canceled", err)
		}
	})
}

func FuzzSQLLogicTestParser(f *testing.F) {
	f.Add([]byte("statement ok\nCREATE TABLE t (id INT)\n\nquery I rowsort lbl\nSELECT id FROM t\n----\n0 values hashing to d41d8cd98f00b204e9800998ecf8427e\n"))
	f.Add([]byte("skipif mysql\nonlyif vibedb\nhash-threshold 100\n\nstatement error syntax\nBAD SQL\n\nhalt\n"))
	f.Add([]byte("query IRTB valuesort\nSELECT 1, 2.5, 'hi', true\n----\n1\t2.500\thi\ttrue\n"))

	if files, err := EmbeddedFiles(); err == nil {
		for _, file := range files {
			if data, err := fs.ReadFile(EmbeddedCorpus, file); err == nil {
				f.Add(data)
			}
		}
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		script, err := ParseBytes("fuzz.test", data)
		if err != nil {
			return
		}
		if script == nil {
			t.Fatal("ParseBytes returned nil script with nil error")
		}
		for _, rec := range script.Records {
			if rec.Line <= 0 {
				t.Fatalf("invalid line number %d for record %+v", rec.Line, rec)
			}
			if rec.Kind == RecordQuery && len(rec.ColTypes) == 0 {
				t.Fatalf("query record has empty ColTypes: %+v", rec)
			}
		}
	})
}

func BenchmarkSQLLogicTestRunner(b *testing.B) {
	data, err := fs.ReadFile(EmbeddedCorpus, "testdata/select_3vl.test")
	if err != nil {
		b.Fatalf("read embedded corpus: %v", err)
	}
	script, err := ParseBytes("testdata/select_3vl.test", data)
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	runner := NewRunner(Options{})
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := runner.RunScript(ctx, script); err != nil {
			b.Fatalf("RunScript: %v", err)
		}
	}
}

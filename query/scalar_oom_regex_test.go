package query

import (
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibekit/nodemem"
)

func appendRegexpReplace(arena *[]byte, cr *compiledPGRegexp, src, repl string, global bool, intermediate *intermediateBudget, charge *int64, cancel *CancelFlag) (string, error) {
	var qi qcell.IntermediateBudget
	var qc qcell.CancelFlag
	var qCharge int64
	out, err := sqlscalar.AppendRegexpReplace(arena, cr, src, repl, global, bindQIntBudget(&qi, intermediate), &qCharge, bindQCancel(&qc, cancel))
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar regexp_replace", qCharge); rErr != nil {
			return "", rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func TestScalarEvalArenaOOMBombs(t *testing.T) {
	dupKeys := strings.Builder{}
	dupKeys.WriteByte('{')
	for i := 0; i < 64; i++ {
		if i > 0 {
			dupKeys.WriteByte(',')
		}
		fmt.Fprintf(&dupKeys, `"k":%d`, i)
	}
	dupKeys.WriteByte('}')

	arrElems := strings.Builder{}
	arrElems.WriteByte('[')
	for i := 0; i < 64; i++ {
		if i > 0 {
			arrElems.WriteByte(',')
		}
		arrElems.WriteString(`"x"`)
	}
	arrElems.WriteByte(']')

	seg := FromSegment(mustSegment(t, fmt.Sprintf(
		`{"id":1,"doc":%s,"arr":%s}`, dupKeys.String(), arrElems.String(),
	)))

	bombs := []struct {
		name              string
		sql               string
		intermediateBytes int64
		maxAllocDelta     uint64
	}{
		{
			name:              "replace_repeat_10gb_default_budget",
			sql:               `SELECT REPLACE(REPEAT('a', 100000), 'a', REPEAT('b', 100000))`,
			intermediateBytes: 0, // default 64 MiB
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "replace_empty_old_bomb",
			sql:               `SELECT REPLACE(REPEAT('a', 10000), '', REPEAT('b', 10000))`,
			intermediateBytes: 1 << 20,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "scalar_concat_operator_bomb",
			sql:               `SELECT REPEAT('a', 200000) || REPEAT('b', 200000)`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "concat_func_bomb",
			sql:               `SELECT CONCAT(REPEAT('a', 200000), REPEAT('b', 200000), REPEAT('c', 200000))`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "concat_ws_bomb",
			sql:               `SELECT CONCAT_WS(REPEAT('-', 100000), 'a', 'b', 'c', 'd', 'e', 'f')`,
			intermediateBytes: 256 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "repeat_over_budget",
			sql:               `SELECT REPEAT('a', 200000)`,
			intermediateBytes: 64 << 10,
			maxAllocDelta:     2 << 20,
		},
		{
			name:              "lpad_utf8_over_budget",
			sql:               `SELECT LPAD('a', 100000, '🚀')`,
			intermediateBytes: 128 << 10,
			maxAllocDelta:     2 << 20,
		},
		{
			name:              "rpad_utf8_over_budget",
			sql:               `SELECT RPAD('a', 100000, '🚀')`,
			intermediateBytes: 128 << 10,
			maxAllocDelta:     2 << 20,
		},
		{
			name:              "json_build_array_bomb",
			sql:               `SELECT JSON_BUILD_ARRAY(REPEAT('a', 200000), REPEAT('b', 200000))`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "json_build_object_bomb",
			sql:               `SELECT JSON_BUILD_OBJECT('a', REPEAT('x', 200000), 'b', REPEAT('y', 200000))`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "jsonb_build_object_bomb",
			sql:               `SELECT JSONB_BUILD_OBJECT('a', REPEAT('x', 200000), 'b', REPEAT('y', 200000))`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "jsonb_set_dup_key_amplification_bomb",
			sql:               `SELECT JSONB_SET(doc, '{k}', '"' || REPEAT('z', 100000) || '"') FROM docs`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "regexp_replace_global_literal_10gb",
			sql:               `SELECT REGEXP_REPLACE(REPEAT('a', 100000), 'a', REPEAT('b', 100000), 'g')`,
			intermediateBytes: 0,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "regexp_replace_global_class_bomb",
			sql:               `SELECT REGEXP_REPLACE(REPEAT('a', 10000), '[a-z]', REPEAT('b', 50000), 'g')`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "regexp_replace_backref_expand_10gb",
			sql:               `SELECT REGEXP_REPLACE(REPEAT('a', 100000), '(.*)', REPEAT('\1', 100000))`,
			intermediateBytes: 0,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "regexp_replace_left_anchor_global_bomb",
			sql:               `SELECT REGEXP_REPLACE(REPEAT('a ', 10000), '\ba', REPEAT('b', 100000), 'g')`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "string_to_array_null_marker_expansion",
			sql:               `SELECT STRING_TO_ARRAY(REPEAT('x', 200000), NULL, 'x')`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "array_to_string_delim_bomb",
			sql:               `SELECT ARRAY_TO_STRING(arr, REPEAT('x', 50000)) FROM docs`,
			intermediateBytes: 512 << 10,
			maxAllocDelta:     4 << 20,
		},
		{
			name:              "replace_repeat_10gb_unbounded_safety_cap",
			sql:               `SELECT REPLACE(REPEAT('a', 100000), 'a', REPEAT('b', 100000))`,
			intermediateBytes: -1,
			maxAllocDelta:     4 << 20,
		},
	}

	for _, tc := range bombs {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement(%q): %v", tc.sql, err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.IntermediateBytes = tc.intermediateBytes

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err = stmt.RunInto(&exec, seg, nil)
			runtime.ReadMemStats(&after)

			if !errors.Is(err, ErrIntermediateBudget) {
				t.Fatalf("err = %T (%v), want ErrIntermediateBudget", err, err)
			}
			if stmt.nested.frame.intermediate.used != 0 {
				t.Fatalf("intermediate budget leaked %d bytes", stmt.nested.frame.intermediate.used)
			}
			if sc := stmt.scalarStatement(); sc != nil && cap(sc.state.EvalArena) > maxRetainedScalarEvalArenaBytes {
				t.Fatalf("oversized evalArena retained cap=%d after failed bomb", cap(sc.state.EvalArena))
			}
			if exec.Result.RowCount != 0 {
				t.Fatalf("failed bomb exposed %d rows", exec.Result.RowCount)
			}
			allocDelta := after.TotalAlloc - before.TotalAlloc
			if allocDelta > tc.maxAllocDelta {
				t.Fatalf("alloc spike %d bytes exceeded %d bytes", allocDelta, tc.maxAllocDelta)
			}
		})
	}
}

func TestScalarEvalArenaObeysNodeMemoryQueryShare(t *testing.T) {
	ledger := nodeMemoryLedger(t, 4<<20) // query share ~1.4 MiB
	stmt, err := PrepareStatement(`SELECT REPLACE(REPEAT('a', 100000), 'a', REPEAT('b', 100000))`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var reservation nodemem.Reservation
	reservation.Begin(ledger)
	defer reservation.Release()

	var exec Exec
	exec.Options.Workers = 1
	exec.Options.IntermediateBytes = -1 // rely on nodemem ShareQuery alone
	exec.Options.ResultBytes = -1
	exec.Options.Memory = &reservation

	_, err = stmt.RunInto(&exec, FromSegment(mustSegment(t, `{"id":1}`)), nil)
	var shareErr *nodemem.QueryShareError
	if !errors.As(err, &shareErr) || !errors.Is(err, nodemem.ErrQueryMemory) {
		t.Fatalf("err = %T (%v), want *nodemem.QueryShareError", err, err)
	}
	if stmt.nested.frame.intermediate.used != 0 {
		t.Fatalf("intermediate budget leaked %d bytes", stmt.nested.frame.intermediate.used)
	}
	if cap(stmt.scalarStatement().state.EvalArena) != 0 {
		t.Fatalf("oversized evalArena retained cap=%d", cap(stmt.scalarStatement().state.EvalArena))
	}
}

func TestScalarEvalArenaShrinksOversizedScratchBetweenRows(t *testing.T) {
	docs := make([]string, 16)
	docs[0] = `{"id":0,"n":150000}`
	for i := 1; i < len(docs); i++ {
		docs[i] = fmt.Sprintf(`{"id":%d,"n":16}`, i)
	}
	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT id, LENGTH(REPEAT('x', n)) FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		t.Fatalf("RunInto: %v", err)
	}
	if exec.Result.RowCount != len(docs) {
		t.Fatalf("RowCount = %d, want %d", exec.Result.RowCount, len(docs))
	}
	if got := exec.Result.Columns[1].Cells[0].String(); got != "150000" {
		t.Fatalf("row 0 length = %s, want 150000", got)
	}
	if got := exec.Result.Columns[1].Cells[1].String(); got != "16" {
		t.Fatalf("row 1 length = %s, want 16", got)
	}
	// Row 0 grew evalArena to 150 KiB (> 64 KiB). Between rows and on reset,
	// evalArena must have shrunk back to <= 64 KiB so multi-MB scratch is not retained.
	if c := cap(stmt.scalarStatement().state.EvalArena); c > maxRetainedScalarEvalArenaBytes {
		t.Fatalf("evalArena retained cap=%d > %d after large row", c, maxRetainedScalarEvalArenaBytes)
	}

	// Verify when the LAST row is the large row, defer clearValues() also drops it.
	lastLarge := FromSegment(mustSegment(t, `{"id":0,"n":16}`, `{"id":1,"n":150000}`))
	if _, err := stmt.RunInto(&exec, lastLarge, nil); err != nil {
		t.Fatalf("RunInto lastLarge: %v", err)
	}
	if c := cap(stmt.scalarStatement().state.EvalArena); c != 0 {
		t.Fatalf("evalArena retained cap=%d after last-row spike, want 0", c)
	}
}

func TestRegexpLiteralPrecompileBypassesGlobalCachePerRow(t *testing.T) {
	docs := []string{
		`{"id":1,"s":"foo-12 bar-34"}`,
		`{"id":2,"s":"no match here"}`,
		`{"id":3,"s":"FOO-99"}`,
	}
	seg := FromSegment(mustSegment(t, docs...))

	sql := `SELECT REGEXP_LIKE(s, 'foo-[0-9]+', 'i'),
	               REGEXP_COUNT(s, '[0-9]+'),
	               REGEXP_SUBSTR(s, 'foo-[0-9]+', 'i'),
	               REGEXP_REPLACE(s, '([a-z]+)-([0-9]+)', '\2:\1', 'ig')
	        FROM docs ORDER BY id`
	stmt, err := PrepareStatement(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	// Every literal regex node must have been pre-compiled at prepare time.
	sc := stmt.scalarStatement()
	precompiled := 0
	for i := range sc.state.Nodes {
		if sc.state.Nodes[i].Kind == statementScalarFunc && sc.state.Nodes[i].CompiledRegex != nil {
			precompiled++
		}
	}
	if precompiled != 4 {
		t.Fatalf("precompiled regex nodes = %d, want 4", precompiled)
	}

	// Executing the statement must reuse the precompiled regex node without
	// recompiling on literal patterns.
	var exec Exec
	exec.Options.Workers = 1
	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		t.Fatalf("RunInto: %v", err)
	}

	// Verify exact outputs.
	if b, ok := exec.Result.Columns[0].Cells[0].Bool(); !ok || !b {
		t.Fatalf("row 0 regexp_like = %v/%v, want true", b, ok)
	}
	if b, ok := exec.Result.Columns[0].Cells[1].Bool(); !ok || b {
		t.Fatalf("row 1 regexp_like = %v/%v, want false", b, ok)
	}
	if got := exec.Result.Columns[1].Cells[0].String(); got != "2" {
		t.Fatalf("row 0 regexp_count = %s, want 2", got)
	}
	if got := exec.Result.Columns[1].Cells[1].String(); got != "0" {
		t.Fatalf("row 1 regexp_count = %s, want 0", got)
	}
	if s, ok := exec.Result.Columns[2].Cells[0].Text(); !ok || s != "foo-12" {
		t.Fatalf("row 0 regexp_substr = %q/%v, want foo-12", s, ok)
	}
	if !exec.Result.Columns[2].Cells[1].IsNull() {
		t.Fatalf("row 1 regexp_substr = %s, want NULL", exec.Result.Columns[2].Cells[1].String())
	}
	if s, ok := exec.Result.Columns[3].Cells[0].Text(); !ok || s != "12:foo 34:bar" {
		t.Fatalf("row 0 regexp_replace = %q, want 12:foo 34:bar", s)
	}
	if s, ok := exec.Result.Columns[3].Cells[2].Text(); !ok || s != "99:FOO" {
		t.Fatalf("row 2 regexp_replace = %q, want 99:FOO", s)
	}

	// Invalid literal pattern in dead CASE arm or NULL input must not fail at prepare.
	deadStmt, err := PrepareStatement(`SELECT CASE WHEN id = 99 THEN REGEXP_LIKE(s, '[unclosed') ELSE FALSE END, REGEXP_COUNT(NULL, '[unclosed') FROM docs`)
	if err != nil {
		t.Fatalf("dead/null invalid regex failed at prepare: %v", err)
	}
	defer deadStmt.Release()
	if _, err := deadStmt.RunInto(&exec, seg, nil); err != nil {
		t.Fatalf("dead/null invalid regex failed at runtime: %v", err)
	}

	// Live invalid pattern still returns ErrInvalidPattern at runtime.
	badStmt, err := PrepareStatement(`SELECT REGEXP_LIKE(s, '[unclosed') FROM docs`)
	if err != nil {
		t.Fatalf("PrepareStatement invalid regex: %v", err)
	}
	defer badStmt.Release()
	if _, err := badStmt.RunInto(&exec, seg, nil); !errors.Is(err, ErrInvalidPattern) {
		t.Fatalf("live invalid regex err = %v, want ErrInvalidPattern", err)
	}
}

func TestRegexpCountSubstrReplaceParity(t *testing.T) {
	inputs := []string{
		"",
		"a",
		"aa",
		"ab",
		"aba",
		"bb",
		"abc123def456",
		"foo-12 bar-34",
		"line1\nline2\nline3",
		"héllo 世界 🚀",
		"word1 word2_test",
	}
	patterns := []struct {
		pat   string
		flags string
		repl  string
	}{
		{"", "", "-"},
		{"^", "", "X"},
		{"$", "", "X"},
		{"^", "m", ">"},
		{"$", "m", "<"},
		{"a*", "", "[X]"},
		{"a+", "", "A"},
		{"a", "", "Z"},
		{"^a", "", "Z"},
		{"^a|b", "", "Z"},
		{"[0-9]+", "", "#"},
		{`([a-z]+)-([0-9]+)`, "", `\2:\1`},
		{`([a-z]+)-([0-9]+)`, "i", `\2:\&:\1`},
		{`\b[a-z]+\b`, "", "W"},
		{`\B`, "", "|"},
		{"é*", "", "*"},
		{"🚀", "", "R"},
		{"nomatch_xyz", "", "X"},
	}

	for _, p := range patterns {
		cr, err := sqlscalar.CachedCompiledPGRegexp(p.pat, p.flags)
		if err != nil {
			t.Fatalf("compile (%q, %q): %v", p.pat, p.flags, err)
		}
		re := cr.Regexp()
		for _, src := range inputs {
			// 1. regexp_count parity against len(re.FindAllStringIndex(src, -1))
			gotCount, err := cr.Count(src, nil)
			if err != nil {
				t.Fatalf("regexpCount(%q, %q, %q): %v", p.pat, p.flags, src, err)
			}
			wantCount := int64(len(re.FindAllStringIndex(src, -1)))
			if gotCount != wantCount {
				t.Fatalf("regexpCount(pat=%q flags=%q src=%q) = %d, want %d",
					p.pat, p.flags, src, gotCount, wantCount)
			}

			// 2. regexp_substr parity against re.FindStringIndex(src)
			b := byteviewBytesOrEmpty(src)
			m := cr.Regexp().Find(b)
			wantLoc := re.FindStringIndex(src)
			if wantLoc == nil {
				if m != nil {
					t.Fatalf("regexp_substr(pat=%q flags=%q src=%q) = %q, want nil",
						p.pat, p.flags, src, string(m))
				}
			} else {
				wantSub := src[wantLoc[0]:wantLoc[1]]
				if m == nil || string(m) != wantSub {
					t.Fatalf("regexp_substr(pat=%q flags=%q src=%q) = %v (%q), want %q",
						p.pat, p.flags, src, m != nil, string(m), wantSub)
				}
			}

			// Convert PG replacement syntax (\1..\9, \&, \\) to RE2 ExpandString
			// syntax for reference parity checking against stdlib regexp.
			reRepl := strings.NewReplacer(`\&`, `${0}`, `\1`, `${1}`, `\2`, `${2}`, `\\`, `\`, `$`, `$$`).Replace(p.repl)
			// 3. regexp_replace (global) parity against re.ReplaceAllString(src, reRepl)
			var arena []byte
			var charge int64
			budget := intermediateBudget{limit: 1 << 20}
			gotGlobal, err := appendRegexpReplace(&arena, cr, src, p.repl, true, &budget, &charge, nil)
			if err != nil {
				t.Fatalf("appendRegexpReplace global (pat=%q flags=%q src=%q): %v", p.pat, p.flags, src, err)
			}
			wantGlobal := re.ReplaceAllString(src, reRepl)
			if gotGlobal != wantGlobal {
				t.Fatalf("regexp_replace global(pat=%q flags=%q src=%q repl=%q) = %q, want %q",
					p.pat, p.flags, src, p.repl, gotGlobal, wantGlobal)
			}

			// 4. regexp_replace (single) parity against FindStringSubmatchIndex + ExpandString
			arena = arena[:0]
			charge = 0
			budget.used = 0
			gotSingle, err := appendRegexpReplace(&arena, cr, src, p.repl, false, &budget, &charge, nil)
			if err != nil {
				t.Fatalf("appendRegexpReplace single (pat=%q flags=%q src=%q): %v", p.pat, p.flags, src, err)
			}
			var wantSingle string
			if loc := re.FindStringSubmatchIndex(src); loc == nil {
				wantSingle = src
			} else {
				var buf []byte
				buf = append(buf, src[:loc[0]]...)
				buf = re.ExpandString(buf, reRepl, src, loc)
				buf = append(buf, src[loc[1]:]...)
				wantSingle = string(buf)
			}
			if gotSingle != wantSingle {
				t.Fatalf("regexp_replace single(pat=%q flags=%q src=%q repl=%q) = %q, want %q",
					p.pat, p.flags, src, p.repl, gotSingle, wantSingle)
			}
		}
	}

	// Verify SQL-level parity for zero-width patterns ('^', '', 'a*') and non-matching substr.
	seg := FromSegment(mustSegment(t, `{"id":1,"s":"ab"}`, `{"id":2,"s":""}`, `{"id":3,"s":"xyz"}`))
	stmt, err := PrepareStatement(`
		SELECT REGEXP_COUNT(s, '^'),
		       REGEXP_COUNT(s, ''),
		       REGEXP_COUNT(s, 'a*'),
		       REGEXP_SUBSTR(s, 'a*'),
		       REGEXP_SUBSTR(s, 'zzz')
		FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	var exec Exec
	exec.Options.Workers = 1
	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		t.Fatal(err)
	}
	// Row 0 ("ab"): '^' -> 1, '' -> 3, 'a*' -> 2, substr('a*') -> "a", substr('zzz') -> NULL
	if exec.Result.Columns[0].Cells[0].String() != "1" ||
		exec.Result.Columns[1].Cells[0].String() != "3" ||
		exec.Result.Columns[2].Cells[0].String() != "2" {
		t.Fatalf("row 0 counts = (%s,%s,%s), want (1,3,2)",
			exec.Result.Columns[0].Cells[0].String(),
			exec.Result.Columns[1].Cells[0].String(),
			exec.Result.Columns[2].Cells[0].String())
	}
	if s, ok := exec.Result.Columns[3].Cells[0].Text(); !ok || s != "a" {
		t.Fatalf("row 0 substr('a*') = %q/%v, want a", s, ok)
	}
	if !exec.Result.Columns[4].Cells[0].IsNull() {
		t.Fatalf("row 0 substr('zzz') = %s, want NULL", exec.Result.Columns[4].Cells[0].String())
	}
	// Row 1 (""): '^' -> 1, '' -> 1, 'a*' -> 1, substr('a*') -> "" (non-NULL empty match!)
	if exec.Result.Columns[0].Cells[1].String() != "1" ||
		exec.Result.Columns[1].Cells[1].String() != "1" ||
		exec.Result.Columns[2].Cells[1].String() != "1" {
		t.Fatalf("row 1 counts = (%s,%s,%s), want (1,1,1)",
			exec.Result.Columns[0].Cells[1].String(),
			exec.Result.Columns[1].Cells[1].String(),
			exec.Result.Columns[2].Cells[1].String())
	}
	if exec.Result.Columns[3].Cells[1].IsNull() {
		t.Fatal("row 1 substr('a*') on empty string returned NULL, want empty string")
	}
	if s, ok := exec.Result.Columns[3].Cells[1].Text(); !ok || s != "" {
		t.Fatalf("row 1 substr('a*') = %q/%v, want empty string", s, ok)
	}
}

func byteviewBytesOrEmpty(s string) []byte {
	if len(s) == 0 {
		return emptyNonNilBytes
	}
	return []byte(s)
}

func TestRegexpLiteralCountZeroAllocWarm(t *testing.T) {
	docs := make([]string, 32)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"s":"alpha beta alpha gamma %d"}`, i, i)
	}
	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT REGEXP_COUNT(s, 'alpha'), REGEXP_COUNT(s, '') FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	for i := 0; i < 3; i++ {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			t.Fatal(err)
		}
	}
	allocs := alloctest.PerRun(50, func() {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm literal REGEXP_COUNT allocated %.1f allocs/run, want 0", allocs)
	}
}

func TestRegexpParameterizedPrecompileAndParity(t *testing.T) {
	docs := []string{
		`{"id":1,"s":"alice_10"}`,
		`{"id":2,"s":"bob_20"}`,
	}
	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT REGEXP_LIKE(s, ?), REGEXP_SUBSTR(s, ?), REGEXP_COUNT(s, ?) FROM docs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	p1 := `^alice_[0-9]+$`
	if _, err := stmt.RunInto(&exec, seg, []any{p1, p1, p1}); err != nil {
		t.Fatal(err)
	}
	if b, _ := exec.Result.Columns[0].Cells[0].Bool(); !b {
		t.Fatal("param run 1 row 0 should match")
	}
	if b, _ := exec.Result.Columns[0].Cells[1].Bool(); b {
		t.Fatal("param run 1 row 1 should not match")
	}
	// Re-bind to a different pattern and verify boundRegex updates cleanly.
	p2 := `^bob_[0-9]+$`
	if _, err := stmt.RunInto(&exec, seg, []any{p2, p2, p2}); err != nil {
		t.Fatal(err)
	}
	if b, _ := exec.Result.Columns[0].Cells[0].Bool(); b {
		t.Fatal("param run 2 row 0 should not match")
	}
	if b, _ := exec.Result.Columns[0].Cells[1].Bool(); !b {
		t.Fatal("param run 2 row 1 should match")
	}
	if s, ok := exec.Result.Columns[1].Cells[1].Text(); !ok || s != "bob_20" {
		t.Fatalf("param run 2 substr = %q/%v, want bob_20", s, ok)
	}
	if got := exec.Result.Columns[2].Cells[1].String(); got != "1" {
		t.Fatalf("param run 2 count = %s, want 1", got)
	}
	// Bind NULL parameter -> strict NULL propagation.
	if _, err := stmt.RunInto(&exec, seg, []any{nil, nil, nil}); err != nil {
		t.Fatal(err)
	}
	if !exec.Result.Columns[0].Cells[0].IsNull() {
		t.Fatal("NULL pattern parameter did not produce NULL")
	}
}

func BenchmarkRegexpScalarFuncs(b *testing.B) {
	docs := make([]string, 256)
	for i := range docs {
		if i%2 == 0 {
			docs[i] = fmt.Sprintf(`{"id":%d,"s":"user_%d_active_99"}`, i, i)
		} else {
			docs[i] = fmt.Sprintf(`{"id":%d,"s":"inactive_entry_%d"}`, i, i)
		}
	}
	seg := FromSegment(mustSegment(b, docs...))
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"regexp_like_literal", `SELECT REGEXP_LIKE(s, '^user_[0-9]+_active') FROM docs`},
		{"regexp_count_literal", `SELECT REGEXP_COUNT(s, 'active') FROM docs`},
		{"regexp_count_pattern", `SELECT REGEXP_COUNT(s, '[0-9]+') FROM docs`},
		{"regexp_substr", `SELECT REGEXP_SUBSTR(s, 'user_[0-9]+') FROM docs`},
		{"regexp_replace_global", `SELECT REGEXP_REPLACE(s, '([0-9]+)', '#$1', 'g') FROM docs`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				b.Fatal(err)
			}
			defer stmt.Release()
			var exec Exec
			exec.Options.Workers = 1
			for i := 0; i < 3; i++ {
				if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Keep regexp import verified against stdlib behavior.
var _ = regexp.Compile

package sql

import (
	"reflect"
	"strings"
	"testing"
)

func TestParserStorageBudget(t *testing.T) {
	var p Parser
	var stmt Statement
	if err := p.ParseStatement(&stmt, benchSimple); err != nil {
		t.Fatal(err)
	}
	if p.commandParserState != nil {
		t.Fatal("ordinary SELECT allocated command bodies")
	}
	want := int64(reflect.TypeFor[Parser]().Size() + reflect.TypeFor[parseStorage]().Size())
	if got, ok := p.SessionReadRetainedBytes(); !ok || got != want {
		t.Fatalf("first parse retained %d/%v, want %d", got, ok, want)
	}
	// Detach every growable scratch slice, keeping its old block reachable.
	p.columns = make([]ResultColumn, 0, 9)
	p.from = make([]TableRef, 0, 3)
	p.pending = make([]pendingPath, 0, 22)
	p.kidStack = make([]*Expr, 0, 13)
	for _, v := range []any{p.columns, p.from, p.pending, p.kidStack} {
		want += int64(reflect.ValueOf(v).Cap()) * int64(reflect.TypeOf(v).Elem().Size())
	}
	if got, ok := p.SessionReadRetainedBytes(); !ok || got != want {
		t.Fatalf("after growth retained %d/%v, want %d", got, ok, want)
	}
	if err := p.ParseStatement(&stmt, "TRUNCATE users, orders"); err != nil {
		t.Fatal(err)
	}
	if p.commandParserState == nil || len(stmt.Truncate.Tables) != 2 {
		t.Fatal("missing command body")
	}
	if err := p.ParseStatement(&stmt, benchSimple); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.ReadPreparationRetainedBytes(); ok {
		t.Fatal("unbudgeted command state accepted for reuse")
	}
	p.Release()
	if p.start != nil || p.commandParserState != nil {
		t.Fatal("Release retained parser state")
	}
}

func TestArenaHeadAndOverflow(t *testing.T) {
	var arena chunkArena[uint64]
	arena.first = 2
	var saved [5][]uint64
	for pass := range 2 {
		arena.rewind()
		if got := arena.alloc(0); got != nil {
			t.Fatal("zero reservation must be nil")
		}
		for i, n := range []int{1, 1, 3, 7, 32} {
			xs := arena.alloc(n)
			if len(xs) != n || cap(xs) != n {
				t.Fatalf("reservation %d has len/cap %d/%d", i, len(xs), cap(xs))
			}
			if pass == 1 && &xs[0] != &saved[i][0] {
				t.Fatalf("reservation %d moved after rewind", i)
			}
			saved[i] = xs
			for j, x := range xs {
				if x != 0 {
					t.Fatal("stale data in reserved run")
				}
				xs[j] = uint64(i + 1)
			}
		}
		for i, xs := range saved {
			for _, x := range xs {
				if x != uint64(i+1) {
					t.Fatalf("reservation %d overwritten", i)
				}
			}
		}
	}
}

func TestKeywordIndex(t *testing.T) {
	for i := 1; i < len(keywordText); i++ {
		name := keywordText[i]
		for _, variant := range []string{name, strings.ToLower(name), strings.ToLower(name[:1]) + name[1:]} {
			if got := keywordOf(variant); got != keyword(i) {
				t.Fatalf("keywordOf(%q) = %d, want %d", variant, got, i)
			}
		}
		// The bucket samples the first two bytes and last byte. An interior
		// substitution must still prevent a match.
		if len(name) > 3 {
			fake := name[:2] + "0" + name[3:]
			if got := keywordOf(fake); got != kwNone {
				t.Fatalf("identifier %q matched keyword %d", fake, got)
			}
		}
	}
}

func TestParserRegisteredFunctionReuse(t *testing.T) {
	var p Parser
	p.SetFuncResolver(func(name string) bool { return strings.EqualFold(name, "apply_bonus") })
	var stmt SelectStmt
	run := func() {
		if err := p.Parse(&stmt, "SELECT Apply_Bonus(score), apply_bonus FROM users"); err != nil {
			t.Fatal(err)
		}
		if got := stmt.Columns[0].Scalar.Value.Text; got != "apply_bonus" {
			t.Fatalf("call name %q", got)
		}
		if got := stmt.Columns[1].Path.Segments[0].Key; got != "apply_bonus" {
			t.Fatalf("path %q", got)
		}
	}
	run()
	if got := testing.AllocsPerRun(100, run); got != 0 {
		t.Fatalf("warmed function parse allocated %v times", got)
	}
}

func TestParserPathRunGrowth(t *testing.T) {
	var p Parser
	var stmt SelectStmt
	for _, depth := range []int{15, 16, 63, 4, 63} {
		src := "SELECT first_key, payload" + strings.Repeat(".child", depth) + ", last_key FROM docs"
		if err := p.Parse(&stmt, src); err != nil {
			t.Fatal(err)
		}
		middle := stmt.Columns[1].Path.Segments
		if len(middle) != depth+1 || cap(middle) != len(middle) || middle[0].Key != "payload" || stmt.Columns[0].Path.Segments[0].Key != "first_key" || stmt.Columns[2].Path.Segments[0].Key != "last_key" {
			t.Fatal(stmt.Columns)
		}
		for _, seg := range middle[1:] {
			if seg.Key != "child" {
				t.Fatal(seg)
			}
		}
	}
}

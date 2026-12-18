package sqlfunc

import (
	"context"
	"fmt"
	"testing"
)

type cursorProbe struct {
	code    *CompiledFunc
	current int
	fetches int
}

func (p *cursorProbe) ExecMutation(_ context.Context, index int, locals []Value) error {
	id := p.code.IntoTargets(index).Cursor
	if id <= 0 || p.current != 0 {
		return fmt.Errorf("invalid OPEN %d", id)
	}
	p.current = id
	p.fetches = 0
	return nil
}
func (p *cursorProbe) ExecCursor(_ context.Context, id int, into IntoTargets, locals []Value) (bool, error) {
	if id <= 0 || id != p.current {
		return false, fmt.Errorf("unknown cursor %d", id)
	}
	if into.Count == 0 {
		p.current = 0
		return false, nil
	}
	if into.IsRecord() {
		p.fetches++
		found := p.fetches == 1
		return found, into.StageRecord(locals, []string{"id"}, found, func(int) (Value, error) { return Int64Value(73), nil })
	}
	if into.Count != 1 || into.Direction != FetchRelative || into.Offset != -1 {
		return false, fmt.Errorf("unexpected FETCH %#v", into)
	}
	p.fetches++
	if p.fetches > 1 {
		locals[into.First] = NullValue()
		return false, nil
	}
	locals[into.First] = Int64Value(73)
	return true, nil
}
func compileCursorProbe(t testing.TB) *cursorProbe {
	t.Helper()
	spec := FuncSpec{Name: "consume_rows", ReturnType: "void", Language: "plpgsql", Body: `DECLARE
 q SCROLL CURSOR FOR SELECT id FROM items;
 v integer;
 BEGIN
 ASSERT NOT FOUND;
 OPEN q;
 FETCH RELATIVE -1 FROM q INTO v;
 ASSERT FOUND AND v=73;
 FETCH RELATIVE -1 IN q INTO v;
 ASSERT NOT FOUND AND v IS NULL;
 CLOSE q;
 END;`}
	code, err := CompileProcedure(spec, func(sql string, _ []int) error {
		if sql != "SELECT id FROM items" {
			return fmt.Errorf("unexpected sql %q", sql)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return &cursorProbe{code: code}
}
func TestCursorVM(t *testing.T) {
	p := compileCursorProbe(t)
	sc := NewEvalScratch()
	for range 2 {
		if err := p.code.EvalProcedure(t.Context(), nil, sc, p); err != nil {
			t.Fatal(err)
		}
		if p.current != 0 || p.fetches != 2 {
			t.Fatal("cursor lifecycle")
		}
	}
}
func BenchmarkCursorVM(b *testing.B) {
	p := compileCursorProbe(b)
	sc := NewEvalScratch()
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := p.code.EvalProcedure(ctx, nil, sc, p); err != nil {
			b.Fatal(err)
		}
	}
}
func TestCursorStaticAndDynamic(t *testing.T) {
	for _, body := range []string{
		`DECLARE q refcursor; v int; BEGIN OPEN q FOR SELECT id FROM items; FETCH NEXT q INTO v; CLOSE q; END`,
		`DECLARE q refcursor; BEGIN OPEN q FOR EXECUTE 'SELECT id FROM items WHERE id=$1' USING 1; CLOSE q; END`,
	} {
		n := 0
		code, err := CompileProcedure(FuncSpec{Name: "scan", ReturnType: "void", Language: "plpgsql", Body: body}, func(string, []int) error { n++; return nil })
		if err != nil || n != 1 || code.IntoTargets(0).Cursor == 0 {
			t.Fatalf("%s: %v steps=%d", body, err, n)
		}
	}
}
func TestCursorInvalid(t *testing.T) {
	for _, body := range []string{
		`BEGIN OPEN q; END`,
		`DECLARE q refcursor; BEGIN OPEN q; END`,
		`DECLARE q refcursor; BEGIN OPEN q FOR DELETE FROM t; END`,
		`DECLARE q refcursor; BEGIN OPEN q FOR SELECT n INTO v FROM t; END`,
		`DECLARE q refcursor; BEGIN FETCH NEXT FROM q; END`,
		`DECLARE q refcursor; BEGIN FETCH NEXT FROM q INTO q; END`,
		`DECLARE q NO SCROLL CURSOR FOR SELECT n FROM t; v int; BEGIN FETCH PRIOR q INTO v; END`,
		`DECLARE q CURSOR FOR SELECT n FROM t; BEGIN OPEN q FOR SELECT n FROM t; END`,
	} {
		_, err := CompileProcedure(FuncSpec{Name: "scan", ReturnType: "void", Language: "plpgsql", Body: body}, func(string, []int) error { return nil })
		if err == nil {
			t.Errorf("accepted %s", body)
		}
	}
}

func TestCursorRecordOutput(t *testing.T) {
	p := &cursorProbe{code: compileOutputProcedure(t, `DECLARE
 q CURSOR FOR SELECT id FROM items;
 r record;
 BEGIN
 OPEN q;
 FETCH q INTO r;
 ASSERT FOUND;
 n := r.id + v;
 FETCH NEXT FROM q INTO r;
 ASSERT NOT FOUND AND r.id IS NULL;
 CLOSE q;
 END`)}
	args := []Value{Int64Value(2), Int64Value(0), NullValue()}
	if err := p.code.EvalProcedure(t.Context(), args, NewEvalScratch(), p); err != nil {
		t.Fatal(err)
	}
	if args[1].Int64 != 75 {
		t.Fatalf("output=%v", args)
	}
}

type moveProbe struct {
	order []int
	moves int
}

func (p *moveProbe) ExecMutation(_ context.Context, index int, locals []Value) error {
	if index != 0 || len(p.order) != 3 || locals[p.order[0]-1].Int64 != 4 || locals[p.order[1]-1].Int64 != 9 || p.order[0] != p.order[2] {
		return fmt.Errorf("incorrect bindings %v", p.order)
	}
	return nil
}
func (p *moveProbe) ExecCursor(_ context.Context, id int, t IntoTargets, locals []Value) (bool, error) {
	if !t.Move {
		return false, nil
	}
	want := []int{2, -3, 1<<31 - 1}
	if p.moves >= len(want) || t.Direction != MoveCount || t.Offset != want[p.moves] {
		return false, fmt.Errorf("unexpected MOVE %#v", t)
	}
	p.moves++
	return p.moves != 2, nil
}

func TestCursorBoundArgsAndMove(t *testing.T) {
	spec := FuncSpec{Name: "bound_scan", ReturnType: "void", Language: "plpgsql", Body: `DECLARE
 q SCROLL CURSOR (lower_id int, upper_id int) FOR SELECT id FROM items WHERE id >= lower_id AND id <= upper_id AND lower_id > 0;
 lower_id integer := 8;
 BEGIN
 OPEN q('4',lower_id+1);
 MOVE FORWARD 2 FROM q;
 ASSERT FOUND;
 MOVE BACKWARD 3 IN q;
 ASSERT NOT FOUND;
 MOVE FORWARD ALL q;
 ASSERT FOUND;
 CLOSE q;
 END`}
	var p moveProbe
	fn, err := CompileProcedure(spec, func(sql string, order []int) error {
		if sql != "SELECT id FROM items WHERE id >= ? AND id <= ? AND ? > 0" {
			return fmt.Errorf("unexpected SQL %s", sql)
		}
		p.order = order
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = fn.EvalProcedure(t.Context(), nil, NewEvalScratch(), &p); err != nil {
		t.Fatal(err)
	}
	if p.moves != 3 {
		t.Fatalf("moves %d", p.moves)
	}
}

func TestProcedureCursorParams(t *testing.T) {
	spec := FuncSpec{Name: "open_rows", Language: "plpgsql", ReturnType: "void", Params: []ParamSpec{
		{Name: "n", Type: "INTEGER"},
		{Name: "a", Type: "REFCURSOR", Mode: "INOUT"},
		{Name: "b", Type: "REFCURSOR", Mode: "OUT"},
	}, Body: `DECLARE v integer; BEGIN
		ASSERT NOT FOUND;
		OPEN a FOR SELECT id FROM items;
		FETCH RELATIVE -1 FROM a INTO v;
		ASSERT FOUND AND v=73;
		CLOSE a;
		ASSERT b IS NULL;
		b := 'second';
		OPEN b FOR SELECT id FROM items;
	END;`}
	fn, err := CompileProcedure(spec, func(string, []int) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	p := &cursorProbe{code: fn}
	sc := NewEvalScratch()
	args := []Value{Int64Value(4), TextValue([]byte("first")), TextValue([]byte("ignored"))}
	if err := fn.EvalProcedure(t.Context(), args, sc, p); err != nil {
		t.Fatal(err)
	}
	if p.current != 3 || fn.IntoTargets(0).Cursor != 2 || string(args[1].Bytes) != "first" || string(args[2].Bytes) != "second" {
		t.Fatalf("cursor slots %d args=%v", p.current, args)
	}
}

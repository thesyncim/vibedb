package sqlfunc

import (
	"errors"
	"testing"
)

func TestPLpgSQLControlFlow(t *testing.T) {
	scratch := NewEvalScratch()

	// WHILE + CONTINUE + EXIT + CASE statement + NULL;
	fn, err := Compile(FuncSpec{
		Name:       "classify_sum",
		Params:     []ParamSpec{{Name: "limit_n", Type: "BIGINT"}},
		ReturnType: "TEXT",
		Language:   "plpgsql",
		Body: `
			DECLARE
				i      BIGINT := 0;
				total  BIGINT := 0;
				label  TEXT;
			BEGIN
				WHILE i < limit_n LOOP
					i := i + 1;
					CONTINUE WHEN i % 2 = 0;
					total := total + i;
					EXIT WHEN total >= 100;
				END LOOP;

				CASE
					WHEN total = 0 THEN
						label := 'empty';
					WHEN total < 20 THEN
						label := 'small';
					ELSE
						label := 'large';
				END CASE;

				NULL;
				RETURN label || ':' || total::text;
			END;
		`,
	})
	if err != nil {
		t.Fatalf("Compile classify_sum: %v", err)
	}

	got, err := fn.EvalInto([]Value{Int64Value(10)}, scratch) // odds 1+3+5+7+9 = 25
	if err != nil || got.Text() != "large:25" {
		t.Fatalf("classify_sum(10) = %q err=%v, want large:25", got.Text(), err)
	}
	got, err = fn.EvalInto([]Value{Int64Value(6)}, scratch) // odds 1+3+5 = 9
	if err != nil || got.Text() != "small:9" {
		t.Fatalf("classify_sum(6) = %q err=%v, want small:9", got.Text(), err)
	}
	got, err = fn.EvalInto([]Value{Int64Value(100)}, scratch) // stops at 1+3+...+19 = 100
	if err != nil || got.Text() != "large:100" {
		t.Fatalf("classify_sum(100) = %q err=%v, want large:100", got.Text(), err)
	}

	// FOR REVERSE + BY + simple CASE with multi-value WHEN
	fnRev, err := Compile(FuncSpec{
		Name:       "rev_trace",
		Params:     []ParamSpec{{Name: "n", Type: "INT"}},
		ReturnType: "TEXT",
		Language:   "plpgsql",
		Body: `
			DECLARE
				out TEXT := '';
			BEGIN
				FOR i IN REVERSE n..1 BY 2 LOOP
					CASE i
						WHEN 5, 3 THEN out := out || '[' || i::text || ']';
						ELSE out := out || i::text;
					END CASE;
				END LOOP;
				RETURN out;
			END;
		`,
	})
	if err != nil {
		t.Fatalf("Compile rev_trace: %v", err)
	}
	got, err = fnRev.EvalInto([]Value{Int64Value(7)}, scratch)
	if err != nil || got.Text() != "7[5][3]1" {
		t.Fatalf("rev_trace(7) = %q err=%v, want 7[5][3]1", got.Text(), err)
	}

	// CONSTANT variable assignment must fail at compile time.
	_, err = Compile(FuncSpec{
		Name:     "bad_const",
		Language: "plpgsql",
		Body:     `DECLARE c CONSTANT INT := 1; BEGIN c := 2; RETURN c; END;`,
	})
	if !errors.Is(err, ErrCompile) {
		t.Fatalf("expected ErrCompile on CONSTANT reassignment, got %v", err)
	}

	// Nested DECLARE block shadowing, SELECT INTO, PERFORM, nested comments, and bare RETURN;
	fnShadow, err := Compile(FuncSpec{
		Name:       "nested_shadow",
		Params:     []ParamSpec{{Name: "x", Type: "INT"}},
		ReturnType: "INT",
		Language:   "plpgsql",
		Body: `
			/* outer /* nested */ comment */
			DECLARE
				acc INT := 10; -- line comment
			BEGIN
				IF x < 0 THEN
					RETURN;
				END IF;
				PERFORM acc + 1;
				DECLARE
					acc INT := x * 2;
				BEGIN
					SELECT acc + 5 INTO acc;
				END;
				RETURN acc + x;
			END;
		`,
	})
	if err != nil {
		t.Fatalf("Compile nested_shadow: %v", err)
	}
	if got, err := fnShadow.EvalInto([]Value{Int64Value(4)}, scratch); err != nil || got.Int64 != 14 {
		t.Fatalf("nested_shadow(4) = %v err=%v, want 14", got, err)
	}
	if got, err := fnShadow.EvalInto([]Value{Int64Value(-1)}, scratch); err != nil || !got.IsNull() {
		t.Fatalf("nested_shadow(-1) = %v err=%v, want NULL", got, err)
	}

	// Dynamic regexp_replace / regexp_match & E'...' escape strings.
	fnDynRe, err := Compile(FuncSpec{
		Name:       "dyn_re",
		Params:     []ParamSpec{{Name: "s", Type: "TEXT"}, {Name: "pat", Type: "TEXT"}, {Name: "fl", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT regexp_replace(s, pat, E'[\\&]', fl) || E'\n'`,
	})
	if err != nil {
		t.Fatalf("Compile dyn_re: %v", err)
	}
	if fnDynRe.NumCompiledRegexes() != 0 {
		t.Fatalf("expected 0 pre-compiled regexes for dynamic pattern, got %d", fnDynRe.NumCompiledRegexes())
	}
	if got, err := fnDynRe.EvalInto([]Value{TextStringValue("a1 b22"), TextStringValue(`[0-9]+`), TextStringValue("g")}, scratch); err != nil || got.Text() != "a[1] b[22]\n" {
		t.Fatalf("dyn_re = %q err=%v, want %q", got.Text(), err, "a[1] b[22]\n")
	}

	// NOT NULL variable violation at runtime.
	fnNotNull, err := Compile(FuncSpec{
		Name:     "nn_check",
		Params:   []ParamSpec{{Name: "v", Type: "INT"}},
		Language: "plpgsql",
		Body:     `DECLARE x INT NOT NULL := 0; BEGIN x := v; RETURN x; END;`,
	})
	if err != nil {
		t.Fatalf("Compile nn_check: %v", err)
	}
	if _, err := fnNotNull.EvalInto([]Value{NullValue()}, scratch); !errors.Is(err, ErrRuntime) {
		t.Fatalf("NOT NULL violation err = %v, want ErrRuntime", err)
	}

	// Nil scratch must work safely without panicking.
	if got, err := fnNotNull.EvalInto([]Value{Int64Value(7)}, nil); err != nil || got.Int64 != 7 {
		t.Fatalf("EvalInto(nil scratch) = %v err=%v, want 7", got, err)
	}

	// Compile-time validation errors.
	badSpecs := []FuncSpec{
		{Name: "", Language: "sql", Body: "SELECT 1"},
		{Name: "bad_lang", Language: "python", Body: "return 1"},
		{Name: "empty_body", Language: "sql", Body: "   "},
		{Name: "bad_param_idx", Params: []ParamSpec{{Type: "INT"}}, Language: "sql", Body: "SELECT $2"},
		{Name: "bad_from", Language: "sql", Body: "SELECT 1 FROM users"},
		{Name: "bad_exit", Language: "plpgsql", Body: "BEGIN EXIT; END;"},
		{Name: "bad_undecl", Language: "plpgsql", Body: "BEGIN ghost := 1; RETURN 1; END;"},
		{Name: "bad_regex", Language: "sql", Body: "SELECT regexp_replace('a', '[unclosed', 'b')"},
		{Name: "bad_flags", Language: "sql", Body: "SELECT regexp_replace('a', 'a', 'b', 'z')"},
		{
			Name:     "bad_defaults",
			Params:   []ParamSpec{{Name: "a", Type: "INT", Default: "1", HasDefault: true}, {Name: "b", Type: "INT"}},
			Language: "sql",
			Body:     "SELECT a + b",
		},
	}
	for _, bs := range badSpecs {
		if _, err := Compile(bs); err == nil {
			t.Fatalf("expected compile/spec error for %q", bs.Name)
		}
	}
}

func TestDoSGuards(t *testing.T) {
	scratch := NewEvalScratch()

	// 1) Infinite WHILE loop
	fnWhile, err := Compile(FuncSpec{
		Name:     "inf_while",
		Language: "plpgsql",
		Body: `
			DECLARE x BIGINT := 0;
			BEGIN
				WHILE TRUE LOOP
					x := x + 1;
				END LOOP;
				RETURN x;
			END;
		`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnWhile.EvalInto(nil, scratch); !errors.Is(err, ErrMaxLoopIterations) {
		t.Fatalf("infinite WHILE err = %v, want ErrMaxLoopIterations", err)
	}

	// 2) Nested FOR loops exceeding total MaxLoopIterations
	fnNestedLoop, err := Compile(FuncSpec{
		Name:     "nested_bomb",
		Language: "plpgsql",
		Body: `
			DECLARE s BIGINT := 0;
			BEGIN
				FOR i IN 1..500 LOOP
					FOR j IN 1..500 LOOP
						s := s + 1;
					END LOOP;
				END LOOP;
				RETURN s;
			END;
		`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnNestedLoop.EvalInto(nil, scratch); !errors.Is(err, ErrMaxLoopIterations) {
		t.Fatalf("nested FOR bomb err = %v, want ErrMaxLoopIterations", err)
	}

	// 3) Infinite recursion capped at MaxRecursionDepth (64)
	reg := NewRegistry()
	fnRec, err := reg.Register(FuncSpec{
		Name:     "inf_rec",
		Params:   []ParamSpec{{Name: "n", Type: "BIGINT"}},
		Language: "sql",
		Body:     `SELECT inf_rec(n + 1)`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnRec.EvalInto([]Value{Int64Value(0)}, scratch); !errors.Is(err, ErrMaxRecursionDepth) {
		t.Fatalf("infinite recursion err = %v, want ErrMaxRecursionDepth", err)
	}

	// 4) Output limit guard on lpad bomb
	fnPadBomb, err := Compile(FuncSpec{
		Name:     "pad_bomb",
		Language: "sql",
		Body:     `SELECT lpad('x', 100000000, 'y')`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnPadBomb.EvalInto(nil, scratch); !errors.Is(err, ErrOutputLimit) {
		t.Fatalf("lpad bomb err = %v, want ErrOutputLimit", err)
	}

	// 5) Division by zero
	fnDiv0, err := Compile(FuncSpec{
		Name:     "div0",
		Language: "sql",
		Body:     `SELECT 10 / 0`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fnDiv0.EvalInto(nil, scratch); !errors.Is(err, ErrDivisionByZero) {
		t.Fatalf("div0 err = %v, want ErrDivisionByZero", err)
	}
}

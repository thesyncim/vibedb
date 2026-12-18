package sqlfunc

import (
	"context"
	"errors"
	"testing"
)

func TestAnonymousBlockControlFlow(t *testing.T) {
	reg := NewRegistry()
	if _, err := reg.Register(FuncSpec{Name: "twice", Language: "sql", Body: "SELECT $1 * 2",
		Params: []ParamSpec{{Name: "n", Type: "int"}}, ReturnType: "int"}); err != nil {
		t.Fatal(err)
	}
	fn, err := CompileBlock(`
		DECLARE total integer := 0;
		BEGIN
			FOR i IN 1..4 LOOP
				total := total + twice(i);
			END LOOP;
			ASSERT total = 20, 1 / 0;
			DECLARE total int := 9; BEGIN ASSERT total = 9; END;
			CASE WHEN false THEN RAISE 'unexpected'; ELSE END CASE;
			IF total = 20 THEN RETURN; END IF;
			RAISE EXCEPTION 'expected %, got %', 20, total;
		END`, reg)
	if err != nil {
		t.Fatal(err)
	}
	if reg.Count() != 1 {
		t.Fatal("anonymous program changed the function registry")
	}
	var scratch EvalScratch
	ctx := t.Context()
	run := func() {
		if err := fn.EvalBlock(ctx, &scratch); err != nil {
			t.Fatal(err)
		}
	}
	run()
	assertZeroAllocs(t, "anonymous block", run)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := fn.EvalBlock(canceled, &scratch); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled block: %v", err)
	}
	run()
}

func TestAnonymousBlockDiagnostics(t *testing.T) {
	for _, tt := range []struct{ body, code, message string }{
		{`BEGIN RAISE EXCEPTION '% of %%: %', 3, NULL; END`, "P0001", "3 of %: <NULL>"},
		{`BEGIN RAISE 'failed'; END`, "P0001", "failed"},
		{`BEGIN RAISE '%, %', true, false; END`, "P0001", "t, f"},
		{`BEGIN ASSERT false, 'bad'; END`, "P0004", "bad"},
		{`BEGIN ASSERT NULL; END`, "P0004", "assertion failed"},
		{`BEGIN PERFORM 1 / 0; END`, "22012", ""},
		{`BEGIN CASE WHEN false THEN NULL; END CASE; END`, "20000", "case not found"},
		{`DECLARE i INT NOT NULL := NULL; BEGIN NULL; END`, "22004", ""},
		{`DECLARE i INT; BEGIN i := 2147483648; END`, "22003", ""},
		{`BEGIN PERFORM no_such_function(); END`, "42883", ""},
		{`BEGIN LOOP NULL; END LOOP; END`, "54000", ""},
	} {
		fn, err := CompileBlock(tt.body, nil)
		if err != nil {
			t.Fatalf("compile %s: %v", tt.body, err)
		}
		err = fn.EvalBlock(t.Context(), nil)
		var diag interface{ SQLState() string }
		if !errors.As(err, &diag) || diag.SQLState() != tt.code || tt.message != "" && err.Error() != tt.message {
			t.Fatalf("%s error=%v want %s %q", tt.body, err, tt.code, tt.message)
		}
	}
}

func TestAnonymousBlockRejectsInvalidPrograms(t *testing.T) {
	for body, code := range map[string]string{
		"BEGIN RETURN 1; END":                    "42804",
		"BEGIN PERFORM $1; END":                  "42P02",
		"DECLARE i INT NOT NULL; BEGIN END":      "22004",
		"BEGIN RAISE EXCEPTION 'missing %'; END": "42601",
	} {
		_, err := CompileBlock(body, nil)
		var diag interface{ SQLState() string }
		if !errors.Is(err, ErrCompile) || !errors.As(err, &diag) || diag.SQLState() != code {
			t.Fatalf("%s error=%v want %s", body, err, code)
		}
	}
	for _, body := range []string{
		"BEGIN IF false THEN RETURN NULL; END IF; END",
		"BEGIN RAISE 'extra', 1; END", "BEGIN NULL; END rogue", "BEGIN END; BEGIN END;",
		"DECLARE n numeric( BEGIN NULL; END", "DECLARE s record; BEGIN s := 1; END",
		"'BEGIN NULL; END'", "BEGIN RAISE NOTICE 'not supported'; END",
	} {
		if _, err := CompileBlock(body, nil); !errors.Is(err, ErrCompile) {
			t.Fatalf("%s expected compile error, got %v", body, err)
		}
	}
}

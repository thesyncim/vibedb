package sqlfunc

import "testing"

func evalSubscriptSQL(t *testing.T, body string) Value {
	t.Helper()
	fn, err := Compile(FuncSpec{Name: "subscript_expr", ReturnType: "text", Language: "sql", Body: "SELECT " + body})
	if err != nil {
		t.Fatalf("Compile(%q): %v", body, err)
	}
	v, err := fn.EvalInto(nil, NewEvalScratch())
	if err != nil {
		t.Fatalf("Eval(%q): %v", body, err)
	}
	return v
}

// Array subscripts are 1-based and yield NULL outside the array, on a NULL
// element, on a NULL array or index, and on an element that is itself an
// array, as PostgreSQL does for a one-dimensional subscript.
func TestArraySubscript(t *testing.T) {
	for _, test := range []struct {
		expr string
		want string
		null bool
	}{
		{expr: `regexp_match('DL 42/2024', '([A-Z]+)\s+([0-9]+)/([0-9]+)')[1]`, want: "DL"},
		{expr: `regexp_match('DL 42/2024', '([A-Z]+)\s+([0-9]+)/([0-9]+)')[3]`, want: "2024"},
		{expr: `regexp_match('DL 42/2024', '([A-Z]+)\s+([0-9]+)/([0-9]+)')[4]`, null: true},
		{expr: `regexp_match('abc', 'xyz')[1]`, null: true},
		{expr: `string_to_array('a,b,c', ',')[2]`, want: "b"},
		{expr: `string_to_array('a,b,c', ',')[1 + 2]`, want: "c"},
		{expr: `string_to_array('a,b,c', ',')[0]`, null: true},
		{expr: `('["x", null, "say \"hi\", ok"]')[3]`, want: `say "hi", ok`},
		{expr: `('["x", null, "z"]')[2]`, null: true},
		{expr: `('{a,"b, c",NULL,d}')[2]`, want: "b, c"},
		{expr: `('{a,"b, c",NULL,d}')[3]`, null: true},
		{expr: `('{a,"b, c",NULL,d}')[4]`, want: "d"},
		{expr: `('{{a,b},{c,d}}')[1]`, null: true},
		{expr: `('[]')[1]`, null: true},
		{expr: `lower(string_to_array('A,B', ',')[2]) || '!'`, want: "b!"},
	} {
		got := evalSubscriptSQL(t, test.expr)
		if test.null {
			if !got.IsNull() {
				t.Errorf("%s = %q, want NULL", test.expr, got.Text())
			}
			continue
		}
		if got.IsNull() || got.Text() != test.want {
			t.Errorf("%s = %q (null=%v), want %q", test.expr, got.Text(), got.IsNull(), test.want)
		}
	}
}

// The plpgsql shape a real schema uses: a TEXT[] local assigned from
// regexp_match, tested with IS NOT NULL and read by subscript.
func TestPLpgSQLArrayLocalSubscript(t *testing.T) {
	fn, err := Compile(FuncSpec{
		Name:       "canonical_ref",
		Params:     []ParamSpec{{Name: "raw", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "plpgsql",
		Body: `
			DECLARE
				m TEXT[];
				num_part TEXT;
				yr_part TEXT;
			BEGIN
				m := regexp_match(raw, '^(\d+(?:-[A-Z]+)?)/(\d{2,4})$');
				IF m IS NOT NULL THEN
					num_part := m[1];
					yr_part := m[2];
					IF length(yr_part) = 2 THEN
						yr_part := (2000 + yr_part::INT)::TEXT;
					END IF;
					RETURN 'lei:' || num_part || '/' || yr_part;
				END IF;
				m := regexp_match(raw, '^(\d{4,6})$');
				IF m IS NOT NULL THEN
					RETURN 'lei:' || m[1];
				END IF;
				RETURN NULL;
			END;
		`,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	scratch := NewEvalScratch()
	for input, want := range map[string]string{"42-A/24": "lei:42-A/2024", "7/2019": "lei:7/2019", "47344": "lei:47344"} {
		got, err := fn.EvalInto([]Value{TextValue([]byte(input))}, scratch)
		if err != nil || got.IsNull() || got.Text() != want {
			t.Errorf("canonical_ref(%q) = %q err=%v, want %q", input, got.Text(), err, want)
		}
	}
	if got, err := fn.EvalInto([]Value{TextValue([]byte("n/a"))}, scratch); err != nil || !got.IsNull() {
		t.Errorf("canonical_ref(n/a) = %q err=%v, want NULL", got.Text(), err)
	}
}

func TestArraySubscriptDoesNotAllocate(t *testing.T) {
	fn, err := Compile(FuncSpec{
		Name: "second", Params: []ParamSpec{{Name: "raw", Type: "TEXT"}}, ReturnType: "TEXT",
		Language: "sql", Body: `SELECT string_to_array(raw, ',')[2]`,
	})
	if err != nil {
		t.Fatal(err)
	}
	scratch := NewEvalScratch()
	args := []Value{TextValue([]byte("alpha,beta,gamma"))}
	if _, err := fn.EvalInto(args, scratch); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := fn.EvalInto(args, scratch); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("array subscript allocates %.1f per call, want 0", allocs)
	}
}

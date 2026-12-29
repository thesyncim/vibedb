package sqlfunc

import "testing"

const ddlImmutableUnaccent = `
CREATE OR REPLACE FUNCTION public.immutable_unaccent(input_text TEXT)
RETURNS TEXT
LANGUAGE sql
IMMUTABLE
STRICT
PARALLEL SAFE
AS $$
    SELECT public.unaccent('public.unaccent', input_text);
$$;
`

const ddlImmutableJoinArr = `
CREATE OR REPLACE FUNCTION public.immutable_join_arr(arr TEXT[])
RETURNS TEXT
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT COALESCE(array_to_string(arr, ' '), '');
$$;
`

const ddlCanonicalizePTDiplomaRef = `
CREATE OR REPLACE FUNCTION public.canonicalize_pt_diploma_ref(raw_kind TEXT, raw_num TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
STRICT
PARALLEL SAFE
AS $fn$
BEGIN
    RETURN lower(trim(raw_kind)) || ':' || upper(trim(raw_num));
END;
$fn$;
`

const ddlComplexPTDiplomaRef = `
CREATE OR REPLACE FUNCTION public.normalize_pt_diploma_ref(raw_kind TEXT, raw_num TEXT)
RETURNS TEXT
LANGUAGE plpgsql
IMMUTABLE
PARALLEL SAFE
AS $pl$
DECLARE
    norm_kind TEXT;
    norm_num  TEXT;
BEGIN
    IF raw_kind IS NULL OR raw_num IS NULL THEN
        RETURN NULL;
    END IF;

    norm_kind := lower(trim(public.unaccent('public.unaccent', raw_kind)));
    norm_kind := regexp_replace(norm_kind, '[^a-z0-9]+', '_', 'g');
    norm_kind := trim(norm_kind, '_');

    IF norm_kind = 'dl' OR norm_kind = 'decreto_lei' OR norm_kind = 'dec_lei' THEN
        norm_kind := 'decreto-lei';
    ELSIF norm_kind = 'lei' OR norm_kind = 'l' THEN
        norm_kind := 'lei';
    ELSIF norm_kind = 'port' OR norm_kind = 'portaria' THEN
        norm_kind := 'portaria';
    ELSIF norm_kind = 'ac' OR norm_kind = 'acordao' THEN
        norm_kind := 'acordao';
    ELSE
        norm_kind := replace(norm_kind, '_', '-');
    END IF;

    norm_num := upper(trim(raw_num));
    norm_num := regexp_replace(norm_num, '^(NO\.?|N\.?[º°]?)\s*', '', 'i');
    norm_num := regexp_replace(norm_num, '\s+', '', 'g');

    RETURN norm_kind || ':' || norm_num;
END;
$pl$;
`

func assertZeroAllocs(t *testing.T, name string, fn func()) {
	t.Helper()
	if raceDetectorEnabled {
		return
	}
	fn() // warm up once
	allocs := testing.AllocsPerRun(100, fn)
	if allocs != 0 {
		t.Errorf("%s allocated %v allocs/op, want 0", name, allocs)
	}
}

func TestLexSimplexFunctions(t *testing.T) {
	reg := NewRegistry()

	fnUnaccent, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		t.Fatalf("RegisterDDL(immutable_unaccent): %v", err)
	}
	if fnUnaccent.Spec().Volatility != VolatilityImmutable || !fnUnaccent.Spec().Strict || fnUnaccent.Spec().Parallel != ParallelSafe {
		t.Fatalf("unexpected spec metadata: %+v", fnUnaccent.Spec())
	}

	fnJoinArr, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		t.Fatalf("RegisterDDL(immutable_join_arr): %v", err)
	}
	if fnJoinArr.Spec().Strict {
		t.Fatalf("immutable_join_arr must not be STRICT (COALESCE handles NULL)")
	}

	fnCanon, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef)
	if err != nil {
		t.Fatalf("RegisterDDL(canonicalize_pt_diploma_ref): %v", err)
	}

	fnComplex, err := reg.RegisterDDL(ddlComplexPTDiplomaRef)
	if err != nil {
		t.Fatalf("RegisterDDL(normalize_pt_diploma_ref): %v", err)
	}
	if fnComplex.NumCompiledRegexes() != 3 {
		t.Fatalf("normalize_pt_diploma_ref compiled regexes = %d, want 3", fnComplex.NumCompiledRegexes())
	}

	scratch := NewEvalScratch()

	// --- 1) immutable_unaccent ---
	unaccentCases := []struct {
		in     Value
		want   string
		isNull bool
	}{
		{
			in:   TextStringValue("Acórdão n.º 42/2024 — Contratação Pública"),
			want: "Acordao n.º 42/2024 — Contratacao Publica",
		},
		{
			in:   TextStringValue("Constituição da República Portuguesa — execução específica"),
			want: "Constituicao da Republica Portuguesa — execucao especifica",
		},
		{
			in:   TextStringValue("Decreto-Lei 10/2024"),
			want: "Decreto-Lei 10/2024",
		},
		{
			in:   TextStringValue("cafe\u0301 ac\u0327a\u0303o"),
			want: "cafe acao",
		},
		{
			in:   TextStringValue(""),
			want: "",
		},
		{
			in:     NullValue(),
			isNull: true,
		},
	}
	for _, tc := range unaccentCases {
		got, err := fnUnaccent.EvalInto([]Value{tc.in}, scratch)
		if err != nil {
			t.Fatalf("immutable_unaccent(%v) err: %v", tc.in, err)
		}
		if tc.isNull {
			if !got.IsNull() {
				t.Fatalf("immutable_unaccent(NULL) = %v, want NULL", got)
			}
			continue
		}
		if got.Kind != KindText || got.Text() != tc.want {
			t.Fatalf("immutable_unaccent(%q) = %q, want %q", tc.in.Text(), got.Text(), tc.want)
		}
	}

	// --- 2) immutable_join_arr ---
	joinCases := []struct {
		name string
		in   Value
		want string
	}{
		{
			name: "json_array",
			in:   ArrayValue([]byte(`["Constituição","República","Portuguesa"]`)),
			want: "Constituição República Portuguesa",
		},
		{
			name: "json_array_with_escapes_and_null",
			in:   ArrayValue([]byte(`["art. \"1.º\"", null, "alínea a)", 42, true]`)),
			want: `art. "1.º" alínea a) 42 true`,
		},
		{
			name: "pg_array",
			in:   TextStringValue(`{decreto-lei,"acórdão, stj",NULL,"NULL","quote\"here"}`),
			want: `decreto-lei acórdão, stj NULL quote"here`,
		},
		{
			name: "empty_json_array",
			in:   ArrayValue([]byte(`[]`)),
			want: "",
		},
		{
			name: "empty_pg_array",
			in:   TextStringValue(`{}`),
			want: "",
		},
		{
			name: "null_input_coalesce",
			in:   NullValue(),
			want: "",
		},
	}
	for _, tc := range joinCases {
		got, err := fnJoinArr.EvalInto([]Value{tc.in}, scratch)
		if err != nil {
			t.Fatalf("immutable_join_arr(%s) err: %v", tc.name, err)
		}
		if got.Kind != KindText || got.Text() != tc.want {
			t.Fatalf("immutable_join_arr(%s) = %q, want %q", tc.name, got.Text(), tc.want)
		}
	}

	// --- 3) canonicalize_pt_diploma_ref ---
	canonCases := []struct {
		kind   Value
		num    Value
		want   string
		isNull bool
	}{
		{
			kind: TextStringValue("  Decreto-Lei  "),
			num:  TextStringValue("  42-a/2024  "),
			want: "decreto-lei:42-A/2024",
		},
		{
			kind: TextStringValue("\tAcórdão\n"),
			num:  TextStringValue(" 128/25-b "),
			want: "acórdão:128/25-B",
		},
		{
			kind:   NullValue(),
			num:    TextStringValue("10/2024"),
			isNull: true,
		},
		{
			kind:   TextStringValue("Lei"),
			num:    NullValue(),
			isNull: true,
		},
	}
	for _, tc := range canonCases {
		got, err := fnCanon.EvalInto([]Value{tc.kind, tc.num}, scratch)
		if err != nil {
			t.Fatalf("canonicalize_pt_diploma_ref err: %v", err)
		}
		if tc.isNull {
			if !got.IsNull() {
				t.Fatalf("expected NULL, got %v", got)
			}
			continue
		}
		if got.Kind != KindText || got.Text() != tc.want {
			t.Fatalf("canonicalize_pt_diploma_ref = %q, want %q", got.Text(), tc.want)
		}
	}

	// --- 4) Complex PL/pgSQL normalize_pt_diploma_ref ---
	complexCases := []struct {
		kind   Value
		num    Value
		want   string
		isNull bool
	}{
		{
			kind: TextStringValue("  Decreto-Lei  "),
			num:  TextStringValue("  n.º 42-A / 2024  "),
			want: "decreto-lei:42-A/2024",
		},
		{
			kind: TextStringValue("DL"),
			num:  TextStringValue("No. 10 / 2025"),
			want: "decreto-lei:10/2025",
		},
		{
			kind: TextStringValue("  Acórdão "),
			num:  TextStringValue("nº 88/2025-b"),
			want: "acordao:88/2025-B",
		},
		{
			kind: TextStringValue("Port."),
			num:  TextStringValue("N. 312/2023"),
			want: "portaria:312/2023",
		},
		{
			kind: TextStringValue("Lei"),
			num:  TextStringValue("  58 / 2019  "),
			want: "lei:58/2019",
		},
		{
			kind: TextStringValue("  Resolução do Conselho de Ministros  "),
			num:  TextStringValue("n.º 15/2024"),
			want: "resolucao-do-conselho-de-ministros:15/2024",
		},
		{
			kind:   NullValue(),
			num:    TextStringValue("10/2024"),
			isNull: true,
		},
	}
	for _, tc := range complexCases {
		got, err := fnComplex.EvalInto([]Value{tc.kind, tc.num}, scratch)
		if err != nil {
			t.Fatalf("normalize_pt_diploma_ref(%q, %q) err: %v", tc.kind.Text(), tc.num.Text(), err)
		}
		if tc.isNull {
			if !got.IsNull() {
				t.Fatalf("expected NULL, got %v", got)
			}
			continue
		}
		if got.Kind != KindText || got.Text() != tc.want {
			t.Fatalf("normalize_pt_diploma_ref(%q, %q) = %q, want %q", tc.kind.Text(), tc.num.Text(), got.Text(), tc.want)
		}
	}
}

func TestZeroAllocWarmExecution(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("skipping strict testing.AllocsPerRun == 0 assertions under -race")
	}

	reg := NewRegistry()
	fnUnaccent, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		t.Fatal(err)
	}
	fnJoinArr, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		t.Fatal(err)
	}
	fnCanon, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef)
	if err != nil {
		t.Fatal(err)
	}
	fnComplex, err := reg.RegisterDDL(ddlComplexPTDiplomaRef)
	if err != nil {
		t.Fatal(err)
	}

	// Additional nested/recursive/ext/builtin functions for zero-alloc coverage.
	fnHelper, err := reg.Register(FuncSpec{
		Name:       "norm_tag",
		Params:     []ParamSpec{{Name: "s", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT upper(trim(public.unaccent('public.unaccent', s)))`,
		Strict:     true,
		Volatility: VolatilityImmutable,
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = fnHelper

	fnNested, err := reg.Register(FuncSpec{
		Name:       "tag_pair",
		Params:     []ParamSpec{{Name: "a", Type: "TEXT"}, {Name: "b", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT norm_tag(a) || '/' || norm_tag(b)`,
		Strict:     true,
	})
	if err != nil {
		t.Fatal(err)
	}

	fnFact, err := reg.Register(FuncSpec{
		Name:       "fact",
		Params:     []ParamSpec{{Name: "n", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Language:   "plpgsql",
		Body: `
			BEGIN
				IF n <= 1 THEN
					RETURN 1;
				END IF;
				RETURN n * fact(n - 1);
			END;
		`,
		Strict: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	fnLoopSum, err := reg.Register(FuncSpec{
		Name:       "sum_range",
		Params:     []ParamSpec{{Name: "n", Type: "BIGINT"}},
		ReturnType: "BIGINT",
		Language:   "plpgsql",
		Body: `
			DECLARE
				acc BIGINT := 0;
			BEGIN
				FOR i IN 1..n LOOP
					acc := acc + i;
				END LOOP;
				RETURN acc;
			END;
		`,
	})
	if err != nil {
		t.Fatal(err)
	}

	reg.SetExtLookup(func(name string, args []Value, scratch *EvalScratch) (Value, bool, error) {
		if name == "ext_tag" && len(args) == 1 && args[0].Kind == KindText {
			start := len(scratch.Arena())
			buf := append(scratch.Arena(), "EXT:"...)
			buf = append(buf, args[0].Bytes...)
			scratch.SetArena(buf)
			return TextValue(buf[start:]), true, nil
		}
		return NullValue(), false, nil
	})
	fnExtBridge, err := reg.Register(FuncSpec{
		Name:       "call_ext_tag",
		Params:     []ParamSpec{{Name: "s", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT ext_tag(trim(s))`,
	})
	if err != nil {
		t.Fatal(err)
	}

	fnKitchenSink, err := reg.Register(FuncSpec{
		Name:       "kitchen_sink",
		Params:     []ParamSpec{{Name: "s", Type: "TEXT"}, {Name: "k", Type: "BIGINT"}},
		ReturnType: "TEXT",
		Language:   "plpgsql",
		Body: `
			DECLARE
				parts TEXT;
				out   TEXT;
			BEGIN
				parts := string_to_array(replace(trim(s), ';', ','), ',');
				out := concat_ws('|',
					left(split_part(s, ',', 1), 4),
					right(s, 3),
					lpad(k::text, 4, '0'),
					array_length(parts, 1)::text,
					cardinality(parts)::text,
					strpos(s, ',')::text
				);
				IF out ILIKE '%0042%' AND out ~ '^[A-Za-z0-9|]+$' THEN
					RETURN out;
				END IF;
				RETURN out;
			END;
		`,
	})
	if err != nil {
		t.Fatal(err)
	}

	scratch := NewEvalScratch()
	var sink Value
	var evalErr error

	unaccentArgs := []Value{TextValue([]byte("Acórdão n.º 42/2024 — Contratação Pública"))}
	assertZeroAllocs(t, "immutable_unaccent", func() {
		sink, evalErr = fnUnaccent.EvalInto(unaccentArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "Acordao n.º 42/2024 — Contratacao Publica" {
		t.Fatalf("immutable_unaccent = %q err=%v", sink.Text(), evalErr)
	}

	nullArgs := []Value{NullValue()}
	assertZeroAllocs(t, "immutable_unaccent(STRICT NULL)", func() {
		sink, evalErr = fnUnaccent.EvalInto(nullArgs, scratch)
	})
	if evalErr != nil || !sink.IsNull() {
		t.Fatalf("immutable_unaccent(NULL) = %v err=%v", sink, evalErr)
	}

	joinJSONArgs := []Value{ArrayValue([]byte(`["Constituição","República","Portuguesa","Artigo 1.º"]`))}
	assertZeroAllocs(t, "immutable_join_arr(JSON)", func() {
		sink, evalErr = fnJoinArr.EvalInto(joinJSONArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "Constituição República Portuguesa Artigo 1.º" {
		t.Fatalf("immutable_join_arr(JSON) = %q err=%v", sink.Text(), evalErr)
	}

	joinPGArgs := []Value{TextValue([]byte(`{constituição,"república, pt",NULL,portuguesa}`))}
	assertZeroAllocs(t, "immutable_join_arr(PG)", func() {
		sink, evalErr = fnJoinArr.EvalInto(joinPGArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "constituição república, pt portuguesa" {
		t.Fatalf("immutable_join_arr(PG) = %q err=%v", sink.Text(), evalErr)
	}

	canonArgs := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte(" 42-a/2024 "))}
	assertZeroAllocs(t, "canonicalize_pt_diploma_ref", func() {
		sink, evalErr = fnCanon.EvalInto(canonArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "decreto-lei:42-A/2024" {
		t.Fatalf("canonicalize_pt_diploma_ref = %q err=%v", sink.Text(), evalErr)
	}

	complexArgs := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte("  n.º 42-A / 2024  "))}
	assertZeroAllocs(t, "normalize_pt_diploma_ref(DECLARE+IF+regexp_replace)", func() {
		sink, evalErr = fnComplex.EvalInto(complexArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "decreto-lei:42-A/2024" {
		t.Fatalf("normalize_pt_diploma_ref = %q err=%v", sink.Text(), evalErr)
	}

	assertZeroAllocs(t, "Registry.EvalInto(public.immutable_unaccent)", func() {
		sink, evalErr = reg.EvalInto("public.immutable_unaccent", unaccentArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "Acordao n.º 42/2024 — Contratacao Publica" {
		t.Fatalf("Registry.EvalInto = %q err=%v", sink.Text(), evalErr)
	}

	nestedArgs := []Value{TextValue([]byte(" ação ")), TextValue([]byte(" revisão "))}
	assertZeroAllocs(t, "nested_user_func_call", func() {
		sink, evalErr = fnNested.EvalInto(nestedArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "ACAO/REVISAO" {
		t.Fatalf("tag_pair = %q err=%v", sink.Text(), evalErr)
	}

	factArgs := []Value{Int64Value(10)}
	assertZeroAllocs(t, "recursive_factorial(10)", func() {
		sink, evalErr = fnFact.EvalInto(factArgs, scratch)
	})
	if evalErr != nil || sink.Int64 != 3628800 {
		t.Fatalf("fact(10) = %v err=%v", sink, evalErr)
	}

	loopArgs := []Value{Int64Value(100)}
	assertZeroAllocs(t, "plpgsql_for_loop(100)", func() {
		sink, evalErr = fnLoopSum.EvalInto(loopArgs, scratch)
	})
	if evalErr != nil || sink.Int64 != 5050 {
		t.Fatalf("sum_range(100) = %v err=%v", sink, evalErr)
	}

	extArgs := []Value{TextValue([]byte("  stj  "))}
	assertZeroAllocs(t, "ext_lookup_bridge", func() {
		sink, evalErr = fnExtBridge.EvalInto(extArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "EXT:stj" {
		t.Fatalf("call_ext_tag = %q err=%v", sink.Text(), evalErr)
	}

	ksArgs := []Value{TextValue([]byte("alpha,beta;gamma")), Int64Value(42)}
	assertZeroAllocs(t, "kitchen_sink_builtins_and_regex", func() {
		sink, evalErr = fnKitchenSink.EvalInto(ksArgs, scratch)
	})
	if evalErr != nil || sink.Text() != "alph|mma|0042|3|3|6" {
		t.Fatalf("kitchen_sink = %q err=%v", sink.Text(), evalErr)
	}
}

func TestBuiltinsAndOperators(t *testing.T) {
	s := NewEvalScratch()
	evalSQL := func(body string, params []ParamSpec, args ...Value) Value {
		t.Helper()
		fn, err := Compile(FuncSpec{
			Name:       "test_expr",
			Params:     params,
			ReturnType: "text",
			Language:   "sql",
			Body:       "SELECT " + body,
		})
		if err != nil {
			t.Fatalf("Compile(%q): %v", body, err)
		}
		v, err := fn.EvalInto(args, s)
		if err != nil {
			t.Fatalf("Eval(%q): %v", body, err)
		}
		return v
	}

	// Positional params $1, $2
	if got := evalSQL(`$1 || '-' || $2`, []ParamSpec{{Type: "TEXT"}, {Type: "INT"}}, TextStringValue("art"), Int64Value(7)); got.Text() != "art-7" {
		t.Fatalf("positional params = %q", got.Text())
	}

	// String builtins
	if got := evalSQL(`lower('ÁÉÍÓÚ ÇÃÕ ABC')`, nil); got.Text() != "áéíóú çãõ abc" {
		t.Fatalf("lower = %q", got.Text())
	}
	if got := evalSQL(`upper('áéíóú çãõ abc')`, nil); got.Text() != "ÁÉÍÓÚ ÇÃÕ ABC" {
		t.Fatalf("upper = %q", got.Text())
	}
	if got := evalSQL(`LoWeR('İΣK') || UpPeR('ıςſ')`, nil); got.Text() != "iσkIΣS" {
		t.Fatalf("Unicode case conversion = %q", got.Text())
	}
	if got := evalSQL(`btrim('xxhelloxx', 'x')`, nil); got.Text() != "hello" {
		t.Fatalf("btrim = %q", got.Text())
	}
	if got := evalSQL(`ltrim('xxhelloxx', 'x')`, nil); got.Text() != "helloxx" {
		t.Fatalf("ltrim = %q", got.Text())
	}
	if got := evalSQL(`rtrim('xxhelloxx', 'x')`, nil); got.Text() != "xxhello" {
		t.Fatalf("rtrim = %q", got.Text())
	}
	if got := evalSQL(`TRIM(BOTH '/' FROM '//a/b//')`, nil); got.Text() != "a/b" {
		t.Fatalf("TRIM BOTH FROM = %q", got.Text())
	}
	if got := evalSQL(`TRIM(LEADING '0' FROM '0042')`, nil); got.Text() != "42" {
		t.Fatalf("TRIM LEADING FROM = %q", got.Text())
	}
	if got := evalSQL(`TRIM(TRAILING '.' FROM 'art. 1...')`, nil); got.Text() != "art. 1" {
		t.Fatalf("TRIM TRAILING FROM = %q", got.Text())
	}
	if got := evalSQL(`char_length('ação')`, nil); got.Int64 != 4 {
		t.Fatalf("char_length('ação') = %d, want 4", got.Int64)
	}
	if got := evalSQL(`octet_length('ação')`, nil); got.Int64 != 6 {
		t.Fatalf("octet_length('ação') = %d, want 6", got.Int64)
	}
	if got := evalSQL(`replace('a-b-c', '-', '/')`, nil); got.Text() != "a/b/c" {
		t.Fatalf("replace = %q", got.Text())
	}
	if got := evalSQL(`split_part('a/b/c/d', '/', 2)`, nil); got.Text() != "b" {
		t.Fatalf("split_part(2) = %q", got.Text())
	}
	if got := evalSQL(`split_part('a/b/c/d', '/', -1)`, nil); got.Text() != "d" {
		t.Fatalf("split_part(-1) = %q", got.Text())
	}
	if got := evalSQL(`split_part('a/b/c/d', '/', 9)`, nil); got.Text() != "" {
		t.Fatalf("split_part(9) = %q", got.Text())
	}
	if got := evalSQL(`substring('Constituição', 2, 5)`, nil); got.Text() != "onsti" {
		t.Fatalf("substring = %q", got.Text())
	}
	if got := evalSQL(`SUBSTRING('ação legal' FROM 1 FOR 4)`, nil); got.Text() != "ação" {
		t.Fatalf("SUBSTRING FROM FOR = %q", got.Text())
	}
	if got := evalSQL(`substr('abcde', -1, 3)`, nil); got.Text() != "a" {
		t.Fatalf("substr negative start = %q", got.Text())
	}
	if got := evalSQL(`left('ação!', 4)`, nil); got.Text() != "ação" {
		t.Fatalf("left = %q", got.Text())
	}
	if got := evalSQL(`left('ação!', -1)`, nil); got.Text() != "ação" {
		t.Fatalf("left(-1) = %q", got.Text())
	}
	if got := evalSQL(`right('ação!', 3)`, nil); got.Text() != "ão!" {
		t.Fatalf("right = %q", got.Text())
	}
	if got := evalSQL(`right('ação!', -2)`, nil); got.Text() != "ão!" {
		t.Fatalf("right(-2) = %q", got.Text())
	}
	if got := evalSQL(`strpos('ação legal', 'legal')`, nil); got.Int64 != 6 {
		t.Fatalf("strpos = %d, want 6", got.Int64)
	}
	if got := evalSQL(`POSITION('ão' IN 'ação')`, nil); got.Int64 != 3 {
		t.Fatalf("POSITION = %d, want 3", got.Int64)
	}
	if got := evalSQL(`lpad('42', 5, '0')`, nil); got.Text() != "00042" {
		t.Fatalf("lpad = %q", got.Text())
	}
	if got := evalSQL(`rpad('hi', 5, 'ab')`, nil); got.Text() != "hiaba" {
		t.Fatalf("rpad = %q", got.Text())
	}
	if got := evalSQL(`concat('a', NULL, 42, true)`, nil); got.Text() != "a42true" {
		t.Fatalf("concat = %q", got.Text())
	}
	if got := evalSQL(`concat_ws('-', 'a', NULL, 'b', 3)`, nil); got.Text() != "a-b-3" {
		t.Fatalf("concat_ws = %q", got.Text())
	}
	if got := evalSQL(`'a' || NULL`, nil); !got.IsNull() {
		t.Fatalf("'a' || NULL = %v, want NULL", got)
	}

	// Array builtins
	if got := evalSQL(`array_to_string('["a", null, "b"]', ',', 'N/A')`, nil); got.Text() != "a,N/A,b" {
		t.Fatalf("array_to_string 3-arg JSON = %q", got.Text())
	}
	if got := evalSQL(`array_to_string('{a,NULL,b}', ',', 'N/A')`, nil); got.Text() != "a,N/A,b" {
		t.Fatalf("array_to_string 3-arg PG = %q", got.Text())
	}
	if got := evalSQL(`array_length('[]', 1)`, nil); !got.IsNull() {
		t.Fatalf("array_length empty = %v, want NULL", got)
	}
	if got := evalSQL(`cardinality('[]')`, nil); got.Int64 != 0 {
		t.Fatalf("cardinality empty = %d, want 0", got.Int64)
	}
	if got := evalSQL(`cardinality('{a,b,NULL,c}')`, nil); got.Int64 != 4 {
		t.Fatalf("cardinality PG = %d, want 4", got.Int64)
	}
	if got := evalSQL(`array_to_string(string_to_array('a,x,b', ',', 'x'), '-', '?')`, nil); got.Text() != "a-?-b" {
		t.Fatalf("string_to_array + array_to_string = %q", got.Text())
	}
	if got := evalSQL(`array_to_string(string_to_array('ação', NULL), '.')`, nil); got.Text() != "a.ç.ã.o" {
		t.Fatalf("string_to_array NULL delim = %q", got.Text())
	}

	// Regexp match & operators
	if got := evalSQL(`array_to_string(regexp_match('DL 42/2024', '([A-Z]+)\s+([0-9]+)/([0-9]+)'), ':')`, nil); got.Text() != "DL:42:2024" {
		t.Fatalf("regexp_match captures = %q", got.Text())
	}
	if got := evalSQL(`regexp_match('abc', 'xyz')`, nil); !got.IsNull() {
		t.Fatalf("regexp_match miss = %v, want NULL", got)
	}
	if got := evalSQL(`'Acordao 42/2024' ~ '^Acordao\s+[0-9]+'`, nil); !got.Bool {
		t.Fatalf("~ operator expected true")
	}
	if got := evalSQL(`'acordao 42/2024' ~* '^ACORDAO'`, nil); !got.Bool {
		t.Fatalf("~* operator expected true")
	}
	if got := evalSQL(`'abc' !~ '[0-9]'`, nil); !got.Bool {
		t.Fatalf("!~ operator expected true")
	}

	// LIKE / ILIKE
	if got := evalSQL(`'Constituição_2024' LIKE 'Const%\_2024'`, nil); !got.Bool {
		t.Fatalf("LIKE escaped underscore expected true")
	}
	if got := evalSQL(`'Acórdão STJ' ILIKE '%stj'`, nil); !got.Bool {
		t.Fatalf("ILIKE expected true")
	}
	if got := evalSQL(`'abc' NOT LIKE 'z%'`, nil); !got.Bool {
		t.Fatalf("NOT LIKE expected true")
	}

	// NULL / Conditional / Casts / Math
	if got := evalSQL(`COALESCE(NULL, NULL, 'ok', (1 / 0)::text)`, nil); got.Text() != "ok" {
		t.Fatalf("COALESCE short-circuit = %q", got.Text())
	}
	if got := evalSQL(`NULLIF(5, 5)`, nil); !got.IsNull() {
		t.Fatalf("NULLIF(5,5) expected NULL")
	}
	if got := evalSQL(`NULLIF(5, 6)`, nil); got.Int64 != 5 {
		t.Fatalf("NULLIF(5,6) = %v", got)
	}
	if got := evalSQL(`CASE 'b' WHEN 'a' THEN 1 WHEN 'b' THEN 2 ELSE 3 END`, nil); got.Int64 != 2 {
		t.Fatalf("simple CASE = %v", got)
	}
	if got := evalSQL(`CASE WHEN 1 > 2 THEN 'no' WHEN 2 > 1 THEN 'yes' ELSE 'other' END`, nil); got.Text() != "yes" {
		t.Fatalf("searched CASE = %v", got)
	}
	if got := evalSQL(`'42'::int + '8'::bigint`, nil); got.Int64 != 50 {
		t.Fatalf("int/bigint cast = %v", got)
	}
	if got := evalSQL(`'3.25'::float8 + 0.75`, nil); got.Float != 4.0 {
		t.Fatalf("float8 cast = %v", got)
	}
	if got := evalSQL(`'yes'::boolean AND NOT ('off'::bool)`, nil); !got.Bool {
		t.Fatalf("bool cast expected true")
	}
	if got := evalSQL(`CAST(123 AS TEXT)`, nil); got.Text() != "123" {
		t.Fatalf("CAST AS TEXT = %q", got.Text())
	}
	if got := evalSQL(`abs(-42)`, nil); got.Int64 != 42 {
		t.Fatalf("abs(-42) = %v", got)
	}
	if got := evalSQL(`round(3.14159, 2)`, nil); got.Float != 3.14 {
		t.Fatalf("round = %v", got)
	}
	if got := evalSQL(`floor(3.9)`, nil); got.Float != 3.0 {
		t.Fatalf("floor = %v", got)
	}
	if got := evalSQL(`ceil(3.1)`, nil); got.Float != 4.0 {
		t.Fatalf("ceil = %v", got)
	}
	if got := evalSQL(`least(10, NULL, 3, 7)`, nil); got.Int64 != 3 {
		t.Fatalf("least = %v", got)
	}
	if got := evalSQL(`greatest(10, NULL, 3, 7)`, nil); got.Int64 != 10 {
		t.Fatalf("greatest = %v", got)
	}

	// SQL 3-valued logic truth table & short-circuit safety
	if got := evalSQL(`FALSE AND (1 / 0 = 1)`, nil); got.Kind != KindBool || got.Bool {
		t.Fatalf("FALSE AND short-circuit = %v", got)
	}
	if got := evalSQL(`TRUE OR (1 / 0 = 1)`, nil); got.Kind != KindBool || !got.Bool {
		t.Fatalf("TRUE OR short-circuit = %v", got)
	}
	if got := evalSQL(`NULL AND FALSE`, nil); got.Kind != KindBool || got.Bool {
		t.Fatalf("NULL AND FALSE = %v, want false", got)
	}
	if got := evalSQL(`NULL AND TRUE`, nil); !got.IsNull() {
		t.Fatalf("NULL AND TRUE = %v, want NULL", got)
	}
	if got := evalSQL(`NULL OR TRUE`, nil); got.Kind != KindBool || !got.Bool {
		t.Fatalf("NULL OR TRUE = %v, want true", got)
	}
	if got := evalSQL(`NULL OR FALSE`, nil); !got.IsNull() {
		t.Fatalf("NULL OR FALSE = %v, want NULL", got)
	}
	if got := evalSQL(`NULL IS DISTINCT FROM 1`, nil); !got.Bool {
		t.Fatalf("NULL IS DISTINCT FROM 1 expected true")
	}
	if got := evalSQL(`NULL IS NOT DISTINCT FROM NULL`, nil); !got.Bool {
		t.Fatalf("NULL IS NOT DISTINCT FROM NULL expected true")
	}
	if got := evalSQL(`5 BETWEEN 1 AND 10 AND 5 IN (1, 3, 5, 7)`, nil); !got.Bool {
		t.Fatalf("BETWEEN and IN expected true")
	}
}

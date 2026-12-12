package sqlfunc

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
)

// ---------------------------------------------------------------------------
// LexSimplex & Complex PL/pgSQL Function Definitions
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 1. LexSimplex Functions + Complex PL/pgSQL Function Tests
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 2. Strict Zero-Alloc Verification (testing.AllocsPerRun == 0)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 3. Comprehensive Builtin, Operator, Cast & 3VL Coverage
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 4. PL/pgSQL Control Flow Tests
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 5. Differential PikeVM vs Standard Go regexp.Regexp Test
// ---------------------------------------------------------------------------

func TestPikeVMMatchesStdRegexp(t *testing.T) {
	cases := []struct {
		pattern string
		flags   string
		src     string
		repl    string
	}{
		{`\s+`, "g", "  a   b\t\nc  ", " "},
		{`[^a-z0-9]+`, "g", "decreto-lei n.º 42/2024!", "_"},
		{`^(NO\.?|N\.?[º°]?)\s*`, "i", "n.º 42/2024", ""},
		{`^(NO\.?|N\.?[º°]?)\s*`, "i", "NO.   12/2025", ""},
		{`(dl|decreto[- ]?lei)\s+([0-9]+/[0-9]+)`, "i", "Ref: Decreto-Lei 10/2024 ok", `[\1:\2]`},
		{`([a-z]+)([0-9]+)`, "g", "ab12 cd34 ef56", `\2-\1`},
		{`a|ab`, "", "ab", `[\&]`},
		{`ab|a`, "", "ab", `[\&]`},
		{`a+?b`, "g", "aaab aab ab", `X`},
		{`a*`, "g", "ab", "X"},
		{`^`, "g", "abc", ">"},
		{`$`, "g", "abc", "<"},
		{`\b[a-z]{2}\b`, "gi", "a bb CCC dd e", `(\&)`},
		{`^foo`, "m", "bar\nfoo\nbaz", "FOO"},
		{`a.b`, "s", "a\nb", "MATCH"},
		{`a.b`, "", "a\nb", "MATCH"},
		{`([áéíóúç]+)`, "g", "Acórdão ação", `<\&>`},
		{`(a+)+b`, "", strings.Repeat("a", 40) + "c", "X"}, // ReDoS resistance check!
	}

	var ps pikeScratch
	var dst []byte

	for _, tc := range cases {
		re, err := compilePGRegex(tc.pattern, tc.flags, false)
		if err != nil {
			t.Fatalf("compilePGRegex(%q, %q): %v", tc.pattern, tc.flags, err)
		}
		src := []byte(tc.src)

		// 1) Match parity
		gotMatch := re.match(src, &ps)
		wantMatch := re.stdRe.Match(src)
		if gotMatch != wantMatch {
			t.Fatalf("match(%q, %q, %q) = %v, stdlib = %v", tc.pattern, tc.flags, tc.src, gotMatch, wantMatch)
		}

		// 2) First submatch indices parity
		gotFound := re.findSubmatch(src, 0, &ps, true)
		wantIdx := re.stdRe.FindSubmatchIndex(src)
		if gotFound != (wantIdx != nil) {
			t.Fatalf("findSubmatch(%q, %q) found=%v, stdlib=%v", tc.pattern, tc.src, gotFound, wantIdx)
		}
		if gotFound {
			gotCaps := ps.bestCap[:re.numCap]
			if len(gotCaps) != len(wantIdx) {
				t.Fatalf("cap len mismatch: got %v, want %v", gotCaps, wantIdx)
			}
			for i := range wantIdx {
				if gotCaps[i] != wantIdx[i] {
					t.Fatalf("submatch(%q, %q) cap[%d]=%d, stdlib=%d (got=%v want=%v)",
						tc.pattern, tc.src, i, gotCaps[i], wantIdx[i], gotCaps, wantIdx)
				}
			}
		}

		// 3) Replacement parity (translating PG \1..\9 / \& -> Go ${1}..${9} / ${0})
		dst, err = re.appendReplacePG(dst[:0], src, []byte(tc.repl), &ps)
		if err != nil {
			t.Fatalf("appendReplacePG(%q, %q): %v", tc.pattern, tc.src, err)
		}
		goRepl := pgReplToGoRepl(tc.repl)
		var wantRepl string
		if re.global {
			wantRepl = re.stdRe.ReplaceAllString(tc.src, goRepl)
		} else {
			if loc := re.stdRe.FindStringSubmatchIndex(tc.src); loc != nil {
				expanded := re.stdRe.ExpandString(nil, goRepl, tc.src, loc)
				wantRepl = tc.src[:loc[0]] + string(expanded) + tc.src[loc[1]:]
			} else {
				wantRepl = tc.src
			}
		}
		if string(dst) != wantRepl {
			t.Fatalf("replace(%q, %q, %q, %q) = %q, stdlib = %q",
				tc.pattern, tc.flags, tc.src, tc.repl, string(dst), wantRepl)
		}
	}

	// Verify stdRe is populated on compiledRegex.
	re, err := compilePGRegex(`^[0-9]+$`, "", false)
	if err != nil || re.stdRe == nil || !re.stdRe.MatchString("12345") {
		t.Fatalf("cached *regexp.Regexp check failed: %v", err)
	}
	_ = regexp.MustCompile
}

func pgReplToGoRepl(pg string) string {
	var b strings.Builder
	for i := 0; i < len(pg); i++ {
		if pg[i] == '$' {
			b.WriteString("$$")
			continue
		}
		if pg[i] == '\\' && i+1 < len(pg) {
			c := pg[i+1]
			switch {
			case c == '&':
				b.WriteString("${0}")
				i++
				continue
			case c == '\\':
				b.WriteByte('\\')
				i++
				continue
			case c >= '1' && c <= '9':
				b.WriteString("${")
				b.WriteByte(c)
				b.WriteByte('}')
				i++
				continue
			}
		}
		b.WriteByte(pg[i])
	}
	return b.String()
}

// ---------------------------------------------------------------------------
// 6. DoS Guards: Infinite Loops, Recursion Depth, Output Cap, Div0
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// 7. Registry Overloads, Defaults, Schema Resolution & Persistence Roundtrip
// ---------------------------------------------------------------------------

func TestRegistryOverloadsAndPersistence(t *testing.T) {
	reg := NewRegistry()

	if _, err := reg.RegisterDDL(ddlImmutableUnaccent); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlImmutableJoinArr); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlComplexPTDiplomaRef); err != nil {
		t.Fatal(err)
	}

	// Same name, different arity + default parameter overload.
	if _, err := reg.Register(FuncSpec{
		Name:       "fmt_code",
		Params:     []ParamSpec{{Name: "a", Type: "TEXT"}},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT upper(a)`,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.Register(FuncSpec{
		Name: "fmt_code",
		Params: []ParamSpec{
			{Name: "a", Type: "TEXT"},
			{Name: "b", Type: "TEXT"},
			{Name: "sep", Type: "TEXT", Default: "'-'", HasDefault: true},
		},
		ReturnType: "TEXT",
		Language:   "sql",
		Body:       `SELECT upper(a) || sep || upper(b)`,
	}); err != nil {
		t.Fatal(err)
	}

	// Duplicate without OrReplace must fail.
	if _, err := reg.Register(FuncSpec{
		Name:     "fmt_code",
		Params:   []ParamSpec{{Name: "a", Type: "TEXT"}},
		Language: "sql",
		Body:     `SELECT lower(a)`,
	}); !errors.Is(err, ErrFunctionExists) {
		t.Fatalf("duplicate register err = %v, want ErrFunctionExists", err)
	}

	// Custom schema isolation.
	if _, err := reg.Register(FuncSpec{
		Schema:   "legal",
		Name:     "fmt_code",
		Params:   []ParamSpec{{Name: "a", Type: "TEXT"}},
		Language: "sql",
		Body:     `SELECT 'LEGAL:' || upper(a)`,
	}); err != nil {
		t.Fatal(err)
	}

	scratch := NewEvalScratch()
	v, err := reg.EvalInto("fmt_code", []Value{TextStringValue("dl")}, scratch)
	if err != nil || v.Text() != "DL" {
		t.Fatalf("fmt_code(1) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("fmt_code", []Value{TextStringValue("dl"), TextStringValue("42")}, scratch)
	if err != nil || v.Text() != "DL-42" {
		t.Fatalf("fmt_code(2 with default) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("fmt_code", []Value{TextStringValue("dl"), TextStringValue("42"), TextStringValue(":")}, scratch)
	if err != nil || v.Text() != "DL:42" {
		t.Fatalf("fmt_code(3) = %q err=%v", v.Text(), err)
	}
	v, err = reg.EvalInto("legal.fmt_code", []Value{TextStringValue("dl")}, scratch)
	if err != nil || v.Text() != "LEGAL:DL" {
		t.Fatalf("legal.fmt_code(1) = %q err=%v", v.Text(), err)
	}

	// Atomic Save & Load persistence roundtrip.
	dir := t.TempDir()
	snapPath := filepath.Join(dir, "pg_proc_functions.json")
	if err := reg.Save(snapPath); err != nil {
		t.Fatalf("Save: %v", err)
	}

	// Verify no leftover temp files in directory.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "pg_proc_functions.json" {
		t.Fatalf("unexpected files after atomic Save: %v", entries)
	}

	loaded := NewRegistry()
	if err := loaded.Load(snapPath); err != nil {
		t.Fatalf("Load: %v", err)
	}

	wantSpecs := reg.List()
	gotSpecs := loaded.List()
	if len(gotSpecs) != len(wantSpecs) {
		t.Fatalf("loaded List len = %d, want %d", len(gotSpecs), len(wantSpecs))
	}
	for i := range wantSpecs {
		if gotSpecs[i].QualifiedName() != wantSpecs[i].QualifiedName() ||
			len(gotSpecs[i].Params) != len(wantSpecs[i].Params) ||
			gotSpecs[i].Language != wantSpecs[i].Language ||
			gotSpecs[i].Strict != wantSpecs[i].Strict ||
			gotSpecs[i].Volatility != wantSpecs[i].Volatility ||
			gotSpecs[i].Parallel != wantSpecs[i].Parallel {
			t.Fatalf("spec[%d] mismatch after Load:\n got=%+v\nwant=%+v", i, gotSpecs[i], wantSpecs[i])
		}
	}

	// Evaluate reloaded functions.
	v, err = loaded.EvalInto("public.immutable_unaccent", []Value{TextStringValue("Contratação Pública")}, scratch)
	if err != nil || v.Text() != "Contratacao Publica" {
		t.Fatalf("loaded immutable_unaccent = %q err=%v", v.Text(), err)
	}
	v, err = loaded.EvalInto("normalize_pt_diploma_ref", []Value{TextStringValue("Acórdão"), TextStringValue("n.º 12/2025")}, scratch)
	if err != nil || v.Text() != "acordao:12/2025" {
		t.Fatalf("loaded normalize_pt_diploma_ref = %q err=%v", v.Text(), err)
	}

	// Corrupt snapshot must NOT corrupt live registry.
	badPath := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(badPath, []byte(`{"version": 1, "functions": [{"name":"bad","language":"sql","body":"SELECT ("}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := loaded.Load(badPath); err == nil {
		t.Fatalf("expected error loading corrupt snapshot")
	}
	if loaded.Count() != len(wantSpecs) {
		t.Fatalf("live registry corrupted after failed Load: count=%d want=%d", loaded.Count(), len(wantSpecs))
	}

	// Drop exact overload vs Drop all overloads.
	if err := loaded.Drop("fmt_code", 1); err != nil {
		t.Fatalf("Drop(fmt_code, 1): %v", err)
	}
	if _, ok := loaded.Lookup("fmt_code", 1); ok {
		t.Fatalf("fmt_code(1) still present after Drop")
	}
	if _, ok := loaded.Lookup("fmt_code", 2); !ok {
		t.Fatalf("fmt_code(2) should remain after dropping arity 1")
	}
	if err := loaded.Drop("fmt_code", 1); !errors.Is(err, ErrFunctionNotFound) {
		t.Fatalf("second Drop err = %v, want ErrFunctionNotFound", err)
	}
}

// ---------------------------------------------------------------------------
// 8. Concurrency & Race Safety Test
// ---------------------------------------------------------------------------

func TestRegistryConcurrencyRace(t *testing.T) {
	reg := NewRegistry()
	if _, err := reg.RegisterDDL(ddlImmutableUnaccent); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlImmutableJoinArr); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterDDL(ddlComplexPTDiplomaRef); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	const workers = 12
	const iters = 300

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			s := NewEvalScratch()
			argU := []Value{TextValue([]byte("Acórdão n.º 42/2024 — Contratação Pública"))}
			argJ := []Value{ArrayValue([]byte(`["lei","decreto","portaria"]`))}
			argC := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte(" n.º 42/2024 "))}

			for i := 0; i < iters; i++ {
				v, err := reg.EvalInto("immutable_unaccent", argU, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("Acordao n.º 42/2024 — Contratacao Publica")) {
					t.Errorf("worker %d unaccent: %q err=%v", id, v.Text(), err)
					return
				}
				v, err = reg.EvalInto("immutable_join_arr", argJ, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("lei decreto portaria")) {
					t.Errorf("worker %d join_arr: %q err=%v", id, v.Text(), err)
					return
				}
				v, err = reg.EvalInto("normalize_pt_diploma_ref", argC, s)
				if err != nil || !bytes.Equal(v.Bytes, []byte("decreto-lei:42/2024")) {
					t.Errorf("worker %d complex: %q err=%v", id, v.Text(), err)
					return
				}
				if i%50 == 0 {
					_ = reg.List()
				}
				if id == 0 && i%75 == 0 {
					if _, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef); err != nil {
						t.Errorf("concurrent OR REPLACE failed: %v", err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
}

// ---------------------------------------------------------------------------
// 9. Benchmarks (ns/op, Mops/s, B/op, allocs/op)
// ---------------------------------------------------------------------------

var benchSink Value

func BenchmarkImmutableUnaccent(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("Acórdão n.º 42/2024 — Contratação Pública"))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableUnaccentStrictNull(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableUnaccent)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{NullValue()}
	s := NewEvalScratch()

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableJoinArrJSON(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{ArrayValue([]byte(`["Constituição","República","Portuguesa","Contratação","Pública"]`))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkImmutableJoinArrPG(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlImmutableJoinArr)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte(`{Constituição,República,Portuguesa,"Contratação Pública"}`))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkCanonicalizePTDiplomaRef(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlCanonicalizePTDiplomaRef)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte("  42-a/2024  "))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

func BenchmarkComplexPLpgSQLDiplomaRef(b *testing.B) {
	reg := NewRegistry()
	fn, err := reg.RegisterDDL(ddlComplexPTDiplomaRef)
	if err != nil {
		b.Fatal(err)
	}
	args := []Value{TextValue([]byte("  Decreto-Lei  ")), TextValue([]byte("  n.º 42-A / 2024  "))}
	s := NewEvalScratch()
	if _, err := fn.EvalInto(args, s); err != nil {
		b.Fatal(err)
	}

	var last Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last, err = fn.EvalInto(args, s)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	benchSink = last
	if sec := b.Elapsed().Seconds(); sec > 0 {
		b.ReportMetric(float64(b.N)/sec/1e6, "Mops/s")
	}
}

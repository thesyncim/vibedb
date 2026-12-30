package query

import (
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibejson/x/byteview"
)

func evalJSONBConcat(left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBConcat(left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb concat", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func evalJSONBDelete(pos int, left, right statementScalarValue, arena *[]byte, intermediate *intermediateBudget, charge *int64) (statementScalarValue, error) {
	var qi qcell.IntermediateBudget
	var qCharge int64
	out, err := sqlscalar.EvalJSONBDelete(pos, left, right, arena, bindQIntBudget(&qi, intermediate), &qCharge)
	if qCharge != 0 && intermediate != nil {
		if rErr := intermediate.reserve("scalar jsonb delete", qCharge); rErr != nil {
			return statementScalarValue{}, rErr
		}
		*charge = saturatedBytes(*charge, qCharge)
	}
	return out, mapWindowErr(err)
}

func requireNumberArg(name string, v statementScalarValue) (float64, error) {
	if v.Direct || v.Exact {
		if n, ok := v.Cell.Int64(); ok {
			return float64(n), nil
		}
	}
	if v.Value.Kind != kindNumber {
		return 0, &ScalarTypeError{Operation: name, Left: valueTypeOfScalar(fromSScalar(v.Value)), Right: TypeNumber}
	}
	if v.Value.IsInt {
		return float64(v.Value.IVal), nil
	}
	f, err := strconv.ParseFloat(byteview.String(v.Value.Num), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, sqlscalar.ErrScalarNumericRange
	}
	return f, nil
}

type stubCatalogFuncProvider struct{}

func (stubCatalogFuncProvider) CurrentDatabase() string { return "appdb" }
func (stubCatalogFuncProvider) CurrentUser() string     { return "alice" }
func (stubCatalogFuncProvider) CurrentSchema() string   { return "public" }
func (stubCatalogFuncProvider) SerialSequence(table, column string) (string, bool) {
	if table == "users" && column == "id" {
		return "users_id_seq", true
	}
	return "", false
}
func (stubCatalogFuncProvider) IndexDef(indexOID int64, columnNo int) (string, bool) {
	if indexOID == 20001 {
		if columnNo == 1 {
			return "email", true
		}
		return "CREATE UNIQUE INDEX users_email_key ON public.users USING btree (email)", true
	}
	return "", false
}
func (stubCatalogFuncProvider) ConstraintDef(conOID int64) (string, bool) {
	if conOID == 30001 {
		return "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", true
	}
	return "", false
}

func TestSQLScalarFuncORMCompatibility(t *testing.T) {
	seg := FromSegment(mustSegment(t, `{"id":1,"adbin":"nextval('users_id_seq'::regclass)","adrelid":16384,"typ":23,"mod":-1}`))

	// 1. Standalone defaults (no CatalogFuncProvider)
	q1 := `SELECT
		current_schema(),
		pg_catalog.current_schema(),
		current_database(),
		current_user,
		session_user,
		version(),
		pg_catalog.current_schemas(false),
		pg_catalog.current_schemas(true),
		pg_catalog.pg_table_is_visible(adrelid),
		pg_catalog.pg_get_expr(adbin, adrelid),
		pg_catalog.pg_get_expr(adbin, adrelid, true),
		pg_catalog.obj_description(adrelid, 'pg_class'),
		pg_catalog.col_description(adrelid, 1)
	FROM docs`
	res := mustRunScalarSQL(t, []string{`{"id":1,"adbin":"nextval('users_id_seq'::regclass)","adrelid":16384}`}, q1)
	if res.RowCount != 1 {
		t.Fatalf("row count = %d, want 1", res.RowCount)
	}
	wantStrings := map[int]string{
		0:  "public",
		1:  "public",
		2:  "vibedb",
		3:  "postgres",
		4:  "postgres",
		9:  "nextval('users_id_seq'::regclass)",
		10: "nextval('users_id_seq'::regclass)",
	}
	for idx, want := range wantStrings {
		got, ok := res.Columns[idx].Cells[0].Text()
		if !ok || got != want {
			t.Fatalf("col[%d] = %q (ok=%v), want %q", idx, got, ok, want)
		}
	}
	if v, ok := res.Columns[5].Cells[0].Text(); !ok || !strings.Contains(v, "PostgreSQL") {
		t.Fatalf("version() = %q, want PostgreSQL-compatible string", v)
	}
	if got := string(res.Columns[6].Cells[0].JSON()); got != `["public"]` {
		t.Fatalf("current_schemas(false) = %s, want [\"public\"]", got)
	}
	if got := string(res.Columns[7].Cells[0].JSON()); got != `["pg_catalog","public"]` {
		t.Fatalf("current_schemas(true) = %s, want [\"pg_catalog\",\"public\"]", got)
	}
	if b, ok := res.Columns[8].Cells[0].Bool(); !ok || !b {
		t.Fatalf("pg_table_is_visible = (%v, %v), want true", b, ok)
	}
	if !res.Columns[11].Cells[0].IsNull() || !res.Columns[12].Cells[0].IsNull() {
		t.Fatalf("obj_description/col_description expected NULL, got %s / %s", res.Columns[11].Cells[0].JSON(), res.Columns[12].Cells[0].JSON())
	}

	// 2. format_type across built-in PostgreSQL OIDs, typmods, arrays, and NULL typmod.
	qFmt := `SELECT
		pg_catalog.format_type(16, -1),
		pg_catalog.format_type(17, -1),
		pg_catalog.format_type(20, NULL),
		pg_catalog.format_type(21, -1),
		pg_catalog.format_type(23, -1),
		pg_catalog.format_type(25, -1),
		pg_catalog.format_type(700, -1),
		pg_catalog.format_type(701, -1),
		pg_catalog.format_type(1043, -1),
		pg_catalog.format_type(1043, 259),
		pg_catalog.format_type(1082, -1),
		pg_catalog.format_type(1083, -1),
		pg_catalog.format_type(1114, -1),
		pg_catalog.format_type(1184, -1),
		pg_catalog.format_type(1700, -1),
		pg_catalog.format_type(1700, 655364),
		pg_catalog.format_type(2950, -1),
		pg_catalog.format_type(114, -1),
		pg_catalog.format_type(3802, -1),
		pg_catalog.format_type(1009, -1),
		pg_catalog.format_type(NULL, -1)
	FROM docs`
	resFmt := mustRunScalarSQL(t, []string{`{"id":1}`}, qFmt)
	if resFmt.RowCount != 1 {
		t.Fatalf("format_type row count = %d, want 1", resFmt.RowCount)
	}
	wantTypes := []string{
		"boolean",
		"bytea",
		"bigint",
		"smallint",
		"integer",
		"text",
		"real",
		"double precision",
		"character varying",
		"character varying(255)",
		"date",
		"time without time zone",
		"timestamp without time zone",
		"timestamp with time zone",
		"numeric",
		"numeric(10,0)",
		"uuid",
		"json",
		"jsonb",
		"text[]",
	}
	for i, want := range wantTypes {
		got, ok := resFmt.Columns[i].Cells[0].Text()
		if !ok || got != want {
			t.Fatalf("format_type[%d] = %q (ok=%v), want %q", i, got, ok, want)
		}
	}
	if !resFmt.Columns[len(wantTypes)].Cells[0].IsNull() {
		t.Fatalf("format_type(NULL, -1) = %s, want NULL", resFmt.Columns[len(wantTypes)].Cells[0].JSON())
	}

	// 3. With CatalogFuncProvider wired into ExecOptions.
	qProv := `SELECT
		current_database(),
		current_user,
		pg_catalog.pg_get_serial_sequence('users', 'id'),
		pg_catalog.pg_get_serial_sequence('public.users', 'id'),
		pg_catalog.pg_get_serial_sequence('users', 'missing'),
		pg_catalog.pg_get_indexdef(20001),
		pg_catalog.pg_get_indexdef(20001, 1, true),
		pg_catalog.pg_get_constraintdef(30001),
		pg_catalog.pg_get_constraintdef(30001, true)
	FROM docs`
	stmt, err := PrepareStatement(qProv)
	if err != nil {
		t.Fatalf("PrepareStatement(qProv): %v", err)
	}
	defer stmt.Release()
	var exec Exec
	exec.Options.Workers = 1
	exec.Options.CatalogFuncs = stubCatalogFuncProvider{}
	defer exec.Release()
	curProv, err := stmt.RunInto(&exec, seg, nil)
	if err != nil {
		t.Fatalf("RunInto(qProv): %v", err)
	}
	if !curProv.Next() {
		t.Fatal("qProv: missing row")
	}
	wantProv := map[int]string{
		0: "appdb",
		1: "alice",
		2: "public.users_id_seq",
		3: "public.users_id_seq",
		5: "CREATE UNIQUE INDEX users_email_key ON public.users USING btree (email)",
		6: "email",
		7: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE",
		8: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE",
	}
	for idx, want := range wantProv {
		got, ok := curProv.Cell(idx).Text()
		if !ok || got != want {
			t.Fatalf("prov col[%d] = %q (ok=%v), want %q", idx, got, ok, want)
		}
	}
	if !curProv.Cell(4).IsNull() {
		t.Fatalf("missing serial sequence = %s, want NULL", curProv.Cell(4).JSON())
	}
}

func TestTypedZeroAllocScalarEvalParityAndZeroAllocs(t *testing.T) {
	// 1. parseASCIIInt64 matches strconv.ParseInt on boundaries and invalid forms.
	intCases := []string{
		"", "-", "+", "0", "-0", "+0", "42", "-42", "+42", "000123",
		"9223372036854775807", "-9223372036854775808", "+9223372036854775807",
		"9223372036854775808", "-9223372036854775809", "+9223372036854775808",
		"12.3", "1e5", " 1", "1 ", "1_000", "abc",
	}
	for _, s := range intCases {
		want, wantErr := strconv.ParseInt(s, 10, 64)
		got, gotOK := parseASCIIInt64([]byte(s))
		if (wantErr == nil) != gotOK || (gotOK && got != want) {
			t.Fatalf("parseASCIIInt64(%q) = (%d, %v), want (%d, %v)", s, got, gotOK, want, wantErr == nil)
		}
	}
	floatCases := []string{
		"", "-", "+", ".", "-.", "0", "-0", "0.0", "-0.0", "42", "-42.5", "+3.141592653589",
		".5", "1.", "000.00123", "1234567890.12345", "9007199254740992", "9007199254740993",
		"1.230000000000000000", "1e5", "1e-5", "NaN", "Inf", "-Inf", "abc",
	}
	for _, s := range floatCases {
		want, wantErr := strconv.ParseFloat(s, 64)
		wantOK := wantErr == nil && !math.IsNaN(want) && !math.IsInf(want, 0)
		got, gotOK := parseScalarFloat64([]byte(s))
		if gotOK != wantOK || (gotOK && math.Float64bits(got) != math.Float64bits(want)) {
			t.Fatalf("parseScalarFloat64(%q) = (%v/%x, %v), want (%v/%x, %v)",
				s, got, math.Float64bits(got), gotOK, want, math.Float64bits(want), wantOK)
		}
	}

	// 2. formatPGType / appendFormatPGType parity across every parameterized and static branch.
	type fmtCase struct {
		oid, typmod int64
		want        string
	}
	fmtCases := []fmtCase{
		{0, -1, "-"},
		{16, -1, "boolean"},
		{23, -1, "integer"},
		{1042, -1, "character"},
		{1042, 4, "character"},
		{1042, 14, "character(10)"},
		{1043, 4, "character varying"},
		{1043, 259, "character varying(255)"},
		{1083, -1, "time without time zone"},
		{1083, 0, "time(0) without time zone"},
		{1083, 3, "time(3) without time zone"},
		{1114, -1, "timestamp without time zone"},
		{1114, 6, "timestamp(6) without time zone"},
		{1184, -1, "timestamp with time zone"},
		{1184, 6, "timestamp(6) with time zone"},
		{1266, -1, "time with time zone"},
		{1266, 2, "time(2) with time zone"},
		{1560, 0, "bit"},
		{1560, 8, "bit(8)"},
		{1562, 0, "bit varying"},
		{1562, 16, "bit varying(16)"},
		{1700, 4, "numeric"},
		{1700, 655364, "numeric(10,0)"},
		{1700, (12<<16 | 3) + 4, "numeric(12,3)"},
		{99999, -1, "99999"},
	}
	var fmtBuf [64]byte
	for _, tc := range fmtCases {
		if got := sqlscalar.FormatPGType(tc.oid, tc.typmod); got != tc.want {
			t.Fatalf("sqlscalar.FormatPGType(%d, %d) = %q, want %q", tc.oid, tc.typmod, got, tc.want)
		}
		if got := string(appendFormatPGType(fmtBuf[:0], tc.oid, tc.typmod)); got != tc.want {
			t.Fatalf("appendFormatPGType(%d, %d) = %q, want %q", tc.oid, tc.typmod, got, tc.want)
		}
	}

	// 3. Lazy int scalars round-trip through math, concat, JSON, and casts with exact values.
	docs := []string{
		`{"a":-42,"b":7,"s":"x"}`,
		`{"a":-9223372036854775808,"b":-1,"s":"y"}`,
	}
	res := mustRunScalarSQL(t, docs, `SELECT
		ABS(a),
		CONCAT(s, ':', a, ':', SIGN(a), ':', MOD(a, b)),
		CONCAT_WS(',', s, a, FLOOR(b), CEIL(b), ROUND(b), TRUNC(b)),
		JSON_BUILD_OBJECT('a', a, 'm', MOD(a, b)),
		JSON_BUILD_ARRAY(a, SIGN(a), ABS(a)),
		TO_JSON(SIGN(a)),
		CAST(ABS(-42) AS BIGINT),
		CAST(ABS(-42) AS TEXT),
		format_type(1700, 655366)
	FROM docs`)
	if res.RowCount != 2 {
		t.Fatalf("RowCount = %d, want 2", res.RowCount)
	}
	if got := string(res.Columns[0].Cells[0].JSON()); got != "42" {
		t.Fatalf("row0 ABS = %s, want 42", got)
	}
	if got := string(res.Columns[0].Cells[1].JSON()); got != "9223372036854775808" {
		t.Fatalf("row1 ABS(MinInt64) = %s, want 9223372036854775808", got)
	}
	if got, _ := res.Columns[1].Cells[0].Text(); got != "x:-42:-1:0" {
		t.Fatalf("row0 CONCAT = %q, want x:-42:-1:0", got)
	}
	if got, _ := res.Columns[1].Cells[1].Text(); got != "y:-9223372036854775808:-1:0" {
		t.Fatalf("row1 CONCAT(MinInt64) = %q, want y:-9223372036854775808:-1:0", got)
	}
	if got := string(res.Columns[3].Cells[1].JSON()); got != `{"a":-9223372036854775808,"m":0}` {
		t.Fatalf("row1 JSON_BUILD_OBJECT = %s", got)
	}
	if got := string(res.Columns[4].Cells[0].JSON()); got != `[-42,-1,42]` {
		t.Fatalf("row0 JSON_BUILD_ARRAY = %s", got)
	}
	if got := string(res.Columns[5].Cells[0].JSON()); got != `-1` {
		t.Fatalf("row0 TO_JSON = %s", got)
	}
	if got := string(res.Columns[6].Cells[0].JSON()); got != `42` {
		t.Fatalf("row0 CAST BIGINT = %s", got)
	}
	if got, _ := res.Columns[7].Cells[0].Text(); got != `42` {
		t.Fatalf("row0 CAST TEXT = %q", got)
	}
	if got, _ := res.Columns[8].Cells[0].Text(); got != `numeric(10,2)` {
		t.Fatalf("row0 format_type = %q, want numeric(10,2)", got)
	}

	// 4. requireInt64Arg / requireNumberArg exact cellInteger fast path (> 2^53).
	const bigInt int64 = 9007199254740993 // 2^53 + 1
	exactBig := statementScalarValue{
		Exact: true,
		Cell:  toQCell(Cell{kind: TypeNumber, flag: cellInteger, word: uint64(bigInt)}),
	}
	if got, err := requireInt64Arg("f", exactBig); err != nil || got != bigInt {
		t.Fatalf("requireInt64Arg(exactBig) = (%d, %v), want (%d, nil)", got, err, bigInt)
	}
	if got, err := requireNumberArg("f", exactBig); err != nil || got != float64(bigInt) {
		t.Fatalf("requireNumberArg(exactBig) = (%v, %v), want (%v, nil)", got, err, float64(bigInt))
	}

	// 5. classifyComputedNumber extremes.
	for _, tc := range []struct {
		raw   string
		isInt bool
		ival  int64
	}{
		{"", false, 0},
		{"0", true, 0},
		{"-0", true, 0},
		{"+1", false, 0},
		{"9223372036854775807", true, math.MaxInt64},
		{"-9223372036854775808", true, math.MinInt64},
		{"9223372036854775808", false, 0},
		{"-9223372036854775809", false, 0},
		{"1.5", false, 0},
		{"1e2", false, 0},
	} {
		got := classifyComputedNumber([]byte(tc.raw))
		if got.isInt != tc.isInt || (tc.isInt && got.ival != tc.ival) {
			t.Fatalf("classifyComputedNumber(%q) = (isInt=%v, ival=%d), want (isInt=%v, ival=%d)",
				tc.raw, got.isInt, got.ival, tc.isInt, tc.ival)
		}
	}

	// 6. Strict warm 0 allocs/run gates.
	var dst [64]byte
	rawNum := []byte("-9223372036854775808")
	lazyMin := statementScalarValue{Value: toSScalar(scalar{kind: kindNumber, isInt: true, ival: math.MinInt64})}
	assertZero := func(label string, fn func()) {
		t.Helper()
		fn()
		if allocs := alloctest.PerRun(100, fn); allocs != 0 {
			t.Fatalf("%s: allocs/run = %.2f, want 0", label, allocs)
		}
	}
	assertZero("appendFormatPGType", func() {
		_ = appendFormatPGType(dst[:0], 1700, (12<<16|3)+4)
		_ = appendFormatPGType(dst[:0], 1043, 259)
		_ = appendFormatPGType(dst[:0], 1184, 6)
	})
	assertZero("parseASCIIInt64", func() {
		_, _ = parseASCIIInt64(rawNum)
	})
	assertZero("classifyComputedNumber", func() {
		_ = classifyComputedNumber(rawNum)
	})
	assertZero("requireInt64Arg(exact)", func() {
		_, _ = requireInt64Arg("f", exactBig)
	})
	assertZero("requireNumberArg(exact)", func() {
		_, _ = requireNumberArg("f", exactBig)
	})
	assertZero("appendScalarDisplay(lazyInt)", func() {
		_ = appendScalarDisplay(dst[:0], lazyMin)
	})
	assertZero("appendScalarJSON(lazyInt)", func() {
		_ = appendScalarJSON(dst[:0], lazyMin)
	})

	seg := FromSegment(mustSegment(t, docs...))
	stmt, err := PrepareStatement(`SELECT ABS(a), ROUND(b), MOD(a, b), SIGN(a), format_type(1700, 655364) FROM docs`)
	if err != nil {
		t.Fatalf("PrepareStatement: %v", err)
	}
	defer stmt.Release()
	var exec Exec
	exec.Options.Workers = 1
	defer exec.Release()
	assertZero("RunInto(typedLazyInt+format_type)", func() {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			t.Fatalf("RunInto: %v", err)
		}
	})
}

func BenchmarkScalarFormatPGType(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT format_type(1700, 655364),
		       format_type(1043, 259),
		       format_type(1184, 6),
		       format_type(1042, 14),
		       format_type(23, -1)
		FROM docs
	`)
}

func BenchmarkScalarTypedIntChain(b *testing.B) {
	benchmarkScalarFuncQuery(b, 256, `
		SELECT ABS(id - 10) + MOD(ABS(id), 7) + SIGN(10 - id) + ROUND(id) + FLOOR(id) + CEIL(id)
		FROM docs
	`)
}

func BenchmarkScalarClassifyAndFormatHelpers(b *testing.B) {
	var buf [64]byte
	raw := []byte("-123456789012345")
	exact := statementScalarValue{
		Exact: true,
		Cell:  toQCell(Cell{kind: TypeNumber, flag: cellInteger, word: uint64(424242)}),
	}
	var sink int64
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s := classifyComputedNumber(raw)
		n, _ := requireInt64Arg("f", exact)
		out := appendFormatPGType(buf[:0], 1700, (12<<16|3)+4)
		sink += s.ival + n + int64(len(out))
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

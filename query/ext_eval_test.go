package query

import (
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func mustRunExtSQL(t testing.TB, mgr *ext.Manager, custom CustomFuncProvider, docs []string, sqlText string, args ...any) (*Result, error) {
	t.Helper()
	var src Source
	if len(docs) > 0 {
		src = FromSegment(mustSegment(t, docs...))
	}
	var p sqlast.Parser
	if custom != nil {
		p.SetFuncResolver(func(name string) bool {
			_, ok := custom.LookupCustomFunc(name)
			return ok
		})
	}
	var tree sqlast.Statement
	if err := p.ParseStatement(&tree, sqlText); err != nil {
		return nil, err
	}
	stmt, err := PrepareParsedStatement(sqlText, tree.Select)
	if err != nil {
		return nil, err
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	exec.Options.Extensions = mgr
	exec.Options.CustomFuncs = custom
	if _, err := stmt.RunInto(&exec, src, args); err != nil {
		return nil, err
	}
	return &exec.Result, nil
}

func TestExtSQLBuiltinsAndEnablementErrors(t *testing.T) {
	mgr := ext.NewManager()

	// 1. Calling extension functions before CREATE EXTENSION must fail with SQLSTATE 42883
	// naming the providing extension.
	disabledCases := []struct {
		sql     string
		wantExt string
	}{
		{`SELECT uuid_generate_v4()`, "uuid-ossp"},
		{`SELECT digest('hello', 'sha256')`, "pgcrypto"},
		{`SELECT digest(NULL, 'sha256')`, "pgcrypto"},
		{`SELECT hmac('hello', 'key', 'sha256')`, "pgcrypto"},
		{`SELECT similarity('hello', 'hallo')`, "pg_trgm"},
		{`SELECT citext_cmp('Abc', 'abc')`, "citext"},
		{`SELECT cosine_distance('[1,0]', '[0,1]')`, "vector"},
		{`SELECT '[1,0]' <=> '[0,1]'`, "vector"},
		{`SELECT '[1,0]' <-> '[0,1]'`, "vector"},
		{`SELECT '[1,0]' <#> '[0,1]'`, "vector"},
	}
	for _, tc := range disabledCases {
		_, err := mustRunExtSQL(t, mgr, nil, nil, tc.sql)
		if err == nil {
			t.Fatalf("%q unexpectedly succeeded before CREATE EXTENSION", tc.sql)
		}
		var diag interface{ SQLState() string }
		if !errors.As(err, &diag) || diag.SQLState() != "42883" {
			t.Fatalf("%q err = %v, want SQLSTATE 42883", tc.sql, err)
		}
		if !strings.Contains(err.Error(), tc.wantExt) {
			t.Fatalf("%q err = %q, want mention of extension %q", tc.sql, err.Error(), tc.wantExt)
		}
	}

	// 2. Enable all built-in extensions.
	for _, name := range []string{"uuid-ossp", "pgcrypto", "pg_trgm", "citext", "vector"} {
		if err := mgr.CreateExtension(name, ext.CreateOptions{}); err != nil {
			t.Fatalf("CreateExtension(%q): %v", name, err)
		}
	}

	// 3. uuid-ossp & pgcrypto
	res, err := mustRunExtSQL(t, mgr, nil, nil, `SELECT uuid_generate_v4(), gen_random_uuid(), uuid_nil(), digest('hello', 'sha256'), hmac('hello', 'secret', 'sha256')`)
	if err != nil {
		t.Fatalf("uuid/pgcrypto SELECT: %v", err)
	}
	if res.RowCount != 1 {
		t.Fatalf("RowCount = %d, want 1", res.RowCount)
	}
	uuid4, _ := res.Columns[0].Cells[0].Text()
	if len(uuid4) != 36 || uuid4[14] != '4' {
		t.Fatalf("uuid_generate_v4() = %q", uuid4)
	}
	randUUID, _ := res.Columns[1].Cells[0].Text()
	if len(randUUID) != 36 || randUUID[14] != '4' {
		t.Fatalf("gen_random_uuid() = %q", randUUID)
	}
	nilUUID, _ := res.Columns[2].Cells[0].Text()
	if nilUUID != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("uuid_nil() = %q", nilUUID)
	}
	shaHex, _ := res.Columns[3].Cells[0].Text()
	wantSHA := `\x2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824`
	if shaHex != wantSHA {
		t.Fatalf("digest('hello','sha256') = %q, want %q", shaHex, wantSHA)
	}
	hmacHex, _ := res.Columns[4].Cells[0].Text()
	if !strings.HasPrefix(hmacHex, `\x`) || len(hmacHex) != 2+64 {
		t.Fatalf("hmac('hello','secret','sha256') = %q", hmacHex)
	}

	// 4. pg_trgm & citext
	res, err = mustRunExtSQL(t, mgr, nil, nil, `SELECT similarity('vibedb', 'vibedb'), similarity('vibedb', 'vibe'), citext_cmp('Alice', 'alice'), citext_eq('Alice', 'alice'), citext_ne('Alice', 'bob')`)
	if err != nil {
		t.Fatalf("pg_trgm/citext SELECT: %v", err)
	}
	sim1, _ := strconv.ParseFloat(string(res.Columns[0].Cells[0].Payload()), 64)
	if math.Abs(sim1-1.0) > 1e-6 {
		t.Fatalf("similarity identical = %v, want 1", sim1)
	}
	sim2, _ := strconv.ParseFloat(string(res.Columns[1].Cells[0].Payload()), 64)
	if sim2 <= 0 || sim2 >= 1 {
		t.Fatalf("similarity partial = %v", sim2)
	}
	cmp, ok := res.Columns[2].Cells[0].Float64()
	if !ok || cmp != 0 {
		t.Fatalf("citext_cmp('Alice','alice') = %v (%v), want 0", cmp, ok)
	}
	if eq, ok := res.Columns[3].Cells[0].Bool(); !ok || !eq {
		t.Fatalf("citext_eq = %v (%v), want true", eq, ok)
	}
	if ne, ok := res.Columns[4].Cells[0].Bool(); !ok || !ne {
		t.Fatalf("citext_ne = %v (%v), want true", ne, ok)
	}

	// 5. vector functions + operators over JSON array columns and text literals!
	docs := []string{
		`{"id":1,"v":[3,4,0]}`,
		`{"id":2,"v":[0,0,5]}`,
	}
	res, err = mustRunExtSQL(t, mgr, nil, docs,
		`SELECT id, l2_distance(v, '[0,0,0]'), cosine_distance(v, '[3,4,0]'), inner_product(v, '[1,2,3]'),
		        vector_norm(v), vector_dims(v), v <=> '[3,4,0]', v <-> '[0,0,0]', v <#> '[1,2,3]'
		 FROM docs ORDER BY id`)
	if err != nil {
		t.Fatalf("vector SELECT: %v", err)
	}
	if res.RowCount != 2 {
		t.Fatalf("RowCount = %d, want 2", res.RowCount)
	}
	l2Row0, _ := strconv.ParseFloat(string(res.Columns[1].Cells[0].Payload()), 64)
	cosRow0, _ := strconv.ParseFloat(string(res.Columns[2].Cells[0].Payload()), 64)
	ipRow0, _ := strconv.ParseFloat(string(res.Columns[3].Cells[0].Payload()), 64)
	normRow0, _ := strconv.ParseFloat(string(res.Columns[4].Cells[0].Payload()), 64)
	dimsRow0, _ := res.Columns[5].Cells[0].Float64()
	opCosRow0, _ := strconv.ParseFloat(string(res.Columns[6].Cells[0].Payload()), 64)
	opL2Row0, _ := strconv.ParseFloat(string(res.Columns[7].Cells[0].Payload()), 64)
	opIPRow0, _ := strconv.ParseFloat(string(res.Columns[8].Cells[0].Payload()), 64)

	if math.Abs(l2Row0-5.0) > 1e-5 || math.Abs(cosRow0) > 1e-5 || math.Abs(ipRow0-11.0) > 1e-5 ||
		math.Abs(normRow0-5.0) > 1e-5 || dimsRow0 != 3 ||
		math.Abs(opCosRow0) > 1e-5 || math.Abs(opL2Row0-5.0) > 1e-5 || math.Abs(opIPRow0-(-11.0)) > 1e-5 {
		t.Fatalf("row0 vector results mismatch: l2=%v cos=%v ip=%v norm=%v dims=%v opCos=%v opL2=%v opIP=%v",
			l2Row0, cosRow0, ipRow0, normRow0, dimsRow0, opCosRow0, opL2Row0, opIPRow0)
	}

	// 6. Strict NULL propagation when enabled.
	res, err = mustRunExtSQL(t, mgr, nil, nil, `SELECT digest(NULL, 'sha256'), cosine_distance(NULL, '[1,0]')`)
	if err != nil {
		t.Fatalf("strict NULL ext call: %v", err)
	}
	if !res.Columns[0].Cells[0].IsNull() || !res.Columns[1].Cells[0].IsNull() {
		t.Fatal("expected NULL outputs for strict extension calls with NULL args")
	}

	// 7. #669 extensions: unaccent, fuzzystrmatch (levenshtein/soundex/dmetaphone),
	//    daterange + lower/upper/lower_inf/upper_inf/isempty, to_char, and ::vector cast.
	// Before CREATE EXTENSION, unaccent and fuzzystrmatch must fail with 42883.
	for _, tc := range []struct {
		sql string
		ext string
	}{
		{`SELECT unaccent('Ação Jurídica')`, "unaccent"},
		{`SELECT levenshtein('procuracao', 'procurcao')`, "fuzzystrmatch"},
		{`SELECT soundex('Robert')`, "fuzzystrmatch"},
		{`SELECT dmetaphone('Smith')`, "fuzzystrmatch"},
	} {
		_, err := mustRunExtSQL(t, mgr, nil, nil, tc.sql)
		var undef *UndefinedFunctionError
		if !errors.As(err, &undef) || undef.SQLState() != "42883" || undef.Extension != tc.ext {
			t.Fatalf("%s before CREATE EXTENSION: err=%v, want 42883 ext=%q", tc.sql, err, tc.ext)
		}
	}
	// Core PG16 fallbacks (to_char, daterange*, lower/upper on ranges) work even without CREATE EXTENSION.
	res, err = mustRunExtSQL(t, mgr, nil, nil,
		`SELECT to_char('2024-03-15', 'YYYY-MM-DD'),
		        daterange('2024-01-01', '2024-12-31', '[)'),
		        lower('[2024-01-01,2024-12-31)'),
		        upper('[2024-01-01,2024-12-31)'),
		        upper_inf('[2024-01-01,)'),
		        lower_inf('[,2024-12-31)'),
		        isempty('empty'),
		        lower('HELLO'),
		        upper('hello')`)
	if err != nil {
		t.Fatalf("core PG16 to_char/daterange fallback SELECT: %v", err)
	}
	if s, _ := res.Columns[0].Cells[0].Text(); s != "2024-03-15" {
		t.Fatalf("to_char = %q, want 2024-03-15", s)
	}
	if s, _ := res.Columns[1].Cells[0].Text(); s != "[2024-01-01,2024-12-31)" {
		t.Fatalf("daterange = %q, want [2024-01-01,2024-12-31)", s)
	}
	if s, _ := res.Columns[2].Cells[0].Text(); s != "2024-01-01" {
		t.Fatalf("lower(range) = %q, want 2024-01-01", s)
	}
	if s, _ := res.Columns[3].Cells[0].Text(); s != "2024-12-31" {
		t.Fatalf("upper(range) = %q, want 2024-12-31", s)
	}
	if b, ok := res.Columns[4].Cells[0].Bool(); !ok || !b {
		t.Fatalf("upper_inf = %v (%v), want true", b, ok)
	}
	if b, ok := res.Columns[5].Cells[0].Bool(); !ok || !b {
		t.Fatalf("lower_inf = %v (%v), want true", b, ok)
	}
	if b, ok := res.Columns[6].Cells[0].Bool(); !ok || !b {
		t.Fatalf("isempty = %v (%v), want true", b, ok)
	}
	if s, _ := res.Columns[7].Cells[0].Text(); s != "hello" {
		t.Fatalf("lower('HELLO') = %q, want hello", s)
	}
	if s, _ := res.Columns[8].Cells[0].Text(); s != "HELLO" {
		t.Fatalf("upper('hello') = %q, want HELLO", s)
	}

	// Enable #669 extensions and verify live execution + ::vector cast.
	for _, name := range []string{"unaccent", "fuzzystrmatch", "daterange", "pg_compat_format"} {
		if err := mgr.CreateExtension(name, ext.CreateOptions{}); err != nil {
			t.Fatalf("CreateExtension(%q): %v", name, err)
		}
	}
	res, err = mustRunExtSQL(t, mgr, nil, nil,
		`SELECT unaccent('Ação Jurídica'),
		        levenshtein('procuracao', 'procurcao'),
		        soundex('Robert'),
		        dmetaphone('Smith'),
		        daterange_contains_date('[2024-01-01,2024-12-31)', '2024-06-15'),
		        to_char('2024-06-15', 'DD/MM/YYYY'),
		        (1.0 - ('[1,0,0]'::vector <=> '[1,0,0]'::vector))`)
	if err != nil {
		t.Fatalf("#669 enabled ext SELECT: %v", err)
	}
	if s, _ := res.Columns[0].Cells[0].Text(); s != "Acao Juridica" {
		t.Fatalf("unaccent = %q, want Acao Juridica", s)
	}
	if lev, ok := res.Columns[1].Cells[0].Float64(); !ok || lev != 1 {
		t.Fatalf("levenshtein = %v (%v), want 1", lev, ok)
	}
	if s, _ := res.Columns[2].Cells[0].Text(); s != "R163" {
		t.Fatalf("soundex('Robert') = %q, want R163", s)
	}
	if s, _ := res.Columns[3].Cells[0].Text(); s != "SM0" {
		t.Fatalf("dmetaphone('Smith') = %q, want SM0", s)
	}
	if b, ok := res.Columns[4].Cells[0].Bool(); !ok || !b {
		t.Fatalf("daterange_contains_date = %v (%v), want true", b, ok)
	}
	if s, _ := res.Columns[5].Cells[0].Text(); s != "15/06/2024" {
		t.Fatalf("to_char = %q, want 15/06/2024", s)
	}
	if sim, ok := res.Columns[6].Cells[0].Float64(); !ok || math.Abs(sim-1.0) > 1e-5 {
		t.Fatalf("1.0 - (v <=> v) = %v (%v), want 1.0", sim, ok)
	}
}

func isRaceDetector() bool {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				return true
			}
		}
	}
	return false
}

func TestExtSQLZeroAlloc(t *testing.T) {
	if isRaceDetector() {
		t.Skip("zero-alloc assertion skipped under -race (sync.Pool drops entries)")
	}
	mgr := ext.NewManager()
	for _, name := range []string{"uuid-ossp", "pgcrypto", "pg_trgm", "citext", "vector", "unaccent", "fuzzystrmatch", "daterange", "pg_compat_format"} {
		if err := mgr.CreateExtension(name, ext.CreateOptions{}); err != nil {
			t.Fatalf("CreateExtension(%q): %v", name, err)
		}
	}

	docs := make([]string, 32)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"txt":"vibedb-row-%d","pt":"Ação-%d","dt":"2024-03-15","rng":"[2024-01-01,2024-12-31)","a":"Alpha-%d","b":"alpha-%d","vec":[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]}`, i+1, i, i, i, i)
	}
	seg := FromSegment(mustSegment(t, docs...))

	cases := []struct {
		name string
		sql  string
	}{
		{"uuid_v4", `SELECT uuid_generate_v4() FROM docs`},
		{"digest_sha256", `SELECT digest(txt, 'sha256') FROM docs`},
		{"hmac_sha256", `SELECT hmac(txt, 'secret-key', 'sha256') FROM docs`},
		{"similarity", `SELECT similarity(txt, 'vibedb-row-10') FROM docs`},
		{"citext_cmp", `SELECT citext_cmp(a, b), citext_eq(a, b) FROM docs`},
		{"vector_ops", `SELECT cosine_distance(vec, '[0.8,0.7,0.6,0.5,0.4,0.3,0.2,0.1]'), l2_distance(vec, '[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]'), inner_product(vec, '[1,1,1,1,1,1,1,1]'), vector_norm(vec), vector_dims(vec) FROM docs`},
		{"unaccent_fuzzystrmatch", `SELECT unaccent(pt), levenshtein(a, b), soundex(a), dmetaphone(a) FROM docs`},
		{"daterange_to_char", `SELECT to_char(dt, 'YYYY-MM-DD'), lower(rng), upper(rng), upper_inf(rng), daterange_contains_date(rng, dt) FROM docs`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := PrepareStatement(tc.sql)
			if err != nil {
				t.Fatalf("PrepareStatement: %v", err)
			}
			defer stmt.Release()

			var exec Exec
			exec.Options.Workers = 1
			exec.Options.Extensions = mgr

			// Warm up arenas, pools, and statement storage.
			for i := 0; i < 5; i++ {
				if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
					t.Fatalf("warmup RunInto: %v", err)
				}
			}

			allocs := alloctest.PerRun(50, func() {
				if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm execution allocated %.1f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkSQLExtCosineDistance(b *testing.B) {
	mgr := ext.NewManager()
	_ = mgr.CreateExtension("vector", ext.CreateOptions{})

	var vecStr strings.Builder
	vecStr.WriteByte('[')
	for i := 0; i < 128; i++ {
		if i > 0 {
			vecStr.WriteByte(',')
		}
		fmt.Fprintf(&vecStr, "%.4f", float64(i+1)*0.01)
	}
	vecStr.WriteByte(']')
	qvec := vecStr.String()

	docs := make([]string, 64)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"vec":%s}`, i+1, qvec)
	}
	seg := FromSegment(mustSegment(b, docs...))
	stmt, err := PrepareStatement(`SELECT id, cosine_distance(vec, ?) FROM docs`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	exec.Options.Extensions = mgr
	args := []any{qvec}

	if _, err := stmt.RunInto(&exec, seg, args); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.RunInto(&exec, seg, args); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSQLExtDigestSHA256(b *testing.B) {
	mgr := ext.NewManager()
	_ = mgr.CreateExtension("pgcrypto", ext.CreateOptions{})

	docs := make([]string, 64)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"payload":"vibedb-zero-alloc-pgcrypto-row-%d"}`, i+1, i)
	}
	seg := FromSegment(mustSegment(b, docs...))
	stmt, err := PrepareStatement(`SELECT id, digest(payload, 'sha256') FROM docs`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()

	var exec Exec
	exec.Options.Workers = 1
	exec.Options.Extensions = mgr

	if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stmt.RunInto(&exec, seg, nil); err != nil {
			b.Fatal(err)
		}
	}
}

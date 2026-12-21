package jsonb

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// The PostgreSQL 16 goldens are generated, never written by hand:
//
//	go test ./internal/jsonb -run TestGeneratePG16Goldens \
//	  -jsonb.pg='docker exec -i pg-parity psql -U postgres -At -q -v ON_ERROR_STOP=1'
//
// The command reads SQL on stdin and prints one result per line.
var pgCommand = flag.String("jsonb.pg", "", "psql command that reads SQL on stdin, for regenerating testdata/pg16.jsonl.gz")

const goldenPath = "testdata/pg16.jsonl.gz"

// golden is one operation and PostgreSQL's answer. Want is the result text,
// "NULL" for SQL NULL, or "ERROR <sqlstate>".
type golden struct {
	Op   string   `json:"op"`
	A    string   `json:"a"`
	B    string   `json:"b,omitempty"`
	Path []string `json:"path,omitempty"`
	Want string   `json:"want"`
}

// goldenInputs is the corpus: edge cases by hand plus generated documents.
func goldenInputs() []string {
	in := []string{
		`null`, `true`, `false`, `0`, `-0`, `-0.0`, `0.000`, `1`, `15`, `16`, `-1`, `127`, `128`, `-128`, `-129`,
		`9223372036854775807`, `9223372036854775808`, `-9223372036854775808`, `-9223372036854775809`,
		`1e2`, `1E+2`, `1.0e0`, `2.50`, `1e-3`, `0.0001`, `100e-2`, `-0.0`, `1.5e3`, `12.345e1`, `0.1e-5`,
		`123456789012345678901234567890.000001`, `1e400`, `1e-400`, `1e131071`, `1e131072`, `1e-16383`, `1e-16384`,
		`0e-16384`, `0e5`, `0.0e5`, `3.14159265358979323846264338327950288`, `-1.5`, `-1e-2`,
		`""`, `"a"`, `"café"`, `"caf\u00e9"`, `"\ud83d\ude00"`, `"\ud83d"`, `"\ude00"`, `"\u0000"`, `"a\u0001b"`,
		`"\b\f\n\r\t\"\\\/"`, `"\u001f\u007f"`, `"tab	raw"`, `"0123456789abcdef0"`,
		`[]`, `{}`, `[[]]`, `[{}]`, `{"a":{}}`, `[1,2,3]`, `[1, [2, [3, [4]]]]`, ` [ 1 , 2 ] `,
		`{"b":1, "a":2, "a":3, "aa":1e2, "c":1.0e0, "d":-0, "e":"caf\u00e9"}`,
		`{"aa":1,"b":2,"a":3,"ab":4,"":5}`, `{"a":1,"a":{"b":1},"a":[1]}`,
		`{"x":[true,null,false],"y":{"z":"w"}}`,
		`01`, `1.`, `.5`, `+1`, `1e`, `-`, `nul`, `tru`, `[1,]`, `{"a"}`, `{"a":1,}`, `{a:1}`, `'a'`, `[1 2]`,
		`NaN`, `Infinity`, `1 2`, `"unterminated`, `{"a":1}x`, `"\x"`, `"\u12"`, `[`, `{`, ``, ` `,
	}
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 160; i++ {
		in = append(in, genDoc(r, 0))
	}
	return in
}

var genKeys = []string{"a", "b", "aa", "ab", "ba", "", "key", "k", "id", "name", "tags", "x", "é", "long_key_name_here"}

func genNumber(r *rand.Rand) string {
	forms := []string{"0", "-0", "1", "-1", "7", "15", "16", "255", "256", "-129", "65536", "1e2", "1.0", "1.50",
		"0.001", "1e-3", "2.5e1", "-3.75", "12345678901234567890", "9223372036854775807", "1E+3", "0.0", "100", "1.000e3"}
	return forms[r.IntN(len(forms))]
}

func genString(r *rand.Rand) string {
	forms := []string{`""`, `"a"`, `"b"`, `"ab"`, `"x y"`, `"caf\u00e9"`, `"\n"`, `"q\"q"`, `"\\"`, `"\/"`, `"\u00e9"`,
		`"\ud83d\ude00"`, `"long string value over sixteen bytes"`, `"é"`, `"\u0007"`}
	return forms[r.IntN(len(forms))]
}

func genDoc(r *rand.Rand, depth int) string {
	ws := func() string {
		switch r.IntN(6) {
		case 0:
			return " "
		case 1:
			return "\n\t"
		}
		return ""
	}
	choice := r.IntN(10)
	if depth >= 3 && choice >= 7 {
		choice = r.IntN(7)
	}
	switch choice {
	case 0:
		return []string{"null", "true", "false"}[r.IntN(3)]
	case 1, 2:
		return genNumber(r)
	case 3, 4:
		return genString(r)
	case 5, 6:
		if depth == 0 && r.IntN(2) == 0 {
			break
		}
		return genString(r)
	case 7:
		n := r.IntN(5)
		var b strings.Builder
		b.WriteString("[" + ws())
		for i := 0; i < n; i++ {
			if i > 0 {
				b.WriteString("," + ws())
			}
			b.WriteString(genDoc(r, depth+1))
		}
		b.WriteString(ws() + "]")
		return b.String()
	}
	n := r.IntN(6)
	var b strings.Builder
	b.WriteString("{" + ws())
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString("," + ws())
		}
		k := genKeys[r.IntN(len(genKeys))]
		b.WriteString(strconv.Quote(k) + ws() + ":" + ws() + genDoc(r, depth+1))
	}
	b.WriteString(ws() + "}")
	return b.String()
}

func goldenKeys() []string { return []string{"a", "b", "aa", "", "x", "key", "é", "0", "1", "zz"} }
func goldenPaths() [][]string {
	return [][]string{{}, {"a"}, {"a", "b"}, {"0"}, {"1"}, {"-1"}, {"a", "0"}, {"x", "1"}, {" 1"}, {"+0"}, {"1x"},
		{"y", "z"}, {"aa"}, {"tags", "-2"}, {"99"}, {"-99"}}
}

func sqlText(s string) string {
	return "convert_from(decode('" + base64.StdEncoding.EncodeToString([]byte(s)) + "','base64'),'UTF8')"
}

func sqlPath(p []string) string {
	parts := make([]string, len(p))
	for i, s := range p {
		parts[i] = sqlText(s)
	}
	return "ARRAY[" + strings.Join(parts, ",") + "]::text[]"
}

// goldenOps maps each operation to its SQL over columns a, b (text) and
// p (text[]).
var goldenOps = map[string]string{
	"in":   "pg_temp.jin(a)",
	"->":   "(a::jsonb -> b)::text",
	"->>":  "a::jsonb ->> b",
	"?":    "(a::jsonb ? b)::text",
	"->i":  "(a::jsonb -> b::int)::text",
	"->>i": "a::jsonb ->> b::int",
	"#>":   "(a::jsonb #> p)::text",
	"#>>":  "a::jsonb #>> p",
	"cmp":  "case when a::jsonb < b::jsonb then '-1' when a::jsonb = b::jsonb then '0' else '1' end",
	"@>":   "(a::jsonb @> b::jsonb)::text",
}

// goldenCases lists every case to ask PostgreSQL.
func goldenCases() []golden {
	var cases []golden
	inputs := goldenInputs()
	var valid []string
	for _, a := range inputs {
		cases = append(cases, golden{Op: "in", A: a})
		if _, err := Encode(nil, []byte(a)); err == nil {
			valid = append(valid, a)
		}
	}
	for _, a := range valid {
		for _, k := range goldenKeys() {
			for _, op := range []string{"->", "->>", "?"} {
				cases = append(cases, golden{Op: op, A: a, B: k})
			}
		}
		for _, i := range []int{0, 1, -1, 2, -3, 5} {
			cases = append(cases, golden{Op: "->i", A: a, B: strconv.Itoa(i)}, golden{Op: "->>i", A: a, B: strconv.Itoa(i)})
		}
		for _, p := range goldenPaths() {
			cases = append(cases, golden{Op: "#>", A: a, Path: p}, golden{Op: "#>>", A: a, Path: p})
		}
	}
	// Pairwise operators over a slice of the valid corpus, plus pairs built
	// to exercise containment and equality across number spellings.
	pairs := valid
	if len(pairs) > 40 {
		pairs = pairs[:40]
	}
	extra := [][2]string{
		{`{"a":1.0}`, `{"a":1}`}, {`[1,2,3]`, `[3,1]`}, {`[1,2,3]`, `3`}, {`3`, `[3]`}, {`3`, `3.00`},
		{`{"a":[1,2,3],"b":{"c":1}}`, `{"a":[3,1]}`}, {`{"a":[1,2,3],"b":{"c":1}}`, `{"b":{}}`},
		{`{"a":[1,[2,3]]}`, `{"a":[[3]]}`}, {`[[1,2],[3]]`, `[[2,1]]`}, {`[{"a":1,"b":2}]`, `[{"a":1}]`},
		{`[1,1,1]`, `[1,1,1,1]`}, {`{"a":{"b":1}}`, `{"a":1}`}, {`[]`, `null`}, {`[]`, `[]`}, {`{}`, `{}`},
		{`"a"`, `["a"]`}, {`["a"]`, `"a"`}, {`[null]`, `null`}, {`{"a":null}`, `{"a":null}`},
		{`[1,"1"]`, `["1"]`}, {`1e2`, `100`}, {`{"b":1}`, `{"a":2}`}, {`{"aa":1}`, `{"b":1}`},
		{`[1,2]`, `[3]`}, {`[2]`, `[1,1]`}, {`{"a":1,"b":2}`, `{"c":0}`}, {`[[]]`, `[[1]]`}, {`""`, `[]`},
	}
	for _, p := range extra {
		pairs = append(pairs, p[0], p[1])
	}
	for _, a := range pairs {
		for _, b := range pairs {
			cases = append(cases, golden{Op: "cmp", A: a, B: b}, golden{Op: "@>", A: a, B: b})
		}
	}
	return cases
}

func TestGeneratePG16Goldens(t *testing.T) {
	if *pgCommand == "" {
		t.Skip("set -jsonb.pg to regenerate the PostgreSQL 16 goldens")
	}
	cases := goldenCases()
	var sql bytes.Buffer
	sql.WriteString(`create or replace function pg_temp.jin(t text) returns text language plpgsql as $f$
begin return t::jsonb::text; exception when others then return 'ERROR ' || sqlstate; end $f$;
select 'version ' || current_setting('server_version_num');
`)
	// One statement per operator and chunk; results come back ordered by
	// case index.
	byOp := map[string][]int{}
	var order []string
	for i, c := range cases {
		if _, ok := byOp[c.Op]; !ok {
			order = append(order, c.Op)
		}
		byOp[c.Op] = append(byOp[c.Op], i)
	}
	var sequence []int
	for _, op := range order {
		idx := byOp[op]
		for lo := 0; lo < len(idx); lo += 2000 {
			hi := min(lo+2000, len(idx))
			fmt.Fprintf(&sql, "select coalesce(to_json(%s)::text, 'null') from (values ", goldenOps[op])
			for k, i := range idx[lo:hi] {
				if k > 0 {
					sql.WriteByte(',')
				}
				c := cases[i]
				fmt.Fprintf(&sql, "(%d,%s,%s,%s)", k, sqlText(c.A), sqlText(c.B), sqlPath(c.Path))
				sequence = append(sequence, i)
			}
			sql.WriteString(") v(i,a,b,p) order by i;\n")
		}
	}
	cmd := exec.Command("sh", "-c", *pgCommand)
	cmd.Stdin = &sql
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s", err, stderr.String())
	}
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(nil, 1<<26)
	var lines []string
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "version 16") {
		t.Fatalf("expected a PostgreSQL 16 server, got %.200q (stderr %s)", lines, stderr.String())
	}
	lines = lines[1:]
	if len(lines) != len(cases) {
		t.Fatalf("got %d results for %d cases; stderr %s", len(lines), len(cases), stderr.String())
	}
	for k, line := range lines {
		var want *string
		if err := json.Unmarshal([]byte(line), &want); err != nil {
			t.Fatalf("result %d: %q: %v", k, line, err)
		}
		cases[sequence[k]].Want = "NULL"
		if want != nil {
			cases[sequence[k]].Want = *want
		}
	}
	var buf bytes.Buffer
	for _, c := range cases {
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	var gz bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&gz, gzip.BestCompression)
	zw.Write(buf.Bytes())
	zw.Close()
	if err := os.WriteFile(goldenPath, gz.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func loadGoldens(t testing.TB) []golden {
	f, err := os.Open(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var out []golden
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var g golden
		if err := json.Unmarshal(line, &g); err != nil {
			t.Fatal(err)
		}
		out = append(out, g)
	}
	return out
}

func errorClass(err error) string {
	switch err {
	case ErrNumericRange:
		return "ERROR 22003"
	case ErrUnicode:
		return "ERROR 22P05"
	case ErrDepth:
		return "ERROR 54001"
	}
	return "ERROR 22P02"
}

func mustEncode(t testing.TB, s string) Value {
	t.Helper()
	v, err := Encode(nil, []byte(s))
	if err != nil {
		t.Fatalf("encode %q: %v", s, err)
	}
	if err := Validate(v); err != nil {
		t.Fatalf("encode %q produced invalid bytes %x", s, []byte(v))
	}
	return v
}

func resultText(v Value, ok bool) string {
	if !ok {
		return "NULL"
	}
	return string(v.AppendText(nil))
}

func unquotedText(v Value, ok bool) string {
	if !ok || v.Kind() == Null {
		return "NULL"
	}
	return string(v.AppendUnquoted(nil))
}

// evalGolden computes g with this package.
func evalGolden(t testing.TB, g golden) string {
	if g.Op == "in" {
		v, err := Encode(nil, []byte(g.A))
		if err != nil {
			return errorClass(err)
		}
		if err := Validate(v); err != nil {
			t.Fatalf("encode %q produced invalid bytes", g.A)
		}
		return string(Value(v).AppendText(nil))
	}
	a := mustEncode(t, g.A)
	switch g.Op {
	case "->":
		return resultText(a.GetString(g.B))
	case "->>":
		return unquotedText(a.GetString(g.B))
	case "?":
		return strconv.FormatBool(a.Exists([]byte(g.B)))
	case "->i", "->>i":
		i, _ := strconv.Atoi(g.B)
		v, ok := a.Element(i)
		if g.Op == "->i" {
			return resultText(v, ok)
		}
		return unquotedText(v, ok)
	case "#>", "#>>":
		path := make([][]byte, len(g.Path))
		for i, p := range g.Path {
			path[i] = []byte(p)
		}
		v, ok := a.Path(path)
		if g.Op == "#>" {
			return resultText(v, ok)
		}
		return unquotedText(v, ok)
	case "cmp":
		return strconv.Itoa(Compare(a, mustEncode(t, g.B)))
	case "@>":
		return strconv.FormatBool(Contains(a, mustEncode(t, g.B)))
	}
	t.Fatalf("unknown op %q", g.Op)
	return ""
}

// TestPG16Goldens checks every generated case against PostgreSQL 16's answer.
func TestPG16Goldens(t *testing.T) {
	goldens := loadGoldens(t)
	failures := 0
	for _, g := range goldens {
		if got := evalGolden(t, g); got != g.Want {
			failures++
			if failures <= 40 {
				t.Errorf("%s a=%q b=%q path=%q: got %q, PostgreSQL 16 %q", g.Op, g.A, g.B, g.Path, got, g.Want)
			}
		}
	}
	if failures > 0 {
		t.Fatalf("%d of %d cases differ from PostgreSQL 16", failures, len(goldens))
	}
	t.Logf("%d cases match PostgreSQL 16", len(goldens))
}

package query

import (
	"errors"
	"reflect"
	"testing"
)

func evalPG18Wave3Rows(t *testing.T, queryText string) [][]string {
	t.Helper()
	statement, err := PrepareStatement(queryText)
	if err != nil {
		t.Fatalf("prepare %q: %v", queryText, err)
	}
	var exec Exec
	cursor, err := statement.RunInto(&exec, FromSegment(nil), nil)
	if err != nil {
		t.Fatalf("run %q: %v", queryText, err)
	}
	width := len(statement.Columns())
	var out [][]string
	for cursor.Next() {
		row := make([]string, width)
		for c := 0; c < width; c++ {
			cell := cursor.Cell(c)
			switch cell.Kind() {
			case TypeNull:
				row[c] = "<NULL>"
			case TypeBool:
				if b, _ := cell.Bool(); b {
					row[c] = "t"
				} else {
					row[c] = "f"
				}
			case TypeString:
				s, _ := cell.Text()
				row[c] = s
			default:
				row[c] = string(cell.JSON())
			}
		}
		out = append(out, row)
	}
	return out
}

func TestPG18Wave3ToCharNumber(t *testing.T) {
	cases := []struct {
		query string
		want  string
	}{
		{`SELECT to_char(123::int8, '9G999G999G999G999G999')`, "                   123"},
		{`SELECT to_char((-4567890123456789)::int8, '9,999,999,999,999,999')`, "-4,567,890,123,456,789"},
		{`SELECT to_char((-123)::int8, '9999999999999999PR')`, "             <123>"},
		{`SELECT to_char((-123)::int8, '9999999999999999S')`, "             123-"},
		{`SELECT to_char((-4567890123456789)::int8, '9999999999999999PL')`, "-4567890123456789 "},
		{`SELECT to_char(456::int8, '9999999999999999PL')`, "              456+"},
		{`SELECT to_char(456::int8, 'FMS9999999999999999')`, "+456"},
		{`SELECT to_char(123::int8, 'FM9999999999999999THPR')`, "123RD"},
		{`SELECT to_char((-4567890123456789)::int8, 'FM9999999999999999THPR')`, "<4567890123456789>"},
		{`SELECT to_char(456::int8, 'SG9999999999999999th')`, "+             456th"},
		{`SELECT to_char(456::int8, '0999999999999999')`, " 0000000000000456"},
		{`SELECT to_char(456::int8, 'FM9999999999999999.999')`, "456."},
		{`SELECT to_char(456::int8, '999999SG9999999999')`, "      +       456"},
		{`SELECT to_char(456::int8, 'FMRN')`, "CDLVI"},
		{`SELECT to_char(4567890123456789::int8, 'FMRN')`, "###############"},
		{`SELECT to_char(1234, '9.99EEEE')`, " 1.23e+03"},
		{`SELECT to_char((-1234)::int8, '9.99eeee')`, "-1.23e+03"},
		{`SELECT to_char(1234, '99999V99')`, "  123400"},
	}
	for _, tc := range cases {
		got := evalPG18Wave3Rows(t, tc.query)
		want := [][]string{{tc.want}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s\n got: %q\nwant: %q", tc.query, got, want)
		}
	}
}

func TestPG18Wave3NameAndParseIdent(t *testing.T) {
	got := evalPG18Wave3Rows(t, `SELECT name 'name string' = name 'name string', name 'name string' = name 'name string '`)
	want := [][]string{{"t", "f"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("name eq got %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT parse_ident('foo.boo'), parse_ident('foo.boo[]', strict => false)`)
	want = [][]string{{`["foo","boo"]`, `["foo","boo"]`}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parse_ident got %q, want %q", got, want)
	}

	got = evalPG18Wave3Rows(t, `SELECT parse_ident(' first . "  second  " . "  ' || repeat('x', 66) || '"')::name[]`)
	wantName := "  " + string(make([]byte, 61))
	xs := make([]byte, 61)
	for i := range xs {
		xs[i] = 'x'
	}
	wantName = "  " + string(xs)
	want = [][]string{{`["first","  second  ","` + wantName + `"]`}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("parse_ident::name[] got %q, want %q", got, want)
	}

	errCases := []struct {
		query      string
		wantMsg    string
		wantDetail string
	}{
		{`SELECT parse_ident('foo.boo[]')`, `string is not a valid identifier: "foo.boo[]"`, ""},
		{`SELECT parse_ident(' .aaa')`, `string is not a valid identifier: " .aaa"`, `No valid identifier before ".".`},
		{`SELECT parse_ident(' aaa . ')`, `string is not a valid identifier: " aaa . "`, `No valid identifier after ".".`},
		{`SELECT parse_ident('1020')`, `string is not a valid identifier: "1020"`, ""},
		{`SELECT parse_ident('xxx.1020')`, `string is not a valid identifier: "xxx.1020"`, `No valid identifier after ".".`},
	}
	for _, tc := range errCases {
		stmt, err := PrepareStatement(tc.query)
		if err != nil {
			t.Fatalf("prepare %q: %v", tc.query, err)
		}
		var exec Exec
		_, err = stmt.RunInto(&exec, FromSegment(nil), nil)
		var pe *ParseIdentError
		if !errors.As(err, &pe) {
			t.Fatalf("%q error = %T %v, want *ParseIdentError", tc.query, err, err)
		}
		if pe.SQLState() != "22023" || pe.Error() != tc.wantMsg || pe.SQLDetail() != tc.wantDetail {
			t.Errorf("%q got (%s, %q, detail=%q), want (22023, %q, detail=%q)",
				tc.query, pe.SQLState(), pe.Error(), pe.SQLDetail(), tc.wantMsg, tc.wantDetail)
		}
	}
}

package query

import (
	"errors"
	"reflect"
	"testing"
)

func evalPG18Wave2Rows(t *testing.T, queryText string) [][]string {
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
			case TypeNumber:
				row[c] = string(cell.JSON())
			default:
				row[c] = string(cell.JSON())
			}
		}
		out = append(out, row)
	}
	return out
}

func TestPG18Wave2QCharCasts(t *testing.T) {
	got := evalPG18Wave2Rows(t, `SELECT char 'c' = char 'c', 'a'::"char", '\101'::"char", '\377'::"char", '\000'::"char"::text, 'a'::text::"char", '\377'::text::"char", ''::text::"char"`)
	want := [][]string{{"t", "a", "A", `\377`, "", "a", `\377`, ""}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPG18Wave2BitShifts(t *testing.T) {
	got := evalPG18Wave2Rows(t, `SELECT (-1::int2<<15)::text, ((-1::int2<<15)+1::int2)::text, (-1::int4<<31)::text, ((-1::int4<<31)+1)::text, (16::int4>>2)::text, (-16::int4>>2)::text, (1::int2<<16)::text`)
	want := [][]string{{"-32768", "-32767", "-2147483648", "-2147483647", "4", "-4", "0"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPG18Wave2GCDAndLCM(t *testing.T) {
	got := evalPG18Wave2Rows(t, `SELECT gcd(0::int4, 0::int4), gcd(61866666::int4, 6410818::int4), gcd((-2147483648)::int4, 1073741824::int4), lcm(0::int4, 0::int4), lcm(330::int4, 462::int4), lcm((-2147483648)::int4, 0::int4)`)
	want := [][]string{{"0", "1466", "1073741824", "0", "2310", "0"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}

	for _, sqlText := range []string{
		`SELECT gcd((-2147483648)::int4, 0::int4)`,
		`SELECT gcd((-2147483648)::int4, (-2147483648)::int4)`,
		`SELECT lcm((-2147483648)::int4, 1::int4)`,
		`SELECT lcm(2147483647::int4, 2147483646::int4)`,
	} {
		statement, err := PrepareStatement(sqlText)
		if err != nil {
			t.Fatalf("prepare %q: %v", sqlText, err)
		}
		var exec Exec
		_, err = statement.RunInto(&exec, FromSegment(nil), nil)
		var rangeErr *ScalarIntegerRangeError
		if !errors.As(err, &rangeErr) {
			t.Fatalf("%q error = %T %v, want *ScalarIntegerRangeError", sqlText, err, err)
		}
	}
}

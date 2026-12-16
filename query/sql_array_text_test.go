package query

import "testing"

func TestSQLArrayTextConversion(t *testing.T) {
	docs := []string{`{"id":1,"s":"a::x::::b::","utf":"天🌱é","a":["a",null,"b"]}`}
	cases := []struct{ expr, want string }{
		{`string_to_array('', ',')`, `[]`},
		{`string_to_array('', NULL)`, `[]`},
		{`string_to_array(utf, '')`, `["天🌱é"]`},
		{`string_to_array(utf, NULL)`, `["天","🌱","é"]`},
		{`string_to_array(utf, NULL, '🌱')`, `["天",null,"é"]`},
		{`string_to_array(s, '::', 'x')`, `["a",null,"","b",""]`},
		{`string_to_array(s, '::', '')`, `["a","x",null,"b",null]`},
		{`string_to_array(s, '::', NULL)`, `["a","x","","b",""]`},
		{`string_to_array(s, '', s)`, `[null]`},
		{`string_to_array(NULL, ',')`, `null`},
		{`array_to_string(a, NULL, 'x')`, `null`},
		{`array_to_string(a, '|', NULL)`, `a|b`},
		{`array_to_string(a, '|', '')`, `a||b`},
		{`array_to_string(string_to_array(s, '::', 'x'), '|', '?')`, `a|?||b|`},
		{`cardinality(string_to_array('', ','))`, `0`},
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			result := mustRunScalarSQL(t, docs, "SELECT "+tc.expr+" FROM docs")
			cell := result.Columns[0].Cells[0]
			got := cell.String()
			if cell.Kind() == TypeString {
				got, _ = cell.Text()
			}
			if got != tc.want {
				t.Errorf("got %q want %q", got, tc.want)
			}
		})
	}
}

func BenchmarkSQLArrayText(b *testing.B) {
	for _, tc := range []struct{ name, expr string }{
		{"split", `string_to_array(csv, ',')`},
		{"utf8", `string_to_array(uname, NULL)`},
		{"join", `array_to_string(tags, ',')`},
		{"roundtrip", `array_to_string(string_to_array(csv, ',', 'b'), '|', '?')`},
	} {
		b.Run(tc.name, func(b *testing.B) { benchmarkScalarFuncQuery(b, 256, "SELECT "+tc.expr+" FROM docs") })
	}
}

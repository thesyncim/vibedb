package sql

import "testing"

func TestNumberLiteralTypeFollowsPostgreSQLScanner(t *testing.T) {
	for _, tc := range []struct {
		text string
		want SQLType
	}{
		{"0", SQLTypeInt4},
		{"2147483647", SQLTypeInt4},
		{"-2147483648", SQLTypeInt4},
		{"2147483648", SQLTypeInt8},
		{"9223372036854775807", SQLTypeInt8},
		{"9223372036854775808", SQLTypeNumeric},
		{"1.0", SQLTypeNumeric},
		{"1e3", SQLTypeNumeric},
	} {
		if got := NumberLiteralType(tc.text); got != tc.want {
			t.Errorf("NumberLiteralType(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestArithmeticTypeFollowsPostgreSQLOperators(t *testing.T) {
	for _, tc := range []struct {
		l, r, want SQLType
	}{
		{SQLTypeInt2, SQLTypeInt2, SQLTypeInt2},
		{SQLTypeInt2, SQLTypeInt4, SQLTypeInt4},
		{SQLTypeInt4, SQLTypeInt8, SQLTypeInt8},
		{SQLTypeInt4, SQLTypeInteger, SQLTypeInteger},
		{SQLTypeInt4, SQLTypeNumeric, SQLTypeNumeric},
		{SQLTypeNumeric, SQLTypeFloat8, SQLTypeFloat8},
		{SQLTypeFloat4, SQLTypeFloat4, SQLTypeFloat4},
		{SQLTypeInt4, SQLTypeUnknown, SQLTypeUnknown},
		{SQLTypeText, SQLTypeInt4, SQLTypeUnknown},
	} {
		if got := ArithmeticType(tc.l, tc.r); got != tc.want {
			t.Errorf("ArithmeticType(%v, %v) = %v, want %v", tc.l, tc.r, got, tc.want)
		}
	}
}

func TestBindColumnTypesPropagatesThroughDerivedTablesAndCTEs(t *testing.T) {
	stmt, err := ParseStatement(`WITH c AS (SELECT a * 3 AS y, d FROM t)
		SELECT c.y / 4, s.x / 2, c.d FROM c, (SELECT b AS x FROM u) s`)
	if err != nil {
		t.Fatal(err)
	}
	BindColumnTypes(stmt.Select, func(table, pointer string) SQLType {
		switch table + pointer {
		case "t/a", "u/b":
			return SQLTypeInteger
		case "t/d":
			return SQLTypeNumeric
		}
		return SQLTypeUnknown
	})
	want := []SQLType{SQLTypeInteger, SQLTypeInteger, SQLTypeNumeric}
	for i, col := range stmt.Select.Columns {
		if got := ResultColumnType(&col); got != want[i] {
			t.Errorf("column %d type = %v, want %v", i, got, want[i])
		}
	}
}

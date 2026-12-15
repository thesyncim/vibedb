package query

import "testing"

func BenchmarkPGInputValidation(b *testing.B) {
	for _, tc := range []struct {
		name, fn, text, target string
		valid                  bool
	}{
		{"control", "starts_with", "12345678", "123", true},
		{"int4", "pg_input_is_valid", "12345678", "int4", true},
		{"overflow", "pg_input_is_valid", "-9223372036854775809", "int8", false},
		{"boolean", "pg_input_is_valid", "off", "boolean", true},
		{"numeric", "pg_input_is_valid", "1234.567", "numeric(8,4)", true},
		{"roundOverflow", "pg_input_is_valid", "99.995", "numeric(4,2)", false},
		{"radix", "pg_input_is_valid", "0x184ac", "numeric(2,-3)", false},
		{"float", "pg_input_is_valid", "1e4000", "float8", false},
		{"json", "pg_input_is_valid", `{"value":1}`, "json", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var r statementScalar
			r.values = []statementScalarValue{{value: scalar{kind: kindString, sval: tc.text}}, {value: scalar{kind: kindString, sval: tc.target}}}
			node := statementScalarNode{funcName: tc.fn, funcArgs: []int32{0, 1}}
			b.ReportAllocs()
			for b.Loop() {
				got, err := r.evalFunc(&node, nil, nil, nil, nil)
				if err != nil || got.value.kind != kindBool || got.value.bval != tc.valid {
					b.Fatal(got, err)
				}
			}
		})
	}
}

func TestPGInputValidation(t *testing.T) {
	for _, tc := range []struct {
		target, text string
		valid        bool
	}{
		{"bool", "of", true}, {"boolean", "o", false},
		{"int2", "-0x8000", true}, {"SMALLINT", "32768", false},
		{"pg_catalog.int4", "0b_101", true}, {" int ", "-2147483649", false},
		{"integer", "0o78", false}, {"BIGINT", "9223372036854775807", true}, {"int8", "9223372036854775808", false},
		{"int2vector", " -32768  +1 32767", true}, {"int2vector", "1 0x11", false}, {"int2vector", "1 32768", false},
		{"int2vector", "1 -", false}, {"int2vector", "1\t2", false}, {"int2vector", "  ", true},
		{"json", `{"value":true}`, true}, {"json", `{"missing":}`, false},
		{"char", "ab", false}, {"character", "π   ", true}, {"bpchar", "ab", true},
		{"pg_catalog.bpchar(2)", "πab", false}, {"pg_catalog.bool", "yes", true},
		{"text", "", true}, {"varchar", "abcd", true}, {"character varying(2)", "é界   ", true}, {"char(2)", "é界x", false},
		{"varchar(1)", "a\t", false}, {"varchar ( 1 )", "π ", true},
		{"uuid", "{550E-8400e29b-41d4-a716-4466-5544-0000}", true}, {"uuid", "550e8400e29b41d4a716446655440000-", false},
		{"uuid", "550e8400e29b41d4a71644665544000z", false},
	} {
		got, err := pgInputIsValid(tc.text, tc.target, nil)
		if err != nil || got != tc.valid {
			t.Errorf("%s %q: %v %v", tc.target, tc.text, got, err)
		}
	}
	for _, target := range []string{"pg_catalog.integer", "pg_catalog.boolean", "pg_catalog.char", "my_domain", "int4[]", "varchar(0)", "char(10485761)", "char()", "char(+1)", "varchar(2) junk", "text; SELECT 1"} {
		if _, err := pgInputIsValid("x", target, nil); err == nil {
			t.Errorf("%s: unsupported target accepted", target)
		}
	}
	var cancel CancelFlag
	cancel.Cancel()
	if _, err := pgInputIsValid("12", "int4", &cancel); err != ErrCanceled {
		t.Fatal(err)
	}
}

func TestPGNumericTypeModifiers(t *testing.T) {
	for _, tc := range []struct {
		target, text string
		valid        bool
	}{
		{"numeric ( 8, 4 )", "1234.567", true}, {"decimal(7,4)", "1234.567", false},
		{"pg_catalog.numeric(2,-3)", "99500", false}, {"dec(2,4)", "0.0099", true},
		{"numeric(1)", "9.5", false}, {"numeric(1000,-1000)", "1e1999", true},
		{"real", "1e39", false}, {"float(24)", "1e39", false}, {"float(25)", "1e39", true},
		{"double precision", "1e39", true}, {"pg_catalog.float4", "1e39", false},
	} {
		got, err := pgInputIsValid(tc.text, tc.target, nil)
		if err != nil || got != tc.valid {
			t.Errorf("%s %q: %v %v", tc.target, tc.text, got, err)
		}
	}
	for _, target := range []string{"numeric()", "numeric(0)", "numeric(1001)", "numeric(3,1001)", "numeric(2,-1001)", "numeric(3,4,5)", "numeric(2,)", "numeric(4,2) junk", "float(0)", "float(54)", "float(4,2)", "float4(1)", "pg_catalog.real", "pg_catalog.decimal"} {
		if _, err := pgInputIsValid("10", target, nil); err == nil {
			t.Errorf("%s: accepted invalid type", target)
		}
	}
}

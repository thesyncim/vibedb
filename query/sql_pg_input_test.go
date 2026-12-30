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
		{"macaddr", "pg_input_is_valid", "08:00:2b:01:02:03", "macaddr", true},
		{"macaddr8", "pg_input_is_valid", "0800.2bff.fe01.0203", "macaddr8", true},
		{"mixedMAC", "pg_input_is_valid", "08:00-2b:01:02:03", "macaddr8", false},
		{"oid", "pg_input_is_valid", "4294967295", "oid", true},
		{"oidvector", "pg_input_is_valid", "20 23 25 1184 1700 3802", "oidvector", true},
		{"tid", "pg_input_is_valid", "(347893,21)", "tid", true},
		{"pg_lsn", "pg_input_is_valid", "16/B374D848", "pg_lsn", true},
		{"badLSN", "pg_input_is_valid", "16/B374D848A", "pg_lsn", false},
		{"inet4", "pg_input_is_valid", "192.0.2.10/24", "inet", true},
		{"inet6", "pg_input_is_valid", "2001:db8:0:1::1/64", "inet", true},
		{"cidr", "pg_input_is_valid", "2001:db8::/32", "pg_catalog.cidr", true},
		{"cidrHost", "pg_input_is_valid", "192.0.2.4/24", "cidr", false},
		{"bytea", "pg_input_is_valid", `\x00 FF a1 2b`, "bytea", true},
		{"varbit", "pg_input_is_valid", "XfF", "varbit(8)", true},
		{"jsonb", "pg_input_is_valid", `{"value":[1.25,2e40,"\ud800\udc00"]}`, "jsonb", true},
		{"jsonbOverflow", "pg_input_is_valid", `{"value":1e131072}`, "jsonb", false},
		{"json", "pg_input_is_valid", `{"value":1}`, "json", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var r statementScalar
			r.ensureState()
			r.state.Values = []statementScalarValue{{Value: toSScalar(scalar{kind: kindString, sval: tc.text})}, {Value: toSScalar(scalar{kind: kindString, sval: tc.target})}}
			node := statementScalarNode{FuncName: tc.fn, FuncArgs: []int32{0, 1}}
			b.ReportAllocs()
			for b.Loop() {
				got, err := r.evalFunc(&node, nil, nil, nil, nil)
				if err != nil || got.Value.Kind != kindBool || got.Value.BVal != tc.valid {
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
		{"pg_catalog.macaddr", "8:0:2b:1:2:3", true}, {"MACADDR8", "8:0:2b:1:2:3", false},
		{"pg_catalog.macaddr8", "08002bfffe010203", true}, {"macaddr", "08002bfffe010203", false},
		{"pg_catalog.oid", "4294967295", true}, {"OID", "4294967296", false},
		{"pg_catalog.oidvector", "16 23 25", true}, {"oidvector", "1_2", false},
		{"pg_catalog.pg_lsn", "16/B374D848", true}, {"pg_lsn", "0/000000000", false},
		{"pg_catalog.tid", "(24,7)", true}, {"TID", "(0,65536)", false},
		{"pg_catalog.inet", "10.0.0.1/8", true}, {"CIDR", "10.0.0.1/8", false},
		{"pg_catalog.cidr", "0xC00002/24", true}, {"inet", "::ffff:192.0.2.1/129", false},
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
	for _, target := range []string{"macaddr(6)", "macaddr8(8)", "oid(1)", "tid(1)", "oidvector(4)", "pg_lsn(2)", "inet(4)", "cidr(24)", "pg_catalog.integer", "pg_catalog.boolean", "pg_catalog.char", "my_domain", "int4[]", "varchar(0)", "char(10485761)", "char()", "char(+1)", "varchar(2) junk", "text; SELECT 1"} {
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

func TestPGBinaryInputValidation(t *testing.T) {
	for _, tc := range []struct {
		target, text string
		valid        bool
	}{
		{"bytea", `\x`, true}, {"pg_catalog.bytea", `\x00 1A ff`, true},
		{"bytea", `\x0 1`, false}, {"bytea", `\xF`, false}, {"bytea", `\xfg`, false},
		{"bytea", `text\\\000\377`, true}, {"bytea", `\400`, false}, {"bytea", `\078`, false},
		{"bytea", `\`, false}, {"bytea", `\Xff`, false}, {"bytea", `\001\xAB`, false},
		{"bit", "B1", true}, {"bit", "11", false}, {"pg_catalog.bit", "11", true},
		{"bit(4)", "xF", true}, {"bit(4)", "001", false}, {"bit varying(4)", "001", true},
		{"varbit(4)", "X10", false}, {"pg_catalog.varbit(8)", "Xf0", true},
		{"varbit", "b", true}, {"varbit", "0x01", false}, {"varbit", "10 ", false},
		{"bit varying(83886080)", "B11", true}, {"bit(1)", "2", false},
		{"jsonb", `{"value":}`, false}, {"jsonb", `{"key":[0,1e400,1e-16383]}`, true},
		{"jsonb", `[1e-16384]`, false}, {"pg_catalog.jsonb", `1e131072`, false},
		{"jsonb", `{"1e131072":"1e-16384"}`, true}, {"jsonb", `"\\u0000"`, true},
		{"json", `"\u0000"`, true}, {"jsonb", `"\u0000"`, false},
		{"jsonb", `{"\ud800":1}`, false}, {"jsonb", `"\udc00"`, false},
		{"jsonb", `"\ud800\ud800"`, false}, {"jsonb", `"\ud800\uDC00"`, true},
	} {
		got, err := pgInputIsValid(tc.text, tc.target, nil)
		if err != nil || got != tc.valid {
			t.Errorf("%s %q: %v %v", tc.target, tc.text, got, err)
		}
	}
	for _, target := range []string{"bit(0)", "varbit(83886081)", "bit varying()", "bit(2,1)", "bytea(1)", "jsonb(1)", "pg_catalog.bit varying"} {
		if _, err := pgInputIsValid("0", target, nil); err == nil {
			t.Errorf("%s: accepted invalid type", target)
		}
	}
}

func TestPGInputIsValidDateTimeTypes(t *testing.T) {
	cases := []struct {
		text, typ string
		want      bool
	}{
		{"January 5, 2024", "date", true},
		{"2024-02-30", "date", false},
		{"garbage", "date", false},
		{"1:02 pm", "time", true},
		{"25:00", "time", false},
		{"10:11+02", "timetz", true},
		{"10:11:12+16", "time with time zone", false},
		{"1 day 2 hours", "interval", true},
		{"1 fortnight", "interval", false},
		{"P1Y2M", "pg_catalog.interval", true},
	}
	for _, tc := range cases {
		got, err := pgInputIsValid(tc.text, tc.typ, nil)
		if err != nil || got != tc.want {
			t.Errorf("pg_input_is_valid(%q, %q) = %v, %v; want %v", tc.text, tc.typ, got, err, tc.want)
		}
	}
}

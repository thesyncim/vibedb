package driver

import (
	"bytes"
	"math/big"
	"testing"
)

func roundJSONNumberToIntegerRef(raw []byte) ([]byte, bool) {
	if isCanonicalJSONInteger(raw) {
		if bytes.Equal(raw, []byte("-0")) {
			return []byte("0"), true
		}
		return append([]byte(nil), raw...), true
	}
	r, ok := new(big.Rat).SetString(string(raw))
	if !ok {
		return nil, false
	}
	num := new(big.Int).Set(r.Num())
	den := r.Denom()
	neg := num.Sign() < 0
	if neg {
		num.Neg(num)
	}
	q, rem := new(big.Int).QuoRem(num, den, new(big.Int))
	twoRem := new(big.Int).Lsh(rem, 1)
	if twoRem.Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	if neg && q.Sign() != 0 {
		q.Neg(q)
	}
	return []byte(q.String()), true
}

func TestRoundJSONNumberToIntegerParity(t *testing.T) {
	cases := []string{
		"0", "-0", "0.0", "-0.0", "0.4", "-0.4", "0.4999999999999999999",
		"-0.4999999999999999999", "0.5", "-0.5", "0.5000000000000001", "-0.5000000000000001",
		"12345.6789", "-987654321.5", "+12.5", "999999999999999999.5", "-999999999999999999.5",
		"9999999999999999999.5", "1.2e3", "-1.25e1", ".5", "1.", "abc", "", "1.2.3",
	}
	for _, s := range cases {
		got, gotOK := roundJSONNumberToInteger([]byte(s))
		want, wantOK := roundJSONNumberToIntegerRef([]byte(s))
		if gotOK != wantOK || !bytes.Equal(got, want) {
			t.Fatalf("input %q: got (%q, %v), want (%q, %v)", s, got, gotOK, want, wantOK)
		}
	}
}

func TestDriverASCIIHelpersZeroAllocs(t *testing.T) {
	if a := testing.AllocsPerRun(50, func() {
		_, _, _ = ParsePortalCommand("SELECT id, name FROM orders WHERE id = $1")
	}); a != 0 {
		t.Fatalf("ParsePortalCommand miss allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_, _ = classifyTypedSQLType("vector(1536)")
		_, _ = classifyTypedSQLType("BIGINT")
	}); a != 0 {
		t.Fatalf("classifyTypedSQLType allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = hasPrefixFoldASCII("PG_CATALOG.pg_class", "pg_catalog.")
		_ = hasPrefixFoldASCII("orders", "pg_catalog.")
	}); a != 0 {
		t.Fatalf("hasPrefixFoldASCII allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_, _ = parseStaticDefaultLiteralJSON("TRUE")
		_, _ = parseStaticDefaultLiteralJSON("FALSE")
		_, _ = parseStaticDefaultLiteralJSON("NULL")
	}); a != 0 {
		t.Fatalf("parseStaticDefaultLiteralJSON allocs = %v, want 0", a)
	}
}

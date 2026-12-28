package query

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
)

func TestExactJoinNumberHashCanonicalSpellings(t *testing.T) {
	seed := maphash.MakeSeed()
	for _, spellings := range [][]string{
		{"0", "-0", "0.0", "0e999999999999999999999999"},
		{"1", "1.0", "10e-1", "0.1e1"},
		{"-125", "-125.0", "-1.25e2", "-1250e-1"},
		{
			"1e100000000000000000000",
			"10e99999999999999999999",
			"0.1e100000000000000000001",
		},
	} {
		want := hashExactJoinNumber(seed, []byte(spellings[0]))
		for _, spelling := range spellings[1:] {
			if got := hashExactJoinNumber(seed, []byte(spelling)); got != want {
				t.Fatalf("hash(%s) = %#x, hash(%s) = %#x",
					spelling, got, spellings[0], want)
			}
		}
	}
}

func TestExactJoinNumberHashWideValuesDoNotCollapse(t *testing.T) {
	seed := maphash.MakeSeed()
	exponents := []string{
		"1" + strings.Repeat("0", 80),
		"1" + strings.Repeat("0", 79) + "1",
		"9" + strings.Repeat("9", 79),
	}
	hashes := make(map[uint64]string, len(exponents)*2)
	for _, exponent := range exponents {
		for _, coefficient := range []string{"1", "2"} {
			spelling := coefficient + "e" + exponent
			hash := hashExactJoinNumber(seed, []byte(spelling))
			if previous, exists := hashes[hash]; exists {
				t.Fatalf("wide values %s and %s collapsed to hash %#x",
					previous, spelling, hash)
			}
			hashes[hash] = spelling
		}
	}
}

func TestExactJoinNumberHashWarmAllocations(t *testing.T) {
	seed := maphash.MakeSeed()
	number := []byte("123456789012345678901234567890e" +
		"10000000000000000000000000000000000000000")
	hashSink = hashExactJoinNumber(seed, number)
	if got := alloctest.PerRun(1_000, func() {
		hashSink = hashExactJoinNumber(seed, number)
	}); got != 0 {
		t.Fatalf("exact numeric join hash allocated %.2f times per call", got)
	}
}

func TestExactNumericJoinFeedsExactAggregates(t *testing.T) {
	exponent := "1" + strings.Repeat("0", 40)
	previousExponent := strings.Repeat("9", 40)

	db := &store.Database{}
	outer, err := db.CreateTable("outer", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, document := range map[string]string{
		"o1": `{"k":9007199254740993,"v":9007199254740993}`,
		"o2": `{"k":9007199254740994,"v":1}`,
		"o3": `{"k":1e` + exponent + `,"v":7}`,
	} {
		if _, err := outer.Put([]byte(key), []byte(document)); err != nil {
			t.Fatal(err)
		}
	}
	inner, err := db.CreateTable("inner", store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, document := range map[string]string{
		"i1": `{"code":9007199254740993.0,"amount":0.25}`,
		"i2": `{"code":9007199254740994e0,"amount":0.75}`,
		"i3": `{"code":10e` + previousExponent + `,"amount":0.5}`,
	} {
		if _, err := inner.Put([]byte(key), []byte(document)); err != nil {
			t.Fatal(err)
		}
	}

	result, err := Select(
		Sum("v"), Sum("i.amount"), Min("i.code"), Max("i.code"),
	).Join(
		JoinOn("inner", "k", "code").As("i"),
	).Run(FromDatabase(db.Snapshot(), "outer"))
	if err != nil {
		t.Fatal(err)
	}
	assertAggregateJSON(t, result, "sum(v)", "9007199254741001")
	assertAggregateJSON(t, result, "sum(i.amount)", "1.50")
	assertAggregateJSON(t, result, "min(i.code)", "9007199254740993.0")
	assertAggregateJSON(t, result, "max(i.code)", "10e"+previousExponent)
}

var hashSink uint64

func TestExactJoinInt64FastPathParity(t *testing.T) {
	seed := maphash.MakeSeed()
	intCases := []struct {
		v         int64
		spellings []string
	}{
		{0, []string{"0", "-0", "0.0", "-0.0", "0e0", "0e9999999999999999999999"}},
		{1, []string{"1", "1.0", "1.000", "1e0", "10e-1", "0.1e1", "0.001e3"}},
		{-1, []string{"-1", "-1.0", "-1e0", "-10e-1", "-0.1e1"}},
		{42, []string{"42", "42.0", "4.2e1", "420e-1"}},
		{-125, []string{"-125", "-125.0", "-1.25e2", "-1250e-1"}},
		{1_000_000_000_000_000_000, []string{"1000000000000000000", "1e18", "1.0e18", "10e17"}},
		{math.MaxInt64, []string{"9223372036854775807", "9223372036854775807.0", "9.223372036854775807e18"}},
		{math.MinInt64, []string{"-9223372036854775808", "-9223372036854775808.0", "-9.223372036854775808e18"}},
	}
	for _, tc := range intCases {
		want := hashJoinValue(seed, scalar{kind: kindNumber, isInt: true, ival: tc.v})
		for _, sp := range tc.spellings {
			raw := []byte(sp)
			if got := hashExactJoinNumber(seed, raw); got != want {
				t.Fatalf("v=%d spelling=%q: hashExactJoinNumber=%#x != hashJoinValue(isInt)=%#x", tc.v, sp, got, want)
			}
			if got := hashJoinValue(seed, scalar{kind: kindNumber, num: raw, raw: raw}); got != want {
				t.Fatalf("v=%d spelling=%q: hashJoinValue(raw)=%#x != hashJoinValue(isInt)=%#x", tc.v, sp, got, want)
			}
		}
	}

	// Out-of-int64-range and fractional numbers must remain consistent across spellings.
	nonIntClasses := [][]string{
		{"9223372036854775808", "9223372036854775808.0", "9.223372036854775808e18"},
		{"-9223372036854775809", "-9223372036854775809.0", "-9.223372036854775809e18"},
		{"10000000000000000000", "1e19", "1.0e19"},
		{"1.5", "1.50", "15e-1", "0.15e1"},
		{"-0.0025", "-2.5e-3", "-25e-4"},
	}
	for _, class := range nonIntClasses {
		want := hashExactJoinNumber(seed, []byte(class[0]))
		for _, sp := range class[1:] {
			if got := hashExactJoinNumber(seed, []byte(sp)); got != want {
				t.Fatalf("non-int class %q vs %q: %#x != %#x", class[0], sp, got, want)
			}
		}
	}

	// Verify 0 allocs on int64 fast path.
	cell := scalar{kind: kindNumber, isInt: true, ival: 123456789}
	hashSink = hashJoinValue(seed, cell)
	if allocs := alloctest.PerRun(1000, func() {
		hashSink = hashJoinValue(seed, cell)
	}); allocs != 0 {
		t.Fatalf("hashJoinValue(isInt) allocated %.2f times/call", allocs)
	}
}

func TestExactInt64GroupKeyFastPathParity(t *testing.T) {
	intCases := []struct {
		v         int64
		spellings []string
	}{
		{0, []string{"0", "-0", "0.0", "0e1000000000"}},
		{1, []string{"1", "1.0", "1.000", "1e0", "10e-1", "0.1e1"}},
		{-1, []string{"-1", "-1.0", "-1e0"}},
		{10, []string{"10", "1e1", "10.0"}},
		{100, []string{"100", "1e2", "100.00"}},
		{1234500, []string{"1234500", "1.2345e6", "1234500.0"}},
		{math.MaxInt64, []string{"9223372036854775807", "9223372036854775807.0", "9.223372036854775807e18"}},
		{math.MinInt64, []string{"-9223372036854775808", "-9223372036854775808.0", "-9.223372036854775808e18"}},
	}
	for _, tc := range intCases {
		noRaw := scalar{kind: kindNumber, isInt: true, ival: tc.v}
		want := appendGroupKey(nil, noRaw)
		if gotLen := scalarGroupKeyBytes(noRaw); gotLen != int64(len(want)) {
			t.Fatalf("v=%d (no raw): scalarGroupKeyBytes=%d != len=%d", tc.v, gotLen, len(want))
		}
		if ub := scalarGroupKeyUpperBound(noRaw); ub < int64(len(want)) {
			t.Fatalf("v=%d (no raw): upperBound=%d < len=%d", tc.v, ub, len(want))
		}
		for _, sp := range tc.spellings {
			raw := []byte(sp)
			sRaw := scalar{kind: kindNumber, num: raw, raw: raw}
			got := appendGroupKey(nil, sRaw)
			if !bytes.Equal(got, want) {
				t.Fatalf("v=%d spelling=%q: appendGroupKey=%x != isInt=%x", tc.v, sp, got, want)
			}
			if gotLen := scalarGroupKeyBytes(sRaw); gotLen != int64(len(got)) {
				t.Fatalf("v=%d spelling=%q: scalarGroupKeyBytes=%d != len=%d", tc.v, sp, gotLen, len(got))
			}
			if ub := scalarGroupKeyUpperBound(sRaw); ub < int64(len(got)) {
				t.Fatalf("v=%d spelling=%q: upperBound=%d < len=%d", tc.v, sp, ub, len(got))
			}
		}
	}

	// Non-int64 and wide spellings also satisfy exact sizing and upper bound.
	for _, sp := range []string{
		"9223372036854775808", "-9223372036854775809",
		"1.5", "-0.0000125", "1e100", "-7e-999999999999999999999999999999999999",
		"1" + strings.Repeat("0", 120),
	} {
		s := scalar{kind: kindNumber, num: []byte(sp), raw: []byte(sp)}
		got := appendGroupKey(nil, s)
		if n := scalarGroupKeyBytes(s); n != int64(len(got)) {
			t.Fatalf("spelling=%q: scalarGroupKeyBytes=%d != len=%d", sp, n, len(got))
		}
		if ub := scalarGroupKeyUpperBound(s); ub < int64(len(got)) {
			t.Fatalf("spelling=%q: upperBound=%d < len=%d", sp, ub, len(got))
		}
	}
}

func TestGeneralizedRelationJoinDomainValidationEquijoinAndPrecedence(t *testing.T) {
	// 1. Valid multi-table generalized equijoin succeeds cleanly.
	db := legacySQLJoinDatabase(t,
		[]string{`{"id":1,"k":10,"v":100}`, `{"id":2,"k":20,"v":200}`},
		[]string{`{"id":10,"k":10,"v":50}`, `{"id":20,"k":20,"v":250}`},
		false,
	)
	stmt, err := PrepareStatement(
		`SELECT l.id, r.id FROM left_docs l FULL JOIN right_docs r ON l.k = r.k`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Release()
	if !stmt.UsesGeneralizedRelationJoin() {
		t.Fatal("FULL JOIN did not use generalized relation join")
	}
	var exec Exec
	if _, err := stmt.RunInto(&exec, FromDatabase(db.Snapshot(), "left_docs"), nil); err != nil {
		t.Fatalf("valid FULL JOIN failed: %v", err)
	}
	if exec.Result.RowCount != 2 {
		t.Fatalf("valid FULL JOIN rows = %d, want 2", exec.Result.RowCount)
	}

	// 2. Incompatible equijoin key still returns UndefinedOperatorError at '='.
	badDB := legacySQLJoinDatabase(t,
		[]string{`{"id":1,"k":10,"x":1}`},
		[]string{`{"id":2,"k":"10","x":"2"}`},
		false,
	)
	srcEq := `SELECT l.id FROM left_docs l FULL JOIN right_docs r ON l.k = r.k`
	stmtEq, err := PrepareStatement(srcEq)
	if err != nil {
		t.Fatal(err)
	}
	defer stmtEq.Release()
	var execEq Exec
	_, err = stmtEq.RunInto(&execEq, FromDatabase(badDB.Snapshot(), "left_docs"), nil)
	var undef *sqlast.UndefinedOperatorError
	if !errors.As(err, &undef) || undef.Operator != "=" || undef.Left != "numeric" || undef.Right != "text" {
		t.Fatalf("incompatible FULL JOIN eq error = %T %+v", err, undef)
	}

	// 3. Double error (key '=' before residual '<'): authored first error ('=') must still win.
	srcBoth := `SELECT l.id FROM left_docs l JOIN right_docs r ON l.k = r.k AND l.x < r.x`
	stmtBoth, err := PrepareStatement(srcBoth)
	if err != nil {
		t.Fatal(err)
	}
	defer stmtBoth.Release()
	var execBoth Exec
	_, err = stmtBoth.RunInto(&execBoth, FromDatabase(badDB.Snapshot(), "left_docs"), nil)
	undef = nil
	if !errors.As(err, &undef) || undef.Operator != "=" || undef.Pos != strings.Index(srcBoth, "=") {
		t.Fatalf("double-error precedence = %T %+v, want '=' at %d", err, undef, strings.Index(srcBoth, "="))
	}
}

func BenchmarkHashJoinInt64Value(b *testing.B) {
	seed := maphash.MakeSeed()
	cells := make([]scalar, 1024)
	for i := range cells {
		raw := []byte(fmt.Sprintf("%d", i*17-500))
		cells[i] = scalar{kind: kindNumber, num: raw, raw: raw, isInt: true, ival: int64(i*17 - 500)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	var sink uint64
	for i := 0; i < b.N; i++ {
		sink ^= hashJoinValue(seed, cells[i&1023])
	}
	hashSink = sink
}

func BenchmarkMultiColumnGroupByInt64(b *testing.B) {
	var seg store.Segment
	for i := 0; i < 4096; i++ {
		doc := fmt.Appendf(nil, `{"a":%d,"b":%d,"c":%d,"v":%d}`, i%32, i%16, i%8, i)
		if _, err := seg.Append(doc); err != nil {
			b.Fatal(err)
		}
	}
	q := Select(Path("a"), Path("b"), Path("c"), Sum("v")).GroupBy("a", "b", "c")
	var exec Exec
	exec.Options = ExecOptions{Workers: 1, ResultRows: -1, ResultBytes: -1}
	src := FromSegment(&seg)
	if err := q.RunInto(&exec, src); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := q.RunInto(&exec, src); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGeneralizedRelationEquijoin(b *testing.B) {
	leftDocs := make([]string, 1024)
	rightDocs := make([]string, 1024)
	for i := range leftDocs {
		leftDocs[i] = fmt.Sprintf(`{"id":%d,"k":%d,"v":%d}`, i, i%256, i*3)
		rightDocs[i] = fmt.Sprintf(`{"id":%d,"k":%d,"w":%d}`, i, i%256, i*5)
	}
	db := legacySQLJoinDatabase(b, leftDocs, rightDocs, false)
	stmt, err := PrepareStatement(
		`SELECT l.id, r.id FROM left_docs l FULL JOIN right_docs r ON l.k = r.k`,
	)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Release()
	src := FromDatabase(db.Snapshot(), "left_docs")
	var exec Exec
	exec.Options = ExecOptions{Workers: 1, IntermediateBytes: -1, JoinPairBytes: -1, ResultRows: -1, ResultBytes: -1}
	if _, err := stmt.RunInto(&exec, src, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := stmt.RunInto(&exec, src, nil); err != nil {
			b.Fatal(err)
		}
	}
}

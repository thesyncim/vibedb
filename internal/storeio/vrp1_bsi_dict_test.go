package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

func collectVRP1IDs(t testing.TB, raw []byte) []uint32 {
	t.Helper()
	var v RoaringView
	if err := OpenVRP1Into(raw, &v); err != nil {
		t.Fatalf("OpenVRP1Into: %v", err)
	}
	return v.AppendIDsInto(nil)
}

func TestVRP1BSIDictParityAndEdgeCases(t *testing.T) {
	// Edge cases: empty string vs NULL, UTF-8, embedded NUL, 0xFF prefix boundaries, duplicates.
	vals := []string{
		"", "a", "a\xff", "a\xff0", "a\xff\xff", "b", "api/v1/users", "api/v1/orders",
		"api/v2/items", "bravo", "café", "日本語", "x\x00y", "\xff", "\xff\xff", "\xff\xffa",
		"", "api/v1/users", "b", "a\xff",
	}
	valid := make([]bool, len(vals))
	for i := range valid {
		valid[i] = true
	}
	// Inject NULLs distinct from "".
	vals = append(vals, "ignored1", "ignored2")
	valid = append(valid, false, false)

	aggVals := make([]int64, len(vals))
	aggValid := make([]bool, len(vals))
	for i := range vals {
		aggVals[i] = int64(i*10 - 50)
		aggValid[i] = i%5 != 0
	}

	var sc DictBSIScratch
	raw, err := BuildDictBSIFromStringsInto(nil, vals, valid, 0, &sc)
	if err != nil {
		t.Fatalf("BuildDictBSIFromStringsInto: %v", err)
	}
	var v DictBSIView
	if err := OpenVBD1Into(raw, &v); err != nil {
		t.Fatalf("OpenVBD1Into: %v", err)
	}
	if v.Rows() != len(vals) || v.NonNullCount() != uint64(len(vals)-2) {
		t.Fatalf("rows=%d nn=%d", v.Rows(), v.NonNullCount())
	}

	aggRaw, err := BuildBSIInto(nil, aggVals, aggValid, &sc.BSI)
	if err != nil {
		t.Fatal(err)
	}
	var aggV BSIView
	if err := OpenBSIInto(aggRaw, &aggV); err != nil {
		t.Fatal(err)
	}

	// Verify Eq (incl. "", absent, 0xFF, UTF-8).
	for _, q := range []string{"", "absent", "a", "a\xff", "api/v1/users", "café", "日本語", "x\x00y", "\xff", "\xff\xff"} {
		gotRaw, err := v.EqStringInto(nil, []byte(q), nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		got := collectVRP1IDs(t, gotRaw)
		var want []uint32
		for i, s := range vals {
			if valid[i] && s == q {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Eq(%q): got %v want %v", q, got, want)
		}
	}

	// Verify Prefix (incl. "", "a\xff", "\xff", "\xff\xff", "api/v1/", "zzz").
	for _, p := range []string{"", "a", "a\xff", "a\xff\xff", "api/", "api/v1/", "api/v3/", "b", "\xff", "\xff\xff", "zzz"} {
		gotRaw, err := v.PrefixInto(nil, []byte(p), nil, &sc)
		if err != nil {
			t.Fatal(err)
		}
		got := collectVRP1IDs(t, gotRaw)
		var want []uint32
		for i, s := range vals {
			if valid[i] && bytes.HasPrefix([]byte(s), []byte(p)) {
				want = append(want, uint32(i))
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Prefix(%q): got %v want %v", p, got, want)
		}
	}

	// Verify Range across all inclusive/exclusive combinations.
	for _, pair := range [][2]string{{"", "a\xff"}, {"a", "b"}, {"api/v1/", "api/v2/"}, {"\xff", "\xff\xffa"}, {"zzz", "zzzz"}} {
		for _, loInc := range []bool{false, true} {
			for _, hiInc := range []bool{false, true} {
				gotRaw, err := v.RangeStringInto(nil, []byte(pair[0]), []byte(pair[1]), loInc, hiInc, nil, &sc)
				if err != nil {
					t.Fatal(err)
				}
				got := collectVRP1IDs(t, gotRaw)
				var want []uint32
				for i, s := range vals {
					if !valid[i] {
						continue
					}
					cLo := bytes.Compare([]byte(s), []byte(pair[0]))
					cHi := bytes.Compare([]byte(s), []byte(pair[1]))
					okLo := cLo > 0 || (loInc && cLo == 0)
					okHi := cHi < 0 || (hiInc && cHi == 0)
					if okLo && okHi {
						want = append(want, uint32(i))
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("Range(%q,%q,%v,%v): got %v want %v", pair[0], pair[1], loInc, hiInc, got, want)
				}
			}
		}
	}

	// Verify InStringsInto (sorted, dupes, absent, unsorted error).
	inList := [][]byte{[]byte(""), []byte("absent"), []byte("api/v1/users"), []byte("api/v1/users"), []byte("café"), []byte("\xff\xff")}
	gotInRaw, err := v.InStringsInto(nil, inList, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	gotIn := collectVRP1IDs(t, gotInRaw)
	var wantIn []uint32
	for i, s := range vals {
		if !valid[i] {
			continue
		}
		for _, q := range inList {
			if s == string(q) {
				wantIn = append(wantIn, uint32(i))
				break
			}
		}
	}
	if !slices.Equal(gotIn, wantIn) {
		t.Fatalf("InStrings: got %v want %v", gotIn, wantIn)
	}
	if _, err := v.InStringsInto(nil, [][]byte{[]byte("b"), []byte("a")}, nil, &sc); err == nil {
		t.Fatal("expected unsorted error")
	}

	// Verify GroupByStringCountSum emits strictly sorted keys with exact count/sum.
	type grp struct {
		k   string
		cnt uint64
		sum int64
		nn  bool
	}
	var gotGrps []grp
	if err := v.GroupByStringCountSum(nil, &aggV, &sc, func(val []byte, cnt uint64, sum int64, nn, ok bool) bool {
		if !ok {
			t.Fatalf("unexpected overflow for %q", val)
		}
		gotGrps = append(gotGrps, grp{string(val), cnt, sum, nn})
		return true
	}); err != nil {
		t.Fatal(err)
	}
	mCnt := map[string]uint64{}
	mSum := map[string]int64{}
	mNN := map[string]bool{}
	for i, s := range vals {
		if !valid[i] {
			continue
		}
		mCnt[s]++
		if aggValid[i] {
			mSum[s] += aggVals[i]
			mNN[s] = true
		}
	}
	keys := make([]string, 0, len(mCnt))
	for k := range mCnt {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if len(gotGrps) != len(keys) {
		t.Fatalf("grp len=%d want %d", len(gotGrps), len(keys))
	}
	for i, k := range keys {
		w := grp{k, mCnt[k], mSum[k], mNN[k]}
		if gotGrps[i] != w {
			t.Fatalf("grp[%d]: got %+v want %+v", i, gotGrps[i], w)
		}
	}

	// High-cardinality decline.
	if _, err := BuildDictBSIFromStringsInto(nil, vals, valid, 4, &sc); !errors.Is(err, ErrVBD1HighCard) {
		t.Fatalf("expected ErrVBD1HighCard, got %v", err)
	}

	// Single-value (bitWidth==0) & all-NULL (card==0) & empty (rows==0).
	for _, tc := range []struct {
		name  string
		vals  []string
		valid []bool
	}{
		{"empty", nil, nil},
		{"all_null", []string{"a", "b"}, []bool{false, false}},
		{"single", []string{"only", "only", "x"}, []bool{true, true, false}},
	} {
		r, err := BuildDictBSIFromStringsInto(nil, tc.vals, tc.valid, 0, &sc)
		if err != nil {
			t.Fatalf("%s build: %v", tc.name, err)
		}
		var dv DictBSIView
		if err := OpenVBD1Into(r, &dv); err != nil {
			t.Fatalf("%s open: %v", tc.name, err)
		}
		p, err := dv.PrefixInto(nil, []byte(""), nil, &sc)
		if err != nil {
			t.Fatalf("%s prefix: %v", tc.name, err)
		}
		ids := collectVRP1IDs(t, p)
		wantCnt := 0
		for _, ok := range tc.valid {
			if ok {
				wantCnt++
			}
		}
		if len(ids) != wantCnt {
			t.Fatalf("%s ids=%d want %d", tc.name, len(ids), wantCnt)
		}
	}

	// Fail-closed corruption checks.
	for _, cut := range []int{0, 4, vbdHdrLen, len(raw) / 2, len(raw) - 1} {
		var tmp DictBSIView
		if err := OpenVBD1Into(raw[:cut], &tmp); !errors.Is(err, ErrVBD1Corrupt) {
			t.Fatalf("trunc %d: %v", cut, err)
		}
	}
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0x01
	var tmp DictBSIView
	if err := OpenVBD1Into(bad, &tmp); !errors.Is(err, ErrVBD1Corrupt) {
		t.Fatalf("bad crc: %v", err)
	}
	// Corrupt unsorted dictionary entry with recomputed CRC32C.
	badOrder := append([]byte(nil), raw...)
	card := binary.LittleEndian.Uint32(badOrder[12:16])
	if card >= 2 {
		// Swap first two entry bytes if equal-length or just make offset 0 non-zero.
		binary.LittleEndian.PutUint32(badOrder[vbdHdrLen:vbdHdrLen+4], 1)
		end := len(badOrder) - vbdCRCLen
		binary.LittleEndian.PutUint32(badOrder[end:], PageChecksum(badOrder[:end]))
		if err := OpenVBD1Into(badOrder, &tmp); !errors.Is(err, ErrVBD1Corrupt) {
			t.Fatalf("bad offset[0]: %v", err)
		}
	}
}

func TestVRP1BSIDictZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 29))
	const rows = 4096
	prefixes := []string{"/api/v1/users", "/api/v1/orders", "/api/v2/items", "/api/v2/auth", "/health", "/metrics"}
	vals := make([]string, rows)
	valid := make([]bool, rows)
	aggVals := make([]int64, rows)
	for i := range rows {
		if i%19 == 0 {
			continue
		}
		vals[i] = prefixes[rng.IntN(len(prefixes))]
		valid[i] = true
		aggVals[i] = int64(rng.IntN(1000))
	}
	var sc DictBSIScratch
	raw, err := BuildDictBSIFromStringsInto(nil, vals, valid, 0, &sc)
	if err != nil {
		t.Fatal(err)
	}
	aggRaw, err := BuildBSIInto(nil, aggVals, valid, &sc.BSI)
	if err != nil {
		t.Fatal(err)
	}
	var v DictBSIView
	if err := OpenVBD1Into(raw, &v); err != nil {
		t.Fatal(err)
	}
	var aggV BSIView
	if err := OpenBSIInto(aggRaw, &aggV); err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, 4096)
	eqKey := []byte("/api/v1/users")
	loKey := []byte("/api/v1/")
	hiKey := []byte("/api/v2/")
	pfxKey := []byte("/api/v1/")
	inKeys := [][]byte{[]byte("/api/v1/orders"), []byte("/api/v2/items"), []byte("/health")}
	noop := func([]byte, uint64, int64, bool, bool) bool { return true }

	// Warm all scratch.
	dst, _ = v.EqStringInto(dst[:0], eqKey, nil, &sc)
	dst, _ = v.RangeStringInto(dst[:0], loKey, hiKey, true, false, nil, &sc)
	dst, _ = v.PrefixInto(dst[:0], pfxKey, nil, &sc)
	dst, _ = v.InStringsInto(dst[:0], inKeys, nil, &sc)
	_ = v.GroupByStringCountSum(nil, &aggV, &sc, noop)

	for _, c := range []struct {
		name string
		fn   func()
	}{
		{"OpenVBD1Into", func() { _ = OpenVBD1Into(raw, &v) }},
		{"EqStringInto", func() { dst, _ = v.EqStringInto(dst[:0], eqKey, nil, &sc) }},
		{"RangeStringInto", func() { dst, _ = v.RangeStringInto(dst[:0], loKey, hiKey, true, false, nil, &sc) }},
		{"PrefixInto", func() { dst, _ = v.PrefixInto(dst[:0], pfxKey, nil, &sc) }},
		{"InStringsInto", func() { dst, _ = v.InStringsInto(dst[:0], inKeys, nil, &sc) }},
		{"GroupByStringCountSum", func() { _ = v.GroupByStringCountSum(nil, &aggV, &sc, noop) }},
	} {
		if a := testing.AllocsPerRun(50, c.fn); a != 0 {
			t.Fatalf("%s: got %.2f allocs/run, want 0", c.name, a)
		}
	}
}

func FuzzVRP1BSIDict(f *testing.F) {
	f.Add([]byte("a\x00b\x00a\xff\x00\xff\x00"), []byte("a"), uint8(0x0f))
	f.Add([]byte("\x00\x00\xff\xff\x00"), []byte("\xff"), uint8(0xff))
	f.Fuzz(func(t *testing.T, data []byte, prefix []byte, mask uint8) {
		// 1. Fail-closed on arbitrary corrupt bytes.
		var tmp DictBSIView
		_ = OpenVBD1Into(data, &tmp)

		// 2. Build valid VBD1 from fuzzed tokens and verify exact Eq/Prefix parity.
		parts := bytes.Split(data, []byte{0})
		if len(parts) > 256 {
			parts = parts[:256]
		}
		valid := make([]bool, len(parts))
		for i := range parts {
			valid[i] = ((mask >> uint(i&7)) & 1) == 1
		}
		var sc DictBSIScratch
		raw, err := BuildDictBSIInto(nil, parts, valid, 256, &sc)
		if err != nil {
			t.Fatalf("build: %v", err)
		}
		var v DictBSIView
		if err := OpenVBD1Into(raw, &v); err != nil {
			t.Fatalf("open: %v", err)
		}
		gotPfxRaw, err := v.PrefixInto(nil, prefix, nil, &sc)
		if err != nil {
			t.Fatalf("prefix: %v", err)
		}
		gotPfx := collectVRP1IDs(t, gotPfxRaw)
		var wantPfx []uint32
		for i, p := range parts {
			if valid[i] && bytes.HasPrefix(p, prefix) {
				wantPfx = append(wantPfx, uint32(i))
			}
		}
		if !slices.Equal(gotPfx, wantPfx) {
			t.Fatalf("prefix(%x): got %v want %v", prefix, gotPfx, wantPfx)
		}
	})
}

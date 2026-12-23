package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"testing"
	"time"
)

func TestLeafZoneTableLifecycleAndVZM1RoundTrip(t *testing.T) {
	cols := []LeafZoneColSpec{
		{Name: "ts", Kind: LeafZoneInt},
		{Name: "tenant", Kind: LeafZoneInt},
		{Name: "region", Kind: LeafZoneBytes},
		{Name: "event", Kind: LeafZoneBytes},
	}
	tbl, err := NewLeafZoneTable(cols, 16)
	if err != nil {
		t.Fatal(err)
	}
	if tbl.NumCols() != 4 || tbl.LookupCol("region") != 2 || tbl.LookupCol("missing") != -1 {
		t.Fatalf("schema lookup mismatch")
	}
	for i, c := range cols {
		if tbl.ColName(i) != c.Name || tbl.ColKind(i) != c.Kind {
			t.Fatalf("col %d mismatch: %s %d", i, tbl.ColName(i), tbl.ColKind(i))
		}
	}

	var b LeafZoneBuilder
	// Leaf 0: normal values.
	l0 := tbl.AppendLeaf()
	b.Reset(LeafZoneInt)
	b.AddInt(100)
	b.AddInt(200)
	buf, fl := b.EncodeInto(nil)
	z, ok := DecodeLeafZone(buf, LeafZoneInt, fl)
	if !ok {
		t.Fatal("decode int zone")
	}
	tbl.SetLeafInt(0, l0, z)
	tbl.SetLeafInt(1, l0, LeafZone{Kind: LeafZoneInt, Flags: LeafZoneFlagPresent, Min: 7, Max: 9}) // no bloom -> fail-safe all-ones
	b.Reset(LeafZoneBytes)
	b.AddBytes([]byte("eu-west"))
	b.AddNull()
	buf, fl = b.EncodeInto(nil)
	zb, ok := DecodeLeafZone(buf, LeafZoneBytes, fl)
	if !ok {
		t.Fatal("decode bytes zone")
	}
	tbl.SetLeafBytes(2, l0, zb)
	tbl.SetLeafBytes(3, l0, LeafZone{Kind: LeafZoneBytes, Flags: LeafZoneFlagPresent | LeafZoneFlagAllNull})

	// Leaf 1: split conservative copy of leaf 0.
	l1 := tbl.SplitLeaf(l0)
	if l1 != 1 || tbl.NumLeaves() != 2 {
		t.Fatalf("SplitLeaf: l1=%d leaves=%d", l1, tbl.NumLeaves())
	}
	// Leaf 2..5: populate more leaves, then swap-remove leaf 1.
	for i := 2; i < 6; i++ {
		id := tbl.AppendLeaf()
		tbl.SetLeafIntRaw(0, id, int64(i*1000), int64(i*1000+500), zoneBloomMask(zoneHashUint64(uint64(i*1000))), false, false)
		tbl.SetLeafIntRaw(1, id, int64(i), int64(i), zoneBloomMask(zoneHashUint64(uint64(i))), i%2 == 0, false)
		tbl.SetLeafBytesRaw(2, id, zoneBytesPrefix8([]byte("us-east")), zoneBytesPrefix8([]byte("us-west")), ^uint64(0), false, false)
		tbl.SetLeafBytesRaw(3, id, zoneBytesPrefix8([]byte("click")), zoneBytesPrefix8([]byte("view")), ^uint64(0), false, false)
	}
	moved := tbl.RemoveLeaf(1)
	if moved != 5 || tbl.NumLeaves() != 5 {
		t.Fatalf("RemoveLeaf: moved=%d leaves=%d", moved, tbl.NumLeaves())
	}
	// Ensure leaf 1 now holds what was leaf 5.
	if c, _ := tbl.intCol(0); c.mins[1] != 5000 || c.maxs[1] != 5500 {
		t.Fatalf("swap-remove leaf 1 mismatch: [%d,%d]", c.mins[1], c.maxs[1])
	}
	// Ensure non-Bloom leaf 0/col 1 got ^uint64(0).
	if c, _ := tbl.intCol(1); c.blooms[0] != ^uint64(0) {
		t.Fatalf("no-bloom leaf bloom=%#x, want ^0", c.blooms[0])
	}

	// VZM1 encode/decode round-trip.
	enc, err := tbl.AppendVZM1Into(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) != tbl.VZM1EncodedSize() {
		t.Fatalf("encoded len=%d, want %d", len(enc), tbl.VZM1EncodedSize())
	}
	var dec LeafZoneTable
	if err := DecodeVZM1Into(enc, &dec); err != nil {
		t.Fatalf("DecodeVZM1Into: %v", err)
	}
	reenc, err := dec.AppendVZM1Into(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(enc, reenc) {
		t.Fatalf("VZM1 round-trip bytes differ")
	}

	// Fail-closed corruption checks.
	reseal := func(b []byte) []byte {
		cp := append([]byte(nil), b...)
		sum := crc32.Checksum(cp[:len(cp)-4], vzmCastagnoli)
		binary.LittleEndian.PutUint32(cp[len(cp)-4:], sum)
		return cp
	}
	if err := DecodeVZM1Into(enc, nil); !errors.Is(err, ErrLeafZoneCorrupt) {
		t.Fatalf("nil dst: %v", err)
	}
	badCases := []struct {
		name string
		data []byte
	}{
		{"too_short", enc[:8]},
		{"truncated", enc[:len(enc)-1]},
		{"trailing_byte", append(append([]byte(nil), enc...), 0)},
		{"bad_crc", func() []byte { cp := append([]byte(nil), enc...); cp[len(cp)-1] ^= 1; return cp }()},
		{"bad_magic", func() []byte { cp := append([]byte(nil), enc...); cp[0] = 'X'; return reseal(cp) }()},
		{"bad_ver", func() []byte { cp := append([]byte(nil), enc...); cp[4] = 9; return reseal(cp) }()},
		{"bad_reserved", func() []byte { cp := append([]byte(nil), enc...); cp[5] = 1; return reseal(cp) }()},
		{"dirty_null_tail", func() []byte {
			// For 5 leaves, nullBytes=2, trailing bits in byte 1 are bits 2..7.
			cp := append([]byte(nil), enc...)
			// col 0 starts at vzmHeaderLen(16) + 3 + len("ts")(2) = 21; nullSrc[1] is 22.
			cp[22] |= 0x80
			return reseal(cp)
		}()},
		{"inverted_non_null_bounds", func() []byte {
			cp := append([]byte(nil), enc...)
			// col 0 leaf 2 (at 2000..2500): overwrite min > max.
			off := 16 + 3 + 2 + 2 + 2*8
			binary.LittleEndian.PutUint64(cp[off:], 999999)
			return reseal(cp)
		}()},
	}
	for _, tc := range badCases {
		if err := DecodeVZM1Into(tc.data, &dec); !errors.Is(err, ErrLeafZoneCorrupt) {
			t.Fatalf("%s: got %v, want ErrLeafZoneCorrupt", tc.name, err)
		}
		if dec.NumLeaves() != 0 || dec.NumCols() != 0 {
			t.Fatalf("%s: failed decode did not reset dst (%d cols, %d leaves)", tc.name, dec.NumCols(), dec.NumLeaves())
		}
	}
}

func TestLeafZoneTableSIMDMatchesScalar(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, n := range []int{0, 1, 2, 3, 4, 5, 15, 31, 32, 33, 127} {
		mins := make([]int64, n)
		maxs := make([]int64, n)
		min8s := make([]uint64, n)
		max8s := make([]uint64, n)
		blooms := make([]uint64, n)
		nulls := make([]byte, vzmNullBytes(n))
		for i := range n {
			a := int64(rng.Intn(200) - 100)
			b := a + int64(rng.Intn(50))
			if i%11 == 0 {
				a, b = math.MinInt64, math.MinInt64+10
			} else if i%13 == 0 {
				a, b = math.MaxInt64-10, math.MaxInt64
			}
			mins[i], maxs[i] = a, b
			u0 := rng.Uint64()
			if i%7 == 0 {
				u0 = 0
			} else if i%9 == 0 {
				u0 = math.MaxUint64 - 5
			}
			u1 := u0
			if u0 <= math.MaxUint64-1000 {
				u1 = u0 + uint64(rng.Intn(1000))
			} else {
				u1 = math.MaxUint64
			}
			min8s[i], max8s[i] = u0, u1
			if i%5 == 0 {
				blooms[i] = ^uint64(0)
			} else {
				blooms[i] = zoneBloomMask(zoneHashUint64(uint64(a))) | zoneBloomMask(zoneHashUint64(uint64(b)))
			}
			vzmSetNullFlag(nulls, i, byte(rng.Intn(4)))
		}
		intVals := []int64{-50, 0, 50, math.MinInt64 + 1, math.MaxInt64 - 1}
		intMasks := make([]uint64, len(intVals))
		envMin, envMax := intVals[0], intVals[0]
		for i, v := range intVals {
			intMasks[i] = zoneBloomMask(zoneHashUint64(uint64(v)))
			envMin = min(envMin, v)
			envMax = max(envMax, v)
		}
		if got, want := vzmFilterIntRangeImpl(mins, maxs, -25, 25, nil),
			vzmFilterIntRangeScalar(mins, maxs, -25, 25, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d IntRange mismatch: got %v want %v", n, got, want)
		}
		eqMask := zoneBloomMask(zoneHashUint64(0))
		if got, want := vzmFilterIntEqImpl(mins, maxs, blooms, 0, eqMask, nil),
			vzmFilterIntEqScalar(mins, maxs, blooms, 0, eqMask, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d IntEq mismatch: got %v want %v", n, got, want)
		}
		if got, want := vzmFilterIntInImpl(mins, maxs, blooms, envMin, envMax, intVals, intMasks, nil),
			vzmFilterIntInScalar(mins, maxs, blooms, envMin, envMax, intVals, intMasks, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d IntIn mismatch: got %v want %v", n, got, want)
		}
		pfx := uint64(0)
		mask := zoneBloomMask(zoneHashBytes([]byte("abc")))
		if got, want := vzmFilterBytesEqImpl(min8s, max8s, blooms, pfx, mask, nil),
			vzmFilterBytesEqScalar(min8s, max8s, blooms, pfx, mask, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d BytesEq mismatch", n)
		}
		if got, want := vzmFilterBytesRangeImpl(min8s, max8s, 0, math.MaxUint64-10, nil),
			vzmFilterBytesRangeScalar(min8s, max8s, 0, math.MaxUint64-10, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d BytesRange mismatch", n)
		}
		uVals := []uint64{0, 100, math.MaxUint64 / 2, math.MaxUint64 - 1}
		uMasks := make([]uint64, len(uVals))
		uMin, uMax := uVals[0], uVals[0]
		for i, v := range uVals {
			uMasks[i] = zoneBloomMask(zoneHashUint64(v))
			uMin = min(uMin, v)
			uMax = max(uMax, v)
		}
		if got, want := vzmFilterBytesInImpl(min8s, max8s, blooms, uMin, uMax, uVals, uMasks, nil),
			vzmFilterBytesInScalar(min8s, max8s, blooms, uMin, uMax, uVals, uMasks, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d BytesIn mismatch", n)
		}
		if got, want := vzmFilterIsNullImpl(nulls, n, nil), vzmFilterIsNullScalar(nulls, n, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d IsNull mismatch", n)
		}
		if got, want := vzmFilterNotNullImpl(nulls, n, nil), vzmFilterNotNullScalar(nulls, n, nil); !slices.Equal(got, want) {
			t.Fatalf("n=%d NotNull mismatch", n)
		}
	}
}

func TestLeafZoneTablePruneZeroFalseNegatives(t *testing.T) {
	const leaves = 200
	const rowsPerLeaf = 16
	type row struct {
		a     int64
		aNull bool
		b     int64
		bNull bool
		s     string
		sNull bool
	}
	rng := rand.New(rand.NewSource(7))
	data := make([][]row, leaves)
	tbl, err := NewLeafZoneTable([]LeafZoneColSpec{
		{Name: "a", Kind: LeafZoneInt},
		{Name: "b", Kind: LeafZoneInt},
		{Name: "s", Kind: LeafZoneBytes},
	}, leaves)
	if err != nil {
		t.Fatal(err)
	}
	var zb LeafZoneBuilder
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-south-1", "sa-east-1"}
	for lf := range leaves {
		id := tbl.AppendLeaf()
		allNull := lf%25 == 0
		rows := make([]row, rowsPerLeaf)
		for r := range rowsPerLeaf {
			var x row
			if allNull || rng.Intn(10) == 0 {
				x.aNull = true
			} else {
				x.a = int64(lf*100 + rng.Intn(40))
			}
			if allNull || rng.Intn(10) == 0 {
				x.bNull = true
			} else {
				x.b = int64(rng.Intn(20))
			}
			if allNull || rng.Intn(10) == 0 {
				x.sNull = true
			} else {
				x.s = regions[(lf+rng.Intn(2))%len(regions)]
			}
			rows[r] = x
		}
		data[lf] = rows

		zb.Reset(LeafZoneInt)
		for _, x := range rows {
			if x.aNull {
				zb.AddNull()
			} else {
				zb.AddInt(x.a)
			}
		}
		buf, fl := zb.EncodeInto(nil)
		z, _ := DecodeLeafZone(buf, LeafZoneInt, fl)
		tbl.SetLeafInt(0, id, z)

		zb.Reset(LeafZoneInt)
		for _, x := range rows {
			if x.bNull {
				zb.AddNull()
			} else {
				zb.AddInt(x.b)
			}
		}
		buf, fl = zb.EncodeInto(nil)
		z, _ = DecodeLeafZone(buf, LeafZoneInt, fl)
		tbl.SetLeafInt(1, id, z)

		zb.Reset(LeafZoneBytes)
		for _, x := range rows {
			if x.sNull {
				zb.AddNull()
			} else {
				zb.AddBytes([]byte(x.s))
			}
		}
		buf, fl = zb.EncodeInto(nil)
		z, _ = DecodeLeafZone(buf, LeafZoneBytes, fl)
		tbl.SetLeafBytes(2, id, z)
	}

	check := func(name string, expr LeafZoneExpr, pred func(row) bool) {
		t.Helper()
		var pruner LeafZonePruner
		cands := pruner.PruneLeavesInto(tbl, nil, expr)
		kept := make([]bool, leaves)
		for _, id := range cands {
			kept[id] = true
		}
		for lf, rows := range data {
			for _, x := range rows {
				if pred(x) && !kept[lf] {
					t.Fatalf("%s: FALSE NEGATIVE on leaf %d row %+v", name, lf, x)
				}
			}
		}
		if !slices.IsSorted(cands) {
			t.Fatalf("%s: candidates not sorted", name)
		}
		for i := 1; i < len(cands); i++ {
			if cands[i] == cands[i-1] {
				t.Fatalf("%s: duplicate candidate %d", name, cands[i])
			}
		}
	}

	check("int_eq", ZoneIntEq(0, 5010), func(r row) bool { return !r.aNull && r.a == 5010 })
	check("int_between", ZoneIntBetween(0, 3000, 3500), func(r row) bool { return !r.aNull && r.a >= 3000 && r.a <= 3500 })
	check("int_open", ZoneIntRange(0, 3000, 3500, false, false), func(r row) bool { return !r.aNull && r.a > 3000 && r.a < 3500 })
	check("int_lt", ZoneIntLt(0, 1000), func(r row) bool { return !r.aNull && r.a < 1000 })
	check("int_le", ZoneIntLe(0, 1000), func(r row) bool { return !r.aNull && r.a <= 1000 })
	check("int_gt", ZoneIntGt(0, 18000), func(r row) bool { return !r.aNull && r.a > 18000 })
	check("int_ge", ZoneIntGe(0, 18000), func(r row) bool { return !r.aNull && r.a >= 18000 })
	check("int_in", ZoneIntIn(1, []int64{3, 7, 15}), func(r row) bool { return !r.bNull && (r.b == 3 || r.b == 7 || r.b == 15) })
	check("bytes_eq", ZoneBytesEq(2, []byte("eu-central-1")), func(r row) bool { return !r.sNull && r.s == "eu-central-1" })
	check("bytes_range", ZoneBytesRange(2, []byte("eu"), []byte("sa")), func(r row) bool { return !r.sNull && r.s >= "eu" && r.s <= "sa" })
	check("bytes_in", ZoneBytesIn(2, [][]byte{[]byte("ap-south-1"), []byte("us-west-2")}), func(r row) bool {
		return !r.sNull && (r.s == "ap-south-1" || r.s == "us-west-2")
	})
	check("is_null", ZoneIsNull(0), func(r row) bool { return r.aNull })
	check("not_null", ZoneNotNull(0), func(r row) bool { return !r.aNull })
	check("and_compound", ZoneAnd(ZoneIntBetween(0, 4000, 9000), ZoneIntIn(1, []int64{2, 5}), ZoneBytesEq(2, []byte("us-east-1"))),
		func(r row) bool {
			return !r.aNull && r.a >= 4000 && r.a <= 9000 && !r.bNull && (r.b == 2 || r.b == 5) && !r.sNull && r.s == "us-east-1"
		})
	check("or_compound", ZoneOr(ZoneIntLt(0, 500), ZoneIntGt(0, 19500), ZoneIsNull(2)),
		func(r row) bool {
			return (!r.aNull && r.a < 500) || (!r.aNull && r.a > 19500) || r.sNull
		})
	check("and_or_nested", ZoneAnd(ZoneNotNull(0), ZoneOr(ZoneBytesEq(2, []byte("us-east-1")), ZoneIntEq(1, 19))),
		func(r row) bool {
			return !r.aNull && ((!r.sNull && r.s == "us-east-1") || (!r.bNull && r.b == 19))
		})
}

func TestLeafZoneTableZeroAllocs(t *testing.T) {
	const leaves = 4096
	tbl, err := NewLeafZoneTable([]LeafZoneColSpec{
		{Name: "ts", Kind: LeafZoneInt},
		{Name: "tag", Kind: LeafZoneBytes},
	}, leaves)
	if err != nil {
		t.Fatal(err)
	}
	for i := range leaves {
		id := tbl.AppendLeaf()
		tbl.SetLeafIntRaw(0, id, int64(i*100), int64(i*100+99), zoneBloomMask(zoneHashUint64(uint64(i*100))), i%16 == 0, i%100 == 0)
		tbl.SetLeafBytesRaw(1, id, zoneBytesPrefix8([]byte("us-east")), zoneBytesPrefix8([]byte("us-west")), zoneBloomMask(zoneHashBytes([]byte("us-east"))), false, false)
	}

	encBuf := make([]byte, 0, tbl.VZM1EncodedSize())
	encBuf, err = tbl.AppendVZM1Into(encBuf[:0])
	if err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(20, func() {
		var err error
		encBuf, err = tbl.AppendVZM1Into(encBuf[:0])
		if err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("AppendVZM1Into allocs/run = %v, want 0", n)
	}

	var reloaded LeafZoneTable
	if err := DecodeVZM1Into(encBuf, &reloaded); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(20, func() {
		if err := DecodeVZM1Into(encBuf, &reloaded); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("DecodeVZM1Into allocs/run = %v, want 0", n)
	}

	zInt := LeafZone{Kind: LeafZoneInt, Flags: LeafZoneFlagPresent | LeafZoneFlagHasBloom, Min: 5, Max: 9, Bloom: 3}
	zBytes := LeafZone{Kind: LeafZoneBytes, Flags: LeafZoneFlagPresent | LeafZoneFlagHasBloom, Min8: 1, Max8: 2, Bloom: 3}
	if n := testing.AllocsPerRun(50, func() {
		tbl.SetLeafInt(0, 42, zInt)
		tbl.SetLeafBytes(1, 42, zBytes)
	}); n != 0 {
		t.Fatalf("SetLeaf* allocs/run = %v, want 0", n)
	}

	var pruner LeafZonePruner
	dst := make([]uint32, 0, leaves)
	inVals := []int64{100, 50000, 120000, 250000}
	andExpr := ZoneAnd(ZoneIntBetween(0, 10000, 20000), ZoneBytesEq(1, []byte("us-east")))
	orExpr := ZoneOr(ZoneIntLt(0, 500), ZoneIntGt(0, 400000))
	inExpr := ZoneIntIn(0, inVals)
	nullExpr := ZoneIsNull(0)
	for _, tc := range []struct {
		name string
		expr LeafZoneExpr
	}{
		{"between", ZoneIntBetween(0, 10000, 20000)},
		{"and", andExpr},
		{"or", orExpr},
		{"in", inExpr},
		{"is_null", nullExpr},
	} {
		dst = pruner.PruneLeavesInto(tbl, dst[:0], tc.expr)
		if n := testing.AllocsPerRun(30, func() {
			dst = pruner.PruneLeavesInto(tbl, dst[:0], tc.expr)
		}); n != 0 {
			t.Fatalf("PruneLeavesInto(%s) allocs/run = %v, want 0", tc.name, n)
		}
	}
}

func FuzzLeafZoneTableVZM1(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Add([]byte("VZM1\x01\x00\x01\x00\x02\x00\x00\x00\x01\x00\x00\x00a"))
	f.Fuzz(func(t *testing.T, data []byte) {
		// Arbitrary bytes must never panic and must fail closed.
		var dst LeafZoneTable
		_ = DecodeVZM1Into(data, &dst)

		// Differential check: simd == scalar on fuzz-generated leaf zones.
		n := len(data)
		if n > 64 {
			n = 64
		}
		if n == 0 {
			return
		}
		mins := make([]int64, n)
		maxs := make([]int64, n)
		min8s := make([]uint64, n)
		max8s := make([]uint64, n)
		blooms := make([]uint64, n)
		nulls := make([]byte, vzmNullBytes(n))
		for i := range n {
			b := data[i]
			a := int64(int8(b))
			mins[i] = a
			maxs[i] = a + int64(b&7)
			min8s[i] = uint64(b)
			max8s[i] = uint64(b) + uint64(b&7)
			blooms[i] = zoneBloomMask(zoneHashUint64(uint64(a)))
			vzmSetNullFlag(nulls, i, b&3)
		}
		tVal := int64(int8(data[0]))
		inVals := []int64{tVal, tVal + 2}
		inMasks := []uint64{zoneBloomMask(zoneHashUint64(uint64(tVal))), zoneBloomMask(zoneHashUint64(uint64(tVal + 2)))}
		if !slices.Equal(
			vzmFilterIntInImpl(mins, maxs, blooms, tVal, tVal+2, inVals, inMasks, nil),
			vzmFilterIntInScalar(mins, maxs, blooms, tVal, tVal+2, inVals, inMasks, nil),
		) {
			t.Fatal("IntIn simd != scalar")
		}
		if !slices.Equal(
			vzmFilterBytesRangeImpl(min8s, max8s, uint64(data[0]), uint64(data[0])+5, nil),
			vzmFilterBytesRangeScalar(min8s, max8s, uint64(data[0]), uint64(data[0])+5, nil),
		) {
			t.Fatal("BytesRange simd != scalar")
		}
		if !slices.Equal(vzmFilterIsNullImpl(nulls, n, nil), vzmFilterIsNullScalar(nulls, n, nil)) {
			t.Fatal("IsNull mismatch")
		}
		if !slices.Equal(vzmFilterNotNullImpl(nulls, n, nil), vzmFilterNotNullScalar(nulls, n, nil)) {
			t.Fatal("NotNull mismatch")
		}
	})
}

func buildScaleZoneTable(tb testing.TB) *LeafZoneTable {
	tb.Helper()
	const leaves = 65536
	cols := []LeafZoneColSpec{
		{Name: "ts", Kind: LeafZoneInt},
		{Name: "tenant", Kind: LeafZoneInt},
		{Name: "shard", Kind: LeafZoneInt},
		{Name: "amount", Kind: LeafZoneInt},
		{Name: "region", Kind: LeafZoneBytes},
		{Name: "event", Kind: LeafZoneBytes},
		{Name: "device", Kind: LeafZoneBytes},
		{Name: "status", Kind: LeafZoneBytes},
	}
	tbl, err := NewLeafZoneTable(cols, leaves)
	if err != nil {
		tb.Fatal(err)
	}
	regions := [][]byte{[]byte("us-east-1"), []byte("us-west-2"), []byte("eu-west-1"), []byte("ap-east-1")}
	for i := range leaves {
		id := tbl.AppendLeaf()
		// Ordered timeseries: 128 s per leaf.
		tbl.SetLeafIntRaw(0, id, int64(i*128), int64(i*128+127), zoneBloomMask(zoneHashUint64(uint64(i*128))), i%512 == 0, false)
		// Sparse tenant IDs (1000 distinct values across 65,536 leaves).
		tid := int64(i % 1000)
		tbl.SetLeafIntRaw(1, id, tid, tid, zoneBloomMask(zoneHashUint64(uint64(tid))), false, false)
		tbl.SetLeafIntRaw(2, id, int64(i%16), int64(i%16), zoneBloomMask(zoneHashUint64(uint64(i%16))), false, false)
		tbl.SetLeafIntRaw(3, id, int64(i%200), int64(i%200+50), ^uint64(0), i%1024 == 0, false)
		reg := regions[i%len(regions)]
		p := zoneBytesPrefix8(reg)
		tbl.SetLeafBytesRaw(4, id, p, p, zoneBloomMask(zoneHashBytes(reg)), false, false)
		tbl.SetLeafBytesRaw(5, id, p, p, ^uint64(0), false, false)
		tbl.SetLeafBytesRaw(6, id, p, p, ^uint64(0), false, false)
		tbl.SetLeafBytesRaw(7, id, p, p, ^uint64(0), false, false)
	}
	return tbl
}

func TestLeafZoneTableScaleAndGC(t *testing.T) {
	if testing.Short() {
		t.Skip("65k-leaf scale test runs in full mode")
	}
	const leaves = 65536
	const rows = leaves * 128
	tbl := buildScaleZoneTable(t)
	enc, err := tbl.AppendVZM1Into(nil)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var ms runtime.MemStats
	var gcSum time.Duration
	var gcMax time.Duration
	for range 5 {
		t0 := time.Now()
		runtime.GC()
		d := time.Since(t0)
		gcSum += d
		runtime.ReadMemStats(&ms)
		if p := time.Duration(ms.PauseNs[(ms.NumGC+255)%256]); p > gcMax {
			gcMax = p
		}
	}
	t.Logf("VZM1 (65536 leaves x 8 cols = %d rows): %d B (%.3f B/row), gc_wall_avg=%v, stw_max=%v",
		rows, len(enc), float64(len(enc))/float64(rows), gcSum/5, gcMax)

	var pruner LeafZonePruner
	dst := make([]uint32, 0, leaves)
	inVals := []int64{7, 113, 251, 389, 503, 641, 773, 911}
	queries := []struct {
		name string
		expr LeafZoneExpr
	}{
		{"ts_between_64_leaves", ZoneIntBetween(0, 50000*128, 50063*128)},
		{"tenant_eq_sparse", ZoneIntEq(1, 777)},
		{"tenant_in_8", ZoneIntIn(1, inVals)},
		{"compound_and", ZoneAnd(ZoneIntBetween(0, 40000*128, 41000*128), ZoneIntEq(1, 42), ZoneBytesEq(4, []byte("eu-west-1")))},
		{"is_null_sparse", ZoneIsNull(0)},
	}
	for _, q := range queries {
		t0 := time.Now()
		const reps = 20
		for range reps {
			dst = pruner.PruneLeavesInto(tbl, dst[:0], q.expr)
		}
		el := time.Since(t0) / reps
		skipped := 100.0 * float64(leaves-len(dst)) / float64(leaves)
		t.Logf("%s: kept=%d/%d (%.2f%% skipped), %v (%.2f ns/leaf)",
			q.name, len(dst), leaves, skipped, el, float64(el.Nanoseconds())/float64(leaves))
	}
}

func BenchmarkLeafZoneTablePrune(b *testing.B) {
	const leaves = 65536
	tbl := buildScaleZoneTable(b)
	var pruner LeafZonePruner
	dst := make([]uint32, 0, leaves)
	inVals := []int64{7, 113, 251, 389, 503, 641, 773, 911}
	enc, err := tbl.AppendVZM1Into(nil)
	if err != nil {
		b.Fatal(err)
	}
	var dec LeafZoneTable
	_ = DecodeVZM1Into(enc, &dec)

	for _, tc := range []struct {
		name string
		expr LeafZoneExpr
	}{
		{"ts_between", ZoneIntBetween(0, 50000*128, 50063*128)},
		{"tenant_eq", ZoneIntEq(1, 777)},
		{"tenant_in8", ZoneIntIn(1, inVals)},
		{"compound_and", ZoneAnd(ZoneIntBetween(0, 40000*128, 41000*128), ZoneIntEq(1, 42), ZoneBytesEq(4, []byte("eu-west-1")))},
		{"is_null", ZoneIsNull(0)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				dst = pruner.PruneLeavesInto(tbl, dst[:0], tc.expr)
			}
			skipped := 100.0 * float64(leaves-len(dst)) / float64(leaves)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(leaves)), "ns/leaf")
			b.ReportMetric(skipped, "%skip")
		})
	}
	b.Run("vzm1_decode", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := DecodeVZM1Into(enc, &dec); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(enc))/float64(b.Elapsed().Nanoseconds()/int64(max(1, b.N))), "B/ns")
	})
}

var _ = fmt.Sprintf

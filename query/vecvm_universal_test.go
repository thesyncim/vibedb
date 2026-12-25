package query

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestUniversalVecVMStructsPointerFree(t *testing.T) {
	if got := reflect.TypeFor[VecStringView]().Size(); got != 16 {
		t.Fatalf("sizeof(VecStringView) = %d, want 16", got)
	}
	elemTypes := []struct {
		name string
		typ  reflect.Type
	}{
		{"VecStringView", reflect.TypeFor[VecStringView]()},
		{"UVecNullMask", reflect.TypeFor[UVecNullMask]()},
		{"UVecAggState", reflect.TypeFor[UVecAggState]()},
		{"UniversalGroupBy.ctrls", reflect.TypeFor[uint64]()},
		{"UniversalGroupBy.slots", reflect.TypeFor[uint32]()},
		{"UniversalGroupBy.KeyOff", reflect.TypeFor[uint32]()},
		{"UniversalGroupBy.KeyLen", reflect.TypeFor[uint32]()},
		{"UniversalGroupBy.KeyHash", reflect.TypeFor[uint64]()},
		{"UniversalGroupBy.KeyArena", reflect.TypeFor[byte]()},
	}
	for _, tc := range elemTypes {
		if typeHasPointer(tc.typ) {
			t.Fatalf("%s (%s) contains a Go pointer", tc.name, tc.typ)
		}
	}
}

func TestVecStringViewGermanStrings(t *testing.T) {
	samples := []string{
		"",
		"a",
		"ab",
		"abc",
		"abcd",
		"abcdefghijkl",
		"abcdefghijklm",
		"https://vibedb.dev/",
		"https://vibedb.org/",
		"café-naïve-日本語",
		"UPPER_ASCII_éÜ",
	}
	var arena []byte
	views := make([]VecStringView, len(samples))
	for i, s := range samples {
		views[i] = MakeVecStringView(s, &arena)
		if len(s) <= UVecShortMax && views[i].Len != uint32(len(s)) {
			t.Fatalf("short len mismatch for %q", s)
		}
	}
	var shortArena []byte
	for _, s := range samples[:6] {
		_ = MakeVecStringView(s, &shortArena)
	}
	if len(shortArena) != 0 {
		t.Fatalf("expected 0 arena bytes for <=12B German strings, got %d", len(shortArena))
	}

	var buf [UVecShortMax]byte
	for i, s := range samples {
		if got := string(views[i].Bytes(arena, &buf)); got != s {
			t.Fatalf("Bytes[%d] = %q, want %q", i, got, s)
		}
		for j, s2 := range samples {
			if eq := views[i].Equal(views[j], arena, arena); eq != (s == s2) {
				t.Fatalf("Equal(%q, %q) = %v, want %v", s, s2, eq, s == s2)
			}
			if cmpGot := views[i].Compare(views[j], arena, arena); cmpGot != strings.Compare(s, s2) {
				t.Fatalf("Compare(%q, %q) = %d, want %d", s, s2, cmpGot, strings.Compare(s, s2))
			}
			if sw := views[i].StartsWith(views[j], []byte(s2), arena); sw != strings.HasPrefix(s, s2) {
				t.Fatalf("StartsWith(%q, %q) = %v, want %v", s, s2, sw, strings.HasPrefix(s, s2))
			}
		}
	}
}

func TestUniversalVecVMCalendarParity(t *testing.T) {
	dates := []string{
		"1900-02-28T23:59:59Z",
		"1969-12-31T00:00:00Z",
		"1969-12-31T23:59:59Z",
		"1970-01-01T00:00:00Z",
		"2000-02-29T12:34:56Z",
		"2024-02-29T07:15:42Z",
		"2024-06-15T18:45:09Z",
		"2026-12-23T17:49:13Z",
	}
	for _, ds := range dates {
		tm, err := time.Parse(time.RFC3339, ds)
		if err != nil {
			t.Fatal(err)
		}
		us := tm.UnixMicro()
		days := uvecFloorDiv(us, uvecMicrosPerDay)

		if got := uvecExtractFromDays(days, UVecUnitYear); got != int64(tm.Year()) {
			t.Fatalf("%s year: got %d want %d", ds, got, tm.Year())
		}
		if got := uvecExtractFromDays(days, UVecUnitMonth); got != int64(tm.Month()) {
			t.Fatalf("%s month: got %d want %d", ds, got, tm.Month())
		}
		if got := uvecExtractFromDays(days, UVecUnitDay); got != int64(tm.Day()) {
			t.Fatalf("%s day: got %d want %d", ds, got, tm.Day())
		}
		if got := uvecExtractFromDays(days, UVecUnitDOW); got != int64(tm.Weekday()) {
			t.Fatalf("%s dow: got %d want %d", ds, got, tm.Weekday())
		}
		if got := uvecExtractFromDays(days, UVecUnitDOY); got != int64(tm.YearDay()) {
			t.Fatalf("%s doy: got %d want %d", ds, got, tm.YearDay())
		}
		if got := uvecExtractFromMicros(us, UVecUnitHour); got != int64(tm.Hour()) {
			t.Fatalf("%s hour: got %d want %d", ds, got, tm.Hour())
		}
		if got := uvecExtractFromMicros(us, UVecUnitMinute); got != int64(tm.Minute()) {
			t.Fatalf("%s min: got %d want %d", ds, got, tm.Minute())
		}
		if got := uvecExtractFromMicros(us, UVecUnitSecond); got != int64(tm.Second()) {
			t.Fatalf("%s sec: got %d want %d", ds, got, tm.Second())
		}
		if got := uvecDateTruncMicros(us, UVecUnitMonth); got != time.Date(tm.Year(), tm.Month(), 1, 0, 0, 0, 0, time.UTC).UnixMicro() {
			t.Fatalf("%s trunc month mismatch", ds)
		}
		if got := uvecDateTruncMicros(us, UVecUnitYear); got != time.Date(tm.Year(), 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro() {
			t.Fatalf("%s trunc year mismatch", ds)
		}
		if got := uvecDateTruncMicros(us, UVecUnitHour); got != tm.Truncate(time.Hour).UnixMicro() {
			t.Fatalf("%s trunc hour mismatch", ds)
		}
	}
}

func TestUniversalVecVMOpsAnd3ValuedLogic(t *testing.T) {
	batch := UVecBatch{Rows: 6, Cols: make([]UVecReg, 4)}
	batch.Cols[0].Kind = UVecTypeInt64
	batch.Cols[0].I64[0], batch.Cols[0].I64[1], batch.Cols[0].I64[3], batch.Cols[0].I64[4], batch.Cols[0].I64[5] = 10, 20, 0, -5, 10
	batch.Cols[0].Null.SetNull(2)

	batch.Cols[1].Kind = UVecTypeBool
	batch.Cols[1].I64[0], batch.Cols[1].I64[1], batch.Cols[1].I64[3], batch.Cols[1].I64[4] = 1, 0, 1, 0
	batch.Cols[1].Null.SetNull(2)
	batch.Cols[1].Null.SetNull(5)

	batch.Cols[2].Kind = UVecTypeString
	strs := []string{"Alpha_URL", "https://VIBEDB.dev/Café", "", "", "HELLO_WORLD_ÉÜ", "beta_end.COM"}
	for i, s := range strs {
		if i == 3 {
			batch.Cols[2].Null.SetNull(i)
			continue
		}
		batch.Cols[2].Str[i] = MakeVecStringView(s, &batch.StrArena)
	}

	baseTS := time.Date(2024, 2, 29, 15, 30, 45, 0, time.UTC).UnixMicro()
	batch.Cols[3].Kind = UVecTypeTimestamp
	for i := range batch.Rows {
		if i == 4 {
			batch.Cols[3].Null.SetNull(i)
			continue
		}
		batch.Cols[3].I64[i] = baseTS
	}

	prog := UVecProgram{NumRegs: 16}
	inSetID := prog.AddInInt64([]int64{10, 99}, true)
	likePreID := prog.AddLike("https://%")
	likeContID := prog.AddLike("%world%")
	likeSufID := prog.AddLike("%.com")
	prog.Instrs = []UVecInstr{
		{Op: UVecOpLoadCol, Dst: 0, A: 0},
		{Op: UVecOpLoadCol, Dst: 1, A: 1},
		{Op: UVecOpLoadCol, Dst: 2, A: 2},
		{Op: UVecOpLoadCol, Dst: 3, A: 3},
		{Op: UVecOpConstInt, Dst: 4, ImmI64: 100},
		{Op: UVecOpDiv, Dst: 5, A: 4, B: 0},
		{Op: UVecOpCoalesce, Dst: 6, A: 0, B: 4},
		{Op: UVecOpAnd, Dst: 7, A: 1, B: 1},
		{Op: UVecOpOr, Dst: 8, A: 1, B: 7},
		{Op: UVecOpNot, Dst: 9, A: 1},
		{Op: UVecOpInInt64, Dst: 10, A: 0, ImmLitID: inSetID},
		{Op: UVecOpLowerASCII, Dst: 11, A: 2},
		{Op: UVecOpLike, Dst: 12, A: 11, ImmLitID: likePreID},
		{Op: UVecOpLike, Dst: 13, A: 11, ImmLitID: likeContID},
		{Op: UVecOpLike, Dst: 14, A: 11, ImmLitID: likeSufID},
		{Op: UVecOpDateTrunc, Dst: 15, A: 3, Unit: UVecUnitMonth},
		{Op: UVecOpCaseWhen, Dst: 7, A: 0, B: 4, C: 1},
		{Op: UVecOpSubstr, Dst: 8, A: 11, B: 1, C: 5, ImmI64: 1},
		{Op: UVecOpExtract, Dst: 9, A: 3, Unit: UVecUnitMonth},
		{Op: UVecOpAdd, Dst: 4, A: 6, B: 9},
	}

	var vm UniversalVecVM
	if err := vm.EvalBatch(&prog, &batch); err != nil {
		t.Fatal(err)
	}
	if vm.Regs[5].I64[0] != 10 || vm.Regs[5].I64[1] != 5 || !vm.Regs[5].Null.IsNull(2) || !vm.Regs[5].Null.IsNull(3) {
		t.Fatalf("DIV mismatch")
	}
	if vm.Regs[6].Null.IsNull(2) || vm.Regs[6].I64[2] != 100 {
		t.Fatalf("COALESCE mismatch")
	}
	if vm.Regs[10].Null.IsNull(0) || vm.Regs[10].I64[0] != 1 || !vm.Regs[10].Null.IsNull(1) || !vm.Regs[10].Null.IsNull(2) {
		t.Fatalf("3-valued IN failed")
	}
	var buf [UVecShortMax]byte
	if got := string(vm.Regs[11].Str[1].Bytes(vm.OutArena, &buf)); got != "https://vibedb.dev/café" {
		t.Fatalf("LOWER UTF-8 row1 = %q", got)
	}
	if got := string(vm.Regs[11].Str[4].Bytes(vm.OutArena, &buf)); got != "hello_world_ÉÜ" {
		t.Fatalf("LOWER UTF-8 row4 = %q", got)
	}
	if vm.Regs[12].I64[1] != 1 || vm.Regs[12].I64[0] != 0 || !vm.Regs[12].Null.IsNull(3) ||
		vm.Regs[13].I64[4] != 1 || vm.Regs[13].I64[0] != 0 ||
		vm.Regs[14].I64[5] != 1 || vm.Regs[14].I64[0] != 0 {
		t.Fatalf("LIKE mismatch")
	}
	if vm.Regs[7].I64[0] != 10 || vm.Regs[7].I64[1] != 100 || vm.Regs[7].I64[2] != 100 {
		t.Fatalf("CASE WHEN mismatch")
	}
	if got := string(vm.Regs[8].Str[0].Bytes(vm.OutArena, &buf)); got != "alpha" {
		t.Fatalf("SUBSTR row0 = %q, want 'alpha'", got)
	}
	if wantTrunc := time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC).UnixMicro(); vm.Regs[15].I64[0] != wantTrunc || !vm.Regs[15].Null.IsNull(4) {
		t.Fatalf("DATE_TRUNC mismatch")
	}
	if vm.Regs[9].I64[0] != 2 || !vm.Regs[9].Null.IsNull(4) {
		t.Fatalf("EXTRACT month mismatch")
	}

	p3 := UVecProgram{
		NumRegs: 4,
		Instrs: []UVecInstr{
			{Op: UVecOpLoadCol, Dst: 0, A: 0},
			{Op: UVecOpLoadCol, Dst: 1, A: 1},
			{Op: UVecOpAnd, Dst: 2, A: 0, B: 1},
			{Op: UVecOpOr, Dst: 3, A: 0, B: 1},
		},
	}
	b3 := UVecBatch{Rows: 3, Cols: make([]UVecReg, 2)}
	b3.Cols[0].Kind = UVecTypeBool
	b3.Cols[0].I64[0], b3.Cols[0].I64[1] = 1, 0
	b3.Cols[0].Null.SetNull(2)
	b3.Cols[1].Kind = UVecTypeBool
	b3.Cols[1].Null.SetAll()
	if err := vm.EvalBatch(&p3, &b3); err != nil {
		t.Fatal(err)
	}
	if !vm.Regs[2].Null.IsNull(0) || vm.Regs[2].Null.IsNull(1) || vm.Regs[2].I64[1] != 0 || !vm.Regs[2].Null.IsNull(2) {
		t.Fatal("3-valued AND truth table failed")
	}
	if vm.Regs[3].Null.IsNull(0) || vm.Regs[3].I64[0] != 1 || !vm.Regs[3].Null.IsNull(1) || !vm.Regs[3].Null.IsNull(2) {
		t.Fatal("3-valued OR truth table failed")
	}
}

func TestUniversalGroupByCompositeParity(t *testing.T) {
	const rows = 5_000
	const numStr = 25
	var arena []byte
	strs := make([]VecStringView, numStr)
	for i := range numStr {
		if i%3 == 0 {
			strs[i] = MakeVecStringView(fmt.Sprintf("long-string-domain-entry-%03d.example.com", i), &arena)
		} else {
			strs[i] = MakeVecStringView(fmt.Sprintf("s%02d", i), &arena)
		}
	}

	type refKey struct {
		i    int64
		fb   uint64
		s    string
		null bool
	}
	type refVal struct {
		cnt, vcnt     uint64
		sum, min, max int64
		distinct      map[int64]struct{}
	}
	ref := make(map[refKey]*refVal)
	gb := NewUniversalGroupBy(256, true)
	var strBuf [UVecShortMax]byte

	for base := 0; base < rows; base += UVecBatchRows {
		n := min(UVecBatchRows, rows-base)
		cols := make([]UVecReg, 3)
		cols[0].Kind = UVecTypeInt64
		cols[1].Kind = UVecTypeFloat64
		cols[2].Kind = UVecTypeString
		valCol := UVecReg{Kind: UVecTypeInt64}

		for i := range n {
			r := base + i
			if r%17 == 0 {
				cols[0].Null.SetNull(i)
			} else {
				cols[0].I64[i] = int64(r % 7)
			}
			switch r % 5 {
			case 0:
				cols[1].F64[i] = math.Copysign(0, -1)
			case 1:
				cols[1].F64[i] = 0.0
			case 2:
				cols[1].F64[i] = math.NaN()
			default:
				cols[1].F64[i] = float64(r % 4)
			}
			cols[2].Str[i] = strs[r%numStr]
			if r%11 == 0 {
				valCol.Null.SetNull(i)
			} else {
				valCol.I64[i] = int64(r%13) - 6
			}

			rk := refKey{
				null: cols[0].Null.IsNull(i),
				i:    cols[0].I64[i],
				fb:   uvecCanonicalFloat64Bits(cols[1].F64[i]),
				s:    string(cols[2].Str[i].Bytes(arena, &strBuf)),
			}
			rv := ref[rk]
			if rv == nil {
				rv = &refVal{distinct: make(map[int64]struct{})}
				ref[rk] = rv
			}
			rv.cnt++
			if !valCol.Null.IsNull(i) {
				v := valCol.I64[i]
				if rv.vcnt == 0 {
					rv.sum, rv.min, rv.max = v, v, v
				} else {
					rv.sum += v
					rv.min = min(rv.min, v)
					rv.max = max(rv.max, v)
				}
				rv.vcnt++
				rv.distinct[v] = struct{}{}
			}
		}
		gb.AddBatch(cols, &valCol, n, nil, arena)
	}

	if gb.Len() != len(ref) {
		t.Fatalf("group count mismatch: got %d, want %d", gb.Len(), len(ref))
	}
	for rk, want := range ref {
		qCols := make([]UVecReg, 3)
		qCols[0].Kind = UVecTypeInt64
		if rk.null {
			qCols[0].Null.SetNull(0)
		} else {
			qCols[0].I64[0] = rk.i
		}
		qCols[1].Kind = UVecTypeFloat64
		qCols[1].F64[0] = math.Float64frombits(rk.fb)
		qCols[2].Kind = UVecTypeString
		var qa []byte
		qCols[2].Str[0] = MakeVecStringView(rk.s, &qa)

		got, ok := gb.Lookup(qCols, 0, qa)
		if !ok || got.Count != want.cnt || got.ValCount != want.vcnt || got.DistinctCount != uint64(len(want.distinct)) {
			t.Fatalf("group %+v mismatch: ok=%v got=%+v want=%+v", rk, ok, got, want)
		}
		if want.vcnt > 0 && (got.SumInt != want.sum || got.MinInt != want.min || got.MaxInt != want.max) {
			t.Fatalf("group %+v aggs mismatch", rk)
		}
	}
}

func TestUniversalVecVMWarmZeroAllocs(t *testing.T) {
	batch := UVecBatch{Rows: UVecBatchRows, Cols: make([]UVecReg, 3)}
	batch.Cols[0].Kind = UVecTypeInt64
	batch.Cols[1].Kind = UVecTypeString
	batch.Cols[2].Kind = UVecTypeTimestamp
	baseTS := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC).UnixMicro()
	for i := range UVecBatchRows {
		batch.Cols[0].I64[i] = int64(i)
		batch.Cols[1].Str[i] = MakeVecStringView(fmt.Sprintf("HTTPS://EXAMPLE.COM/path/%04d", i), &batch.StrArena)
		batch.Cols[2].I64[i] = baseTS + int64(i)*60_000_000
	}

	prog := UVecProgram{NumRegs: 8}
	likeID := prog.AddLike("https://%")
	prog.Instrs = []UVecInstr{
		{Op: UVecOpLoadCol, Dst: 0, A: 0},
		{Op: UVecOpLoadCol, Dst: 1, A: 1},
		{Op: UVecOpLoadCol, Dst: 2, A: 2},
		{Op: UVecOpLowerASCII, Dst: 3, A: 1},
		{Op: UVecOpLike, Dst: 4, A: 3, ImmLitID: likeID},
		{Op: UVecOpDateTrunc, Dst: 5, A: 2, Unit: UVecUnitHour},
		{Op: UVecOpExtract, Dst: 6, A: 5, Unit: UVecUnitHour},
	}

	var vm UniversalVecVM
	if err := vm.EvalBatch(&prog, &batch); err != nil {
		t.Fatal(err)
	}
	selBuf := vm.FilterInto(nil, 4, batch.Rows)
	if allocs := alloctest.PerRun(50, func() {
		if err := vm.EvalBatch(&prog, &batch); err != nil {
			panic(err)
		}
		selBuf = vm.FilterInto(selBuf, 4, batch.Rows)
	}); allocs != 0 {
		t.Fatalf("UniversalVecVM.EvalBatch warm allocs = %.2f, want 0.00", allocs)
	}

	gb := NewUniversalGroupBy(2048, false)
	gbCols := []UVecReg{batch.Cols[0], batch.Cols[1]}
	gb.AddBatch(gbCols, &batch.Cols[0], batch.Rows, selBuf, batch.StrArena)
	if allocs := alloctest.PerRun(50, func() {
		gb.Reset(2048)
		gb.AddBatch(gbCols, &batch.Cols[0], batch.Rows, selBuf, batch.StrArena)
	}); allocs != 0 {
		t.Fatalf("UniversalGroupBy.AddBatch warm allocs = %.2f, want 0.00", allocs)
	}
}

func BenchmarkUniversalVecVMAndCompositeGroupBy(b *testing.B) {
	for _, totalRows := range []int{100_000, 1_000_000} {
		nBatches := (totalRows + UVecBatchRows - 1) / UVecBatchRows
		batches := make([]UVecBatch, nBatches)
		rawStrs := make([]string, totalRows)
		rawDates := make([]int64, totalRows)
		rawKeys := make([]int64, totalRows)
		baseTS := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
		for r := range totalRows {
			rawKeys[r] = int64(r % 20_000)
			rawStrs[r] = fmt.Sprintf("HTTPS://DOMAIN-%03d.COM/item/%d", r%500, r%100)
			rawDates[r] = baseTS + int64(r%10000)*3600_000_000
		}
		for bi := range nBatches {
			start := bi * UVecBatchRows
			n := min(UVecBatchRows, totalRows-start)
			bt := &batches[bi]
			bt.Rows = n
			bt.Cols = make([]UVecReg, 3)
			bt.Cols[0].Kind = UVecTypeInt64
			bt.Cols[1].Kind = UVecTypeString
			bt.Cols[2].Kind = UVecTypeTimestamp
			for i := range n {
				r := start + i
				bt.Cols[0].I64[i] = rawKeys[r]
				bt.Cols[1].Str[i] = MakeVecStringView(rawStrs[r], &bt.StrArena)
				bt.Cols[2].I64[i] = rawDates[r]
			}
		}

		prog := UVecProgram{NumRegs: 7}
		likeID := prog.AddLike("https://domain-0%")
		prog.Instrs = []UVecInstr{
			{Op: UVecOpLoadCol, Dst: 0, A: 0},
			{Op: UVecOpLoadCol, Dst: 1, A: 1},
			{Op: UVecOpLoadCol, Dst: 2, A: 2},
			{Op: UVecOpLowerASCII, Dst: 3, A: 1},
			{Op: UVecOpLike, Dst: 4, A: 3, ImmLitID: likeID},
			{Op: UVecOpDateTrunc, Dst: 5, A: 2, Unit: UVecUnitDay},
			{Op: UVecOpExtract, Dst: 6, A: 5, Unit: UVecUnitMonth},
		}

		b.Run(fmt.Sprintf("%dk/UniversalVecVM", totalRows/1000), func(b *testing.B) {
			var vm UniversalVecVM
			gb := NewUniversalGroupBy(65536, false)
			sel := make([]uint16, 0, UVecBatchRows)
			keyRegs := make([]UVecReg, 2)
			for bi := range nBatches {
				bt := &batches[bi]
				_ = vm.EvalBatch(&prog, bt)
				sel = vm.FilterInto(sel, 4, bt.Rows)
				keyRegs[0], keyRegs[1] = vm.Regs[5], vm.Regs[3]
				gb.AddBatch(keyRegs, &vm.Regs[0], bt.Rows, sel, vm.OutArena)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				gb.Reset(65536)
				for bi := range nBatches {
					bt := &batches[bi]
					if err := vm.EvalBatch(&prog, bt); err != nil {
						b.Fatal(err)
					}
					sel = vm.FilterInto(sel, 4, bt.Rows)
					keyRegs[0], keyRegs[1] = vm.Regs[5], vm.Regs[3]
					gb.AddBatch(keyRegs, &vm.Regs[0], bt.Rows, sel, vm.OutArena)
				}
				if gb.Len() == 0 {
					b.Fatal("unexpected 0 groups")
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/(float64(b.N)*float64(totalRows)), "ns/row")
			b.ReportMetric(float64(totalRows*b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}

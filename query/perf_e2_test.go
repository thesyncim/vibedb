package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestInlineAggAccMixedScaleAndOverflow(t *testing.T) {
	t.Run("mixed_scale_stays_inline", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var acc aggAcc
		for _, raw := range []string{"1.5", "2.25", "10", "-0.75"} {
			val := scalar{kind: kindNumber, num: []byte(raw), raw: []byte(raw)}
			if raw == "10" {
				val.isInt = true
				val.ival = 10
			}
			if err := acc.accumulateNumber(aggSum, val, &budget); err != nil {
				t.Fatal(err)
			}
		}
		if acc.num != nil {
			t.Fatalf("expected mixed-scale small decimals to stay inline, got num != nil")
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		sumCell, err := w.exactSumCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(sumCell.JSON()); got != "13" {
			t.Fatalf("sum = %s, want 13", got)
		}
		if iv, ok := sumCell.Int64(); !ok || iv != 13 {
			t.Fatalf("sumCell.Int64() = (%d, %v), want (13, true)", iv, ok)
		}
		avgCell, err := w.exactAverageCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(avgCell.JSON()); got != "3.25" {
			t.Fatalf("avg = %s, want 3.25", got)
		}
		if _, ok := avgCell.Int64(); ok {
			t.Fatalf("expected non-integer avg 3.25 to have Int64() == false")
		}
		if acc.num != nil {
			t.Fatalf("expected exact finite avg to stay inline, got num != nil")
		}
	})

	t.Run("exact_integer_avg_and_zero_sum_set_cellInteger", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var accAvg aggAcc
		for _, raw := range []string{"1.5", "2.5"} {
			if err := accAvg.accumulateNumber(aggAvg, scalar{kind: kindNumber, num: []byte(raw), raw: []byte(raw)}, &budget); err != nil {
				t.Fatal(err)
			}
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		avgCell, err := w.exactAverageCell(&accAvg)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(avgCell.JSON()); got != "2" {
			t.Fatalf("avg = %s, want 2", got)
		}
		if iv, ok := avgCell.Int64(); !ok || iv != 2 {
			t.Fatalf("avgCell.Int64() = (%d, %v), want (2, true)", iv, ok)
		}

		var accZero aggAcc
		for _, raw := range []string{"0.5", "-0.5"} {
			if err := accZero.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte(raw), raw: []byte(raw)}, &budget); err != nil {
				t.Fatal(err)
			}
		}
		zeroCell, err := w.exactSumCell(&accZero)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(zeroCell.JSON()); got != "0" {
			t.Fatalf("zero sum = %s, want 0", got)
		}
		if iv, ok := zeroCell.Int64(); !ok || iv != 0 {
			t.Fatalf("zeroCell.Int64() = (%d, %v), want (0, true)", iv, ok)
		}
	})

	t.Run("max_int64_scale_trailing_zero_no_overflow", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var acc aggAcc
		term := scalar{kind: kindNumber, num: []byte("5e9223372036854775807"), raw: []byte("5e9223372036854775807")}
		if err := acc.accumulateNumber(aggSum, term, &budget); err != nil {
			t.Fatal(err)
		}
		if err := acc.accumulateNumber(aggSum, term, &budget); err != nil {
			t.Fatal(err)
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		cell, err := w.exactSumCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(cell.JSON()); got != "1e9223372036854775808" {
			t.Fatalf("sum = %s, want 1e9223372036854775808", got)
		}
	})

	t.Run("isInt_without_num_bytes_after_fraction", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var acc aggAcc
		if err := acc.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("1.5"), raw: []byte("1.5")}, &budget); err != nil {
			t.Fatal(err)
		}
		if err := acc.accumulateNumber(aggSum, scalar{kind: kindNumber, isInt: true, ival: 10}, &budget); err != nil {
			t.Fatal(err)
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		cell, err := w.exactSumCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(cell.JSON()); got != "11.5" {
			t.Fatalf("sum = %s, want 11.5", got)
		}
	})

	t.Run("int64_overflow_promotes_cleanly", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var acc aggAcc
		maxVal := scalar{kind: kindNumber, num: []byte("9223372036854775807"), raw: []byte("9223372036854775807"), isInt: true, ival: math.MaxInt64}
		oneVal := scalar{kind: kindNumber, num: []byte("1"), raw: []byte("1"), isInt: true, ival: 1}
		if err := acc.accumulateNumber(aggSum, maxVal, &budget); err != nil {
			t.Fatal(err)
		}
		if acc.num != nil {
			t.Fatalf("expected first MaxInt64 to stay inline")
		}
		if err := acc.accumulateNumber(aggSum, oneVal, &budget); err != nil {
			t.Fatal(err)
		}
		if acc.num == nil {
			t.Fatalf("expected overflow to promote to numberAcc")
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		sumCell, err := w.exactSumCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		if got := string(sumCell.JSON()); got != "9223372036854775808" {
			t.Fatalf("sum = %s, want 9223372036854775808", got)
		}
	})

	t.Run("inline_repeating_avg_lt_0_1_trailing_zero", func(t *testing.T) {
		// 10.61 / 215 = 0.0493488372093023255813953488372093 (PR #353 case via inline path)
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var acc aggAcc
		first := scalar{kind: kindNumber, num: []byte("10.61"), raw: []byte("10.61")}
		zero := scalar{kind: kindNumber, num: []byte("0"), raw: []byte("0"), isInt: true, ival: 0}
		if err := acc.accumulateNumber(aggAvg, first, &budget); err != nil {
			t.Fatal(err)
		}
		for range 214 {
			if err := acc.accumulateNumber(aggAvg, zero, &budget); err != nil {
				t.Fatal(err)
			}
		}
		if acc.num != nil {
			t.Fatalf("expected inline accumulation")
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		avgCell, err := w.exactAverageCell(&acc)
		if err != nil {
			t.Fatal(err)
		}
		want := "0.0493488372093023255813953488372093"
		if got := string(avgCell.JSON()); got != want {
			t.Fatalf("avg = %s, want %s", got, want)
		}
	})

	t.Run("mergeAggs_all_combinations", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		cols := []planColumn{{agg: aggSum}}

		// inline + inline -> inline
		var a, b aggAcc
		_ = a.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("1.25"), raw: []byte("1.25")}, &budget)
		_ = b.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("2.5"), raw: []byte("2.5")}, &budget)
		if err := mergeAggs([]aggAcc{a}, []aggAcc{b}, cols, &budget); err != nil {
			t.Fatal(err)
		}
		dst := []aggAcc{a}
		if err := mergeAggs(dst, []aggAcc{b}, cols, &budget); err != nil {
			t.Fatal(err)
		}
		if dst[0].num != nil {
			t.Fatalf("expected inline+inline merge to stay inline")
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		cell, err := w.exactSumCell(&dst[0])
		if err != nil {
			t.Fatal(err)
		}
		if got := string(cell.JSON()); got != "3.75" {
			t.Fatalf("inline+inline sum = %s, want 3.75", got)
		}

		// inline + overflow -> big
		var bigAcc aggAcc
		_ = bigAcc.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("1e30"), raw: []byte("1e30")}, &budget)
		if err := mergeAggs(dst, []aggAcc{bigAcc}, cols, &budget); err != nil {
			t.Fatal(err)
		}
		cell, err = w.exactSumCell(&dst[0])
		if err != nil {
			t.Fatal(err)
		}
		if got := string(cell.JSON()); got != "1000000000000000000000000000003.75" {
			t.Fatalf("inline+big sum = %s, want 1000000000000000000000000000003.75", got)
		}
	})
}

func TestBinarySpillCodecRoundTripAndCorruption(t *testing.T) {
	t.Run("all_scalar_kinds_and_agg_modes", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)

		var accInline, accBig, accMin aggAcc
		_ = accInline.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("42.5"), raw: []byte("42.5")}, &budget)
		_ = accBig.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("999999999999999999999999999999"), raw: []byte("999999999999999999999999999999")}, &budget)
		_ = accMin.accumulateNumber(aggMin, scalar{kind: kindNumber, num: []byte("-17"), raw: []byte("-17"), isInt: true, ival: -17}, &budget)

		origGroup := fileGroup{
			key: "k1",
			scalars: []scalar{
				{kind: kindNull},
				{kind: kindBool, bval: true},
				{kind: kindBool, bval: false},
				{kind: kindNumber, num: []byte("123"), raw: []byte("123"), isInt: true, ival: 123},
				{kind: kindNumber, num: []byte("3.14"), raw: []byte("3.140")},
				{kind: kindString, sval: "hello", raw: []byte(`"hello"`)},
				{kind: kindContainer, raw: []byte(`[1,2,3]`)},
			},
			accs: []aggAcc{
				{count: 7},
				accInline,
				accBig,
				accMin,
			},
			first: 99,
			bytes: 512,
		}

		run := writeTestSpillGroup(t, origGroup)
		cols := []planColumn{
			{agg: aggCount},
			{agg: aggSum},
			{agg: aggSum},
			{agg: aggMin},
		}
		var decBudget aggregateBudget
		decBudget.begin(defaultAggregateBytes)
		cur, err := openGroupCursor(run, &decBudget, cols, len(origGroup.scalars))
		if err != nil {
			t.Fatal(err)
		}
		defer cur.file.Close()

		got := cur.group
		if got.key != origGroup.key || got.first != origGroup.first || got.bytes != origGroup.bytes {
			t.Fatalf("group metadata mismatch: got %+v", got)
		}
		if got.accs[0].count != 7 || got.accs[1].num != nil {
			t.Fatalf("expected inline agg to decode without allocating numberAcc")
		}
		var w Workspace
		w.aggregateBudget.begin(defaultAggregateBytes)
		c1, err := w.exactSumCell(&got.accs[1])
		if err != nil || string(c1.JSON()) != "42.5" {
			t.Fatalf("inline sum after spill = %s (%v), want 42.5", c1.JSON(), err)
		}
		c2, err := w.exactSumCell(&got.accs[2])
		if err != nil || string(c2.JSON()) != "999999999999999999999999999999" {
			t.Fatalf("big sum after spill = %s (%v)", c2.JSON(), err)
		}
		if got.accs[3].num != nil {
			t.Fatalf("expected inline int64 min extreme to decode without allocating numberAcc")
		}
		if c3 := got.accs[3].extremeCell(); string(c3.JSON()) != "-17" {
			t.Fatalf("min extreme after spill = %s, want -17", c3.JSON())
		}
	})

	t.Run("trailing_garbage_rejected", func(t *testing.T) {
		path := t.TempDir() + "/trailing"
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w := bufio.NewWriter(f)
		_, _ = w.Write(spillRowsMagic[:])
		buf := appendSpillRow(make([]byte, 4, 64), fileRow{})
		buf = append(buf, 0xff) // trailing byte
		_ = writeSpillFrame(w, buf)
		_ = w.Flush()
		info, _ := f.Stat()
		_ = f.Close()

		if _, err := openRowCursor(&plan{}, spillRun{path: path, size: info.Size()}); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("trailing garbage error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("absurd_frame_len_rejected_without_oom", func(t *testing.T) {
		path := t.TempDir() + "/absurd"
		var raw []byte
		raw = append(raw, spillRowsMagic[:]...)
		raw = binary.LittleEndian.AppendUint32(raw, 0x7fffffff)
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openRowCursor(&plan{}, spillRun{path: path, size: int64(len(raw))}); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("absurd frame len error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("mismatched_agg_mode_and_flags_rejected", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)

		// Inline mode for aggMin must fail closed (previously would nil-deref in mergeAggs).
		var inlineAcc aggAcc
		if err := inlineAcc.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("7"), raw: []byte("7"), isInt: true, ival: 7}, &budget); err != nil {
			t.Fatal(err)
		}
		run := writeTestSpillGroup(t, fileGroup{
			key:     "k",
			scalars: []scalar{{kind: kindString, sval: "k"}},
			accs:    []aggAcc{inlineAcc},
			bytes:   64,
		})
		if _, err := openGroupCursor(run, &budget, []planColumn{{agg: aggMin}}, 1); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("inline agg for aggMin error = %v, want ErrSpillCorrupt", err)
		}
		if _, err := openGroupCursor(run, &budget, []planColumn{{agg: aggCount}}, 1); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("inline agg for aggCount error = %v, want ErrSpillCorrupt", err)
		}

		// Negative group bytes must fail closed.
		negBytesRun := writeTestSpillGroup(t, fileGroup{
			key:     "k",
			scalars: []scalar{{kind: kindString, sval: "k"}},
			accs:    []aggAcc{{count: 1}},
			bytes:   -1,
		})
		if _, err := openGroupCursor(negBytesRun, &budget, []planColumn{{agg: aggCount}}, 1); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("negative group bytes error = %v, want ErrSpillCorrupt", err)
		}

		// sumBig without sumSet must fail closed.
		var badFlags []byte
		badFlags = binary.AppendVarint(badFlags, 0)
		badFlags = append(badFlags, spillAggModeNumber)
		badFlags = binary.AppendVarint(badFlags, 1)
		badFlags = append(badFlags, spillNumFlagSumIsBig)
		badFlags = appendSpillScalar(badFlags, scalar{})
		dec := spillDecoder{b: badFlags}
		if _, err := dec.readAgg(aggSum, &budget); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("sumBig without sumSet error = %v, want ErrSpillCorrupt", err)
		}

		// aggSum with numN > 0 and sumSet == false must fail closed.
		var missingSum []byte
		missingSum = binary.AppendVarint(missingSum, 0)
		missingSum = append(missingSum, spillAggModeNumber)
		missingSum = binary.AppendVarint(missingSum, 1)
		missingSum = append(missingSum, 0) // sumSet = false
		missingSum = appendSpillScalar(missingSum, scalar{})
		dec = spillDecoder{b: missingSum}
		if _, err := dec.readAgg(aggSum, &budget); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("missing sum for aggSum error = %v, want ErrSpillCorrupt", err)
		}

		// kindNumber with both RawIsNum and HasRaw set must fail closed.
		var badNumTag []byte
		badNumTag = append(badNumTag, byte(kindNumber)|spillScalarRawIsNum|spillScalarHasRaw)
		badNumTag = appendSpillBytes(badNumTag, []byte("1"))
		dec = spillDecoder{b: badNumTag}
		if _, err := dec.readScalar(); !errors.Is(err, ErrSpillCorrupt) {
			t.Fatalf("conflicting number flags error = %v, want ErrSpillCorrupt", err)
		}
	})

	t.Run("truncated_and_mutated_frames_never_panic", func(t *testing.T) {
		var budget aggregateBudget
		budget.begin(defaultAggregateBytes)
		var accInline, accBig, accMin aggAcc
		_ = accInline.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("12.5"), raw: []byte("12.5")}, &budget)
		_ = accBig.accumulateNumber(aggSum, scalar{kind: kindNumber, num: []byte("123456789012345678901234567890"), raw: []byte("123456789012345678901234567890")}, &budget)
		_ = accMin.accumulateNumber(aggMin, scalar{kind: kindNumber, num: []byte("5"), raw: []byte("5"), isInt: true, ival: 5}, &budget)

		rowFrame := appendSpillRow(nil, fileRow{
			values:  []scalar{{kind: kindString, sval: "abc"}, {kind: kindNumber, num: []byte("42"), raw: []byte("42"), isInt: true, ival: 42}},
			order:   []scalar{{kind: kindNumber, num: []byte("42"), raw: []byte("42"), isInt: true, ival: 42}},
			ordinal: 7,
		})
		for cut := 0; cut < len(rowFrame); cut++ {
			if _, err := decodeSpillRow(rowFrame[:cut], 2, 1); !errors.Is(err, ErrSpillCorrupt) {
				t.Fatalf("truncated row cut=%d error = %v, want ErrSpillCorrupt", cut, err)
			}
		}

		cols := []planColumn{{agg: aggSum}, {agg: aggSum}, {agg: aggMin}}
		var scratch []byte
		groupFrame := appendSpillGroup(nil, fileGroup{
			key:     "g1",
			scalars: []scalar{{kind: kindString, sval: "g1"}},
			accs:    []aggAcc{accInline, accBig, accMin},
			first:   1,
			bytes:   128,
		}, &scratch)
		for cut := 0; cut < len(groupFrame); cut++ {
			var b aggregateBudget
			b.begin(defaultAggregateBytes)
			if _, err := decodeSpillGroup(groupFrame[:cut], &b, cols, 1); !errors.Is(err, ErrSpillCorrupt) {
				t.Fatalf("truncated group cut=%d error = %v, want ErrSpillCorrupt", cut, err)
			}
		}
	})
}

func TestHoistedRegexPredicateBehavior(t *testing.T) {
	seg := &store.Segment{}
	for _, doc := range []string{
		`{"id":1,"name":"Alice_01"}`,
		`{"id":2,"name":"alice_02"}`,
		`{"id":3,"name":"bob_03"}`,
		`{"id":4,"name":12345}`,
		`{"id":5}`,
	} {
		if _, err := seg.Append([]byte(doc)); err != nil {
			t.Fatal(err)
		}
	}

	res, err := Select(Path("id")).Where(Regex("name", `^Alice_[0-9]+$`)).Run(FromSegment(seg))
	if err != nil {
		t.Fatal(err)
	}
	if res.RowCount != 1 {
		t.Fatalf("Regex RowCount = %d, want 1", res.RowCount)
	}

	resI, err := Select(Path("id")).Where(IRegex("name", `^alice_[0-9]+$`)).Run(FromSegment(seg))
	if err != nil {
		t.Fatal(err)
	}
	if resI.RowCount != 2 {
		t.Fatalf("IRegex RowCount = %d, want 2", resI.RowCount)
	}

	if _, err := Select(Path("id")).Where(Regex("name", `[unclosed`)).Run(FromSegment(seg)); !errors.Is(err, ErrInvalidPattern) {
		t.Fatalf("invalid regex error = %v, want ErrInvalidPattern", err)
	}
}

package query

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestCompressedLikeZeroUnsafe(t *testing.T) {
	for _, f := range []string{"compressed_like.go", "compressed_like_scan.go"} {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), `"unsafe"`) {
			t.Fatalf("%s must not import unsafe", f)
		}
	}
}

func TestCompressedLikeExhaustiveParity(t *testing.T) {
	rows := [][]byte{
		[]byte(""),
		[]byte("alpha"),
		[]byte("beta_value"),
		[]byte("gamma%percent"),
		[]byte(`delta\slash`),
		[]byte("prefix_record_suffix"),
		[]byte("PREFIX_RECORD_SUFFIX"),
		[]byte("service=auth level=ERROR msg=token expired"),
		[]byte("service=billing level=INFO msg=settled invoice"),
		[]byte("café_latte"),
		[]byte("CAFÉ_LATTE"),
		[]byte("kelvin_\u212aey"),  // Kelvin sign folds to 'k'
		[]byte("long_\u017fuffix"), // long s folds to 's'
		[]byte("日本語テスト"),
		nil, // SQL NULL row (via nulls slice)
		[]byte("literal_\xff_byte"),
	}
	nulls := make([]uint8, len(rows))
	nulls[14] = 1

	var col CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&col, rows, nulls); err != nil {
		t.Fatal(err)
	}
	idx, err := BuildCompressedLikeBlockIndex(&col)
	if err != nil {
		t.Fatal(err)
	}

	patterns := []string{
		"",
		"%",
		"%%%",
		"alpha",
		"ALPHA",
		"prefix%",
		"PREFIX%",
		"%suffix",
		"%SUFFIX",
		"%record%",
		"%RECORD%",
		"%ERROR%",
		"%error%",
		`%\_%`,
		`%\%percent`,
		`%\\%`,
		"a____",
		"%café%",
		"%CAFÉ%",
		"%key%",
		"%suffix%",
		"%本語%",
		`trailing\`,
		`%trailing\`,
		"%nonexistent%",
		"%literal_\xff_byte%",
	}

	var sc CompressedLikeScratch
	var decBuf []byte
	for _, insensitive := range []bool{false, true} {
		for _, pat := range patterns {
			compiled, err := CompileFSSTLike(&col, pat, insensitive)
			if err != nil {
				t.Fatalf("compile(%q, %v): %v", pat, insensitive, err)
			}
			var want []uint32
			for r := range col.RowCount() {
				dec, isNull, err := col.DecodeRowInto(decBuf, r)
				if err != nil {
					t.Fatal(err)
				}
				decBuf = dec
				if isNull {
					continue
				}
				if likeMatch(pat, string(dec), insensitive) {
					want = append(want, uint32(r))
				}
			}

			for _, useIdx := range []*CompressedLikeBlockIndex{idx, nil} {
				got, err := compiled.ScanIndicesInto(&col, useIdx, &sc)
				if err != nil {
					t.Fatalf("scan(%q, %v, idx=%v): %v", pat, insensitive, useIdx != nil, err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("mismatch pat=%q ilike=%v idx=%v: got=%v want=%v",
						pat, insensitive, useIdx != nil, got, want)
				}
				cnt, err := compiled.Count(&col, useIdx, &sc)
				if err != nil {
					t.Fatalf("count(%q, %v, idx=%v): %v", pat, insensitive, useIdx != nil, err)
				}
				if cnt != uint64(len(want)) {
					t.Fatalf("count mismatch pat=%q ilike=%v idx=%v: got=%d want=%d",
						pat, insensitive, useIdx != nil, cnt, len(want))
				}
			}
		}
	}
}

func TestCompressedLikeFailClosedValidation(t *testing.T) {
	var col CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&col, [][]byte{[]byte("hello world"), []byte("goodbye world")}, nil); err != nil {
		t.Fatal(err)
	}
	// Truncated escape byte at end of row.
	bad := col
	bad.Data = append(append([]byte(nil), col.Data...), cdeFSSTEscapeCode)
	bad.Offsets = []uint32{0, col.Offsets[1], uint32(len(bad.Data))}
	if _, err := BuildCompressedLikeBlockIndex(&bad); err == nil {
		t.Fatal("expected error for truncated escape in block index build")
	}
	comp, err := CompileFSSTLike(&bad, "%nomatch%", false)
	if err != nil {
		t.Fatal(err)
	}
	var sc CompressedLikeScratch
	if _, err := comp.Count(&bad, nil, &sc); err == nil {
		t.Fatal("expected error for truncated escape in compressed scan")
	}

	// Out-of-bounds offset.
	badOff := col
	badOff.Offsets = []uint32{0, 999999, uint32(len(col.Data))}
	if _, err := BuildCompressedLikeBlockIndex(&badOff); err == nil {
		t.Fatal("expected error for corrupt offset")
	}
	if _, err := comp.Count(&badOff, nil, &sc); err == nil {
		t.Fatal("expected error for corrupt offset in scan")
	}

	// Invalid rowCount mismatch between index and column.
	idx, err := BuildCompressedLikeBlockIndex(&col)
	if err != nil {
		t.Fatal(err)
	}
	idx.rowCount++
	if _, err := comp.Count(&col, idx, &sc); err == nil {
		t.Fatal("expected error for block index rowCount mismatch")
	}
}

func makeCompressedLikeDataset(rows int) ([][]byte, *CDEFSSTColumn, *CompressedLikeBlockIndex) {
	data := make([][]byte, rows)
	for i := range rows {
		if i == 1234 || i == 9876 {
			data[i] = []byte(fmt.Sprintf("tenant=042 region=eu-west-1 entity=account-%06d status=CRITICAL-FAULT-Z9 payload=timeout-after-30s", i))
			continue
		}
		data[i] = []byte(fmt.Sprintf("tenant=%03d region=us-east-1 entity=session-%06d status=OK-HEARTBEAT payload=processed-bytes-%d", i%100, i, (i*37)%1000))
	}
	var col CDEFSSTColumn
	if err := EncodeCDEFSSTColumnInto(&col, data, nil); err != nil {
		panic(err)
	}
	idx, err := BuildCompressedLikeBlockIndex(&col)
	if err != nil {
		panic(err)
	}
	return data, &col, idx
}

func TestCompressedLikeBlockSkipAndZeroAlloc(t *testing.T) {
	_, col, idx := makeCompressedLikeDataset(16384)
	comp, err := CompileFSSTLike(col, "%CRITICAL-FAULT-Z9%", false)
	if err != nil {
		t.Fatal(err)
	}
	var sc CompressedLikeScratch
	cnt, err := comp.Count(col, idx, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if cnt != 2 {
		t.Fatalf("got count=%d want 2", cnt)
	}
	totalBlocks := sc.BlocksScanned + sc.BlocksSkipped
	skipPct := float64(sc.BlocksSkipped) * 100 / float64(totalBlocks)
	if skipPct < 98.0 {
		t.Fatalf("expected >=98%% block skip rate, got %.2f%% (%d/%d)", skipPct, sc.BlocksSkipped, totalBlocks)
	}
	if sc.RowsDecompressed != 0 {
		t.Fatalf("expected 0 decompressed rows, got %d", sc.RowsDecompressed)
	}

	// Zero-alloc warm gates across fast paths and general fallback.
	for _, tc := range []struct {
		pat   string
		ilike bool
	}{
		{"%CRITICAL-FAULT-Z9%", false},
		{"%critical-fault-z9%", true},
		{"tenant=042%", false},
		{"%timeout-after-30s", false},
		{"tenant=042%CRITICAL-FAULT-Z9%30s", false},
	} {
		c, err := CompileFSSTLike(col, tc.pat, tc.ilike)
		if err != nil {
			t.Fatal(err)
		}
		// Warm up reusable scratch buffers.
		if _, err := c.ScanIndicesInto(col, idx, &sc); err != nil {
			t.Fatal(err)
		}
		allocs := alloctest.PerRun(50, func() {
			_, _ = c.ScanIndicesInto(col, idx, &sc)
		})
		if allocs != 0 {
			t.Fatalf("pat=%q ilike=%v warm allocs=%.2f, want 0.00", tc.pat, tc.ilike, allocs)
		}
	}
}

func TestCompressedLikeSuffixEscapedFFRun(t *testing.T) {
	// Exercise matchRowSuffix directly with both odd (escaped literal 'Z') and
	// even (symbol 'Z') runs of escaped 0xFF bytes so the O(n) paired-escape
	// fast path is verified without UTF-8 replacement in likeToken.
	var col CDEFSSTColumn
	col.SymCount = 1
	col.SymLen[0] = 1
	col.SymBytes[0][0] = 'Z'

	const ffCount = 1024
	oddEnc := make([]byte, 0, ffCount*2+2)
	for range ffCount {
		oddEnc = append(oddEnc, cdeFSSTEscapeCode, cdeFSSTEscapeCode)
	}
	oddEnc = append(oddEnc, cdeFSSTEscapeCode, 'Z')

	evenEnc := make([]byte, 0, ffCount*2+1)
	for range ffCount {
		evenEnc = append(evenEnc, cdeFSSTEscapeCode, cdeFSSTEscapeCode)
	}
	evenEnc = append(evenEnc, 0) // symbol 0 == 'Z'

	wantSuffix := make([]byte, 17)
	for i := range 16 {
		wantSuffix[i] = cdeFSSTEscapeCode
	}
	wantSuffix[16] = 'Z'
	badSuffix := append(append([]byte(nil), wantSuffix[:16]...), 'Y')

	comp := &CompiledFSSTLike{kind: likeKindSuffix, needle: wantSuffix}
	for name, enc := range map[string][]byte{"odd": oddEnc, "even": evenEnc} {
		ok, err := comp.matchRowSuffix(&col, enc)
		if err != nil || !ok {
			t.Fatalf("%s matchRowSuffix got=(%v,%v) want=(true,nil)", name, ok, err)
		}
	}
	compBad := &CompiledFSSTLike{kind: likeKindSuffix, needle: badSuffix}
	for name, enc := range map[string][]byte{"odd": oddEnc, "even": evenEnc} {
		ok, err := compBad.matchRowSuffix(&col, enc)
		if err != nil || ok {
			t.Fatalf("%s bad matchRowSuffix got=(%v,%v) want=(false,nil)", name, ok, err)
		}
	}
}

var compressedLikeSink uint64

func BenchmarkCompressedLikeVsDecompress(b *testing.B) {
	_, col, idx := makeCompressedLikeDataset(16384)
	var sc CompressedLikeScratch
	var decBuf []byte

	const containsPat = "%CRITICAL-FAULT-Z9%"
	const prefixPat = "tenant=042 region=eu-west-1%"
	const suffixPat = "%timeout-after-30s"

	compContains, _ := CompileFSSTLike(col, containsPat, false)
	compContainsI, _ := CompileFSSTLike(col, "%critical-fault-z9%", true)
	compPrefix, _ := CompileFSSTLike(col, prefixPat, false)
	compSuffix, _ := CompileFSSTLike(col, suffixPat, false)

	b.Run("DecompressAndMatch_Contains", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var cnt uint64
			for r := range col.RowCount() {
				dec, isNull, _ := col.DecodeRowInto(decBuf, r)
				decBuf = dec
				if !isNull && likeMatchBytes(containsPat, dec, false) {
					cnt++
				}
			}
			compressedLikeSink = cnt
		}
	})
	b.Run("FSSTCompressed_Contains_WithBlockIndex", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := compContains.Count(col, idx, &sc)
			compressedLikeSink = cnt
		}
	})
	b.Run("FSSTCompressed_Contains_NoBlockIndex", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := compContains.Count(col, nil, &sc)
			compressedLikeSink = cnt
		}
	})
	b.Run("FSSTCompressed_Prefix_WithBlockIndex", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := compPrefix.Count(col, idx, &sc)
			compressedLikeSink = cnt
		}
	})
	b.Run("FSSTCompressed_Suffix_WithBlockIndex", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := compSuffix.Count(col, idx, &sc)
			compressedLikeSink = cnt
		}
	})
	b.Run("FSSTCompressed_ILIKE_Contains_WithBlockIndex", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			cnt, _ := compContainsI.Count(col, idx, &sc)
			compressedLikeSink = cnt
		}
	})
}

package pgwire

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestCopyExportFastParity(t *testing.T) {
	cells := []struct {
		name string
		kind copyBinaryKind
		cell query.Cell
	}{
		{"null", copyBinInt8, query.NullCell()},
		{"int2", copyBinInt2, query.Int64Cell(-12)},
		{"int4", copyBinInt4, query.Int64Cell(123456)},
		{"int8", copyBinInt8, query.Int64Cell(-9876543210)},
		{"float8", copyBinFloat8, query.FloatSpellingCell(3.141592653589793, []byte("3.141592653589793"))},
		{"bool_true", copyBinBool, query.BoolCell(true)},
		{"bool_false", copyBinBool, query.BoolCell(false)},
		{"text_plain", copyBinText, query.QuotedStringCell([]byte(`"plain_label"`))},
		{"text_escape", copyBinText, query.QuotedStringCell([]byte(`"a\tb\nc\"d\\e,f"`))},
		{"text_ctrl", copyBinText, query.QuotedStringCell([]byte(`"x\by\fz\u000b_end"`))},
		{"timestamptz", copyBinTimestamptz, query.QuotedStringCell([]byte(`"2026-01-15T12:34:56Z"`))},
		{"timestamp", copyBinTimestamp, query.QuotedStringCell([]byte(`"2026-01-15 12:34:56"`))},
	}

	cmds := []struct {
		name string
		cmd  copyCommand
	}{
		{"text_default", copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}},
		{"text_custom_delim", copyCommand{format: copyFormatText, delimiter: '|', nullStr: `\N`}},
		{"csv_default", copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}},
		{"csv_diff_esc", copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '\\', nullStr: ""}},
		{"csv_adversarial_null_0", copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: "0"}},
		{"csv_adversarial_delim_5", copyCommand{format: copyFormatCSV, delimiter: '5', quote: '"', escape: '"', nullStr: ""}},
		{"csv_adversarial_quote_t", copyCommand{format: copyFormatCSV, delimiter: ',', quote: 't', escape: 't', nullStr: ""}},
	}

	var fastDst, slowDst, scratch1, scratch2 []byte
	for _, cc := range cmds {
		safe := computeCopyExportSafeOptions(&cc.cmd)
		for _, tc := range cells {
			fastDst, scratch1 = appendCopyCellExportFast(fastDst[:0], scratch1[:0], tc.cell, tc.kind, &cc.cmd, safe)
			slowDst, scratch2 = appendCopyCellTyped(slowDst[:0], scratch2[:0], tc.cell, tc.kind, &cc.cmd)
			if !bytes.Equal(fastDst, slowDst) {
				t.Fatalf("%s/%s mismatch: fast=%q slow=%q", cc.name, tc.name, fastDst, slowDst)
			}
		}
	}

	for _, tc := range cells {
		var err1, err2 error
		fastDst, scratch1, err1 = appendCopyBinaryCellFast(fastDst[:0], scratch1[:0], tc.cell, tc.kind)
		slowDst, scratch2, err2 = appendCopyBinaryCell(slowDst[:0], scratch2[:0], tc.cell, tc.kind)
		if (err1 != nil) != (err2 != nil) || !bytes.Equal(fastDst, slowDst) {
			t.Fatalf("binary/%s mismatch: fast=(%q,%v) slow=(%q,%v)", tc.name, fastDst, err1, slowDst, err2)
		}
	}
}

func TestCopyExportFastZeroAllocsWarm(t *testing.T) {
	cmdText := copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
	safeText := computeCopyExportSafeOptions(&cmdText)
	cmdCSV := copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}
	safeCSV := computeCopyExportSafeOptions(&cmdCSV)

	intCell := query.Int64Cell(123456789)
	boolCell := query.BoolCell(true)
	tsCell := query.QuotedStringCell([]byte(`"2026-01-15T12:34:56Z"`))

	dst := make([]byte, 0, 256)
	scratch := make([]byte, 0, 128)

	if a := testing.AllocsPerRun(500, func() {
		dst, scratch = appendCopyCellExportFast(dst[:0], scratch[:0], intCell, copyBinInt8, &cmdText, safeText)
		dst, scratch = appendCopyCellExportFast(dst, scratch, boolCell, copyBinBool, &cmdCSV, safeCSV)
		dst, scratch = appendCopyCellExportFast(dst, scratch, tsCell, copyBinTimestamptz, &cmdText, safeText)
	}); a != 0 {
		t.Fatalf("text/csv fast export warm allocs=%.2f, want 0", a)
	}

	if a := testing.AllocsPerRun(500, func() {
		var err error
		dst, scratch, err = appendCopyBinaryCellFast(dst[:0], scratch[:0], intCell, copyBinInt8)
		if err != nil {
			t.Fatal(err)
		}
		dst, scratch, err = appendCopyBinaryCellFast(dst, scratch, boolCell, copyBinBool)
		if err != nil {
			t.Fatal(err)
		}
		dst, scratch, err = appendCopyBinaryCellFast(dst, scratch, tsCell, copyBinTimestamptz)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("binary fast export warm allocs=%.2f, want 0", a)
	}
}

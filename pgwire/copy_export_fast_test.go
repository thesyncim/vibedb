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
		{"timestamptz_frac", copyBinTimestamptz, query.QuotedStringCell([]byte(`"2026-01-15T12:34:56.123456Z"`))},
		{"timestamp", copyBinTimestamp, query.QuotedStringCell([]byte(`"2026-01-15 12:34:56"`))},
		{"timestamp_frac", copyBinTimestamp, query.QuotedStringCell([]byte(`"2026-01-15 12:34:56.123456"`))},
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
		{"csv_adversarial_delim_dot", copyCommand{format: copyFormatCSV, delimiter: '.', quote: '"', escape: '"', nullStr: ""}},
		{"csv_adversarial_quote_dot", copyCommand{format: copyFormatCSV, delimiter: ',', quote: '.', escape: '"', nullStr: ""}},
		{"text_adversarial_delim_dot", copyCommand{format: copyFormatText, delimiter: '.', nullStr: `\N`}},
	}

	var fastDst, slowDst, scratch1, scratch2 []byte
	for _, cc := range cmds {
		safe := cc.cmd.exportSafeOptions()
		if (cc.cmd.delimiter == '.' || cc.cmd.quote == '.' || cc.cmd.escape == '.') && safe.tsSafe {
			t.Fatalf("%s: tsSafe must be false when delimiter/quote/escape is '.'", cc.name)
		}
		for _, tc := range cells {
			fastDst, scratch1 = appendCopyCellExportFast(fastDst[:0], scratch1[:0], tc.cell, tc.kind, &cc.cmd, safe)
			slowDst, scratch2 = appendCopyCellTyped(slowDst[:0], scratch2[:0], tc.cell, tc.kind, &cc.cmd)
			if !bytes.Equal(fastDst, slowDst) {
				t.Fatalf("%s/%s mismatch: fast=%q slow=%q", cc.name, tc.name, fastDst, slowDst)
			}
		}
	}

	for _, tc := range cells {
		var err error
		fastDst, scratch1, err = appendCopyBinaryCell(fastDst[:0], scratch1[:0], tc.cell, tc.kind)
		if err != nil {
			t.Fatalf("binary/%s unexpected error: %v", tc.name, err)
		}
	}
}

func TestCopyExportFastZeroAllocsWarm(t *testing.T) {
	cmdText := copyCommand{format: copyFormatText, delimiter: '\t', nullStr: `\N`}
	safeText := cmdText.exportSafeOptions()
	cmdCSV := copyCommand{format: copyFormatCSV, delimiter: ',', quote: '"', escape: '"', nullStr: ""}
	safeCSV := cmdCSV.exportSafeOptions()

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
		dst, scratch, err = appendCopyBinaryCell(dst[:0], scratch[:0], intCell, copyBinInt8)
		if err != nil {
			t.Fatal(err)
		}
		dst, scratch, err = appendCopyBinaryCell(dst, scratch, boolCell, copyBinBool)
		if err != nil {
			t.Fatal(err)
		}
		dst, scratch, err = appendCopyBinaryCell(dst, scratch, tsCell, copyBinTimestamptz)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("binary fast export warm allocs=%.2f, want 0", a)
	}
}

func TestCopyShortFieldEscapingParity(t *testing.T) {
	textCases := []struct {
		in    string
		delim byte
		want  string
	}{
		{"", '\t', ""},
		{"a", '\t', "a"},
		{"abcdefg", '\t', "abcdefg"},
		{"abcdefgh", '\t', "abcdefgh"},
		{"\t", '\t', `\t`},
		{"a\tb\nc", '\t', `a\tb\nc`},
		{"hello\tworld", '\t', `hello\tworld`},
		{"hello\tworld\nend", '\t', `hello\tworld\nend`},
		{"a|b|c", '|', `a\|b\|c`},
		{"0123456789abcdef|x\\y\tz", '|', `0123456789abcdef\|x\\y\tz`},
		{"\b\f\n\r\t\v\\", '\t', `\b\f\n\r\t\v\\`},
	}
	var dst []byte
	for _, tc := range textCases {
		dst = appendCopyTextFieldSWAR(dst[:0], []byte(tc.in), tc.delim)
		if string(dst) != tc.want {
			t.Fatalf("text(%q, delim=%q) = %q, want %q", tc.in, tc.delim, dst, tc.want)
		}
	}

	csvCases := []struct {
		in        string
		delim     byte
		quote     byte
		esc       byte
		nullStr   string
		checkNull bool
		want      string
	}{
		{"", ',', '"', '"', "", true, `""`},
		{"", ',', '"', '"', "", false, ""},
		{"a", ',', '"', '"', "", true, "a"},
		{"abcdefg", ',', '"', '"', "", true, "abcdefg"},
		{`\N`, ',', '"', '"', `\N`, true, `"\N"`},
		{`\N`, ',', '"', '"', `\N`, false, `\N`},
		{`a,"b`, ',', '"', '"', "", true, `"a,""b"`},
		{`gamma, "inc"`, ',', '"', '"', "", true, `"gamma, ""inc"""`},
		{`a\b"c`, ',', '"', '\\', "", true, `"a\\b\"c"`},
		{`0123456789, "quoted" tail "end"`, ',', '"', '"', "", true, `"0123456789, ""quoted"" tail ""end"""`},
		{`0123456789, \esc "q"`, ',', '"', '\\', "", true, `"0123456789, \\esc \"q\""`},
	}
	for _, tc := range csvCases {
		dst = appendCopyCSVFieldSWAR(dst[:0], []byte(tc.in), tc.delim, tc.quote, tc.esc, tc.nullStr, tc.checkNull)
		if string(dst) != tc.want {
			t.Fatalf("csv(%q) = %q, want %q", tc.in, dst, tc.want)
		}
	}

	if a := testing.AllocsPerRun(500, func() {
		dst = appendCopyTextFieldSWAR(dst[:0], []byte("hello\tworld"), '\t')
		dst = appendCopyCSVFieldSWAR(dst[:0], []byte(`gamma, "inc"`), ',', '"', '"', "", true)
	}); a != 0 {
		t.Fatalf("short field COPY warm allocs=%.2f, want 0", a)
	}
}

package query

import (
	"bytes"
	"strings"
	"testing"
)

// appendJSONStringRef mirrors the previous byte-by-byte implementation for parity and benchmarking.
func appendJSONStringRef(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"':
			dst = append(dst, '\\', '"')
		case c == '\\':
			dst = append(dst, '\\', '\\')
		case c == '\n':
			dst = append(dst, '\\', 'n')
		case c == '\r':
			dst = append(dst, '\\', 'r')
		case c == '\t':
			dst = append(dst, '\\', 't')
		case c < 0x20:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		default:
			dst = append(dst, c)
		}
	}
	return append(dst, '"')
}

func TestAppendJSONStringParity(t *testing.T) {
	var allCtrl strings.Builder
	for c := range 0x20 {
		allCtrl.WriteByte(byte(c))
	}
	allCtrl.WriteString(`"\` + "\n\r\t")

	cases := []struct {
		name string
		s    string
	}{
		{"empty", ""},
		{"single_clean", "a"},
		{"clean_ascii", "hello world 0123456789 abcdefghijklmnopqrstuvwxyz"},
		{"clean_long", strings.Repeat("telemetry_metric_value_ok:", 64)},
		{"utf8", "café 日本語 🚀 naïve"},
		{"quotes_and_backslash", `"a\b"\\c""`},
		{"whitespace_escapes", "line1\nline2\r\n\tindented"},
		{"leading_escape", "\nrest is clean"},
		{"trailing_escape", "clean prefix\t"},
		{"adjacent_escapes", "\"\"\\\\\n\r\t\x00\x1f"},
		{"all_control_bytes", allCtrl.String()},
		{"high_bytes", string([]byte{0x20, 0x7e, 0x7f, 0x80, 0xfe, 0xff})},
	}
	for c := range 0x20 {
		cases = append(cases, struct {
			name string
			s    string
		}{
			name: "ctrl_" + string("0123456789abcdef"[c>>4]) + string("0123456789abcdef"[c&0xf]),
			s:    "x" + string(byte(c)) + "y",
		})
	}

	var got, want []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got = appendJSONString(append(got[:0], "pfx:"...), tc.s)
			want = appendJSONStringRef(append(want[:0], "pfx:"...), tc.s)
			if !bytes.Equal(got, want) {
				t.Fatalf("mismatch for %q:\n got=%q\nwant=%q", tc.s, got, want)
			}
		})
	}
}

func BenchmarkAppendJSONString(b *testing.B) {
	cases := []struct {
		name string
		s    string
	}{
		{"clean_short", "us-east-1"},
		{"clean_64", "telemetry.service.request_duration_ms.quantile_99_region_us_east"},
		{"clean_1k", strings.Repeat("clean_ascii_payload_0123456789_ok_", 32)},
		{"utf8_clean", strings.Repeat("café_日本語_", 16)},
		{"mixed_escapes", strings.Repeat("key=\"val\"\tline\n", 16)},
	}
	var dst [4096]byte
	for _, tc := range cases {
		b.Run(tc.name+"/Span", func(b *testing.B) {
			buf := dst[:0]
			b.SetBytes(int64(len(tc.s)))
			b.ReportAllocs()
			for range b.N {
				buf = appendJSONString(buf[:0], tc.s)
			}
			if len(buf) == 0 {
				b.Fatal("empty")
			}
		})
		b.Run(tc.name+"/ByteByByteRef", func(b *testing.B) {
			buf := dst[:0]
			b.SetBytes(int64(len(tc.s)))
			b.ReportAllocs()
			for range b.N {
				buf = appendJSONStringRef(buf[:0], tc.s)
			}
			if len(buf) == 0 {
				b.Fatal("empty")
			}
		})
	}
}

package tracing

import (
	"bytes"
	"testing"
)

func TestParseTraceparentConformance(t *testing.T) {
	validCases := []struct {
		name      string
		input     string
		wantTrace string
		wantSpan  string
		wantFlags TraceFlags
		sampled   bool
	}{
		{
			name:      "v00_sampled",
			input:     "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			wantTrace: "4bf92f3577b34da6a3ce929d0e0e4736",
			wantSpan:  "00f067aa0ba902b7",
			wantFlags: 0x01,
			sampled:   true,
		},
		{
			name:      "v00_unsampled",
			input:     "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00",
			wantTrace: "4bf92f3577b34da6a3ce929d0e0e4736",
			wantSpan:  "00f067aa0ba902b7",
			wantFlags: 0x00,
			sampled:   false,
		},
		{
			name:      "v00_reserved_flags_preserved",
			input:     "00-0123456789abcdef0123456789abcdef-fedcba9876543210-fe",
			wantTrace: "0123456789abcdef0123456789abcdef",
			wantSpan:  "fedcba9876543210",
			wantFlags: 0xfe,
			sampled:   false,
		},
		{
			name:      "v01_exact_55",
			input:     "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			wantTrace: "4bf92f3577b34da6a3ce929d0e0e4736",
			wantSpan:  "00f067aa0ba902b7",
			wantFlags: 0x01,
			sampled:   true,
		},
		{
			name:      "v01_trailing_fields",
			input:     "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra-field",
			wantTrace: "4bf92f3577b34da6a3ce929d0e0e4736",
			wantSpan:  "00f067aa0ba902b7",
			wantFlags: 0x01,
			sampled:   true,
		},
		{
			name:      "vfe_trailing_fields",
			input:     "fe-00000000000000000000000000000001-0000000000000001-03-abc",
			wantTrace: "00000000000000000000000000000001",
			wantSpan:  "0000000000000001",
			wantFlags: 0x03,
			sampled:   true,
		},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			sc, ok := ParseTraceparent(tc.input)
			if !ok {
				t.Fatalf("ParseTraceparent(%q) = false, want true", tc.input)
			}
			if !sc.IsValid() {
				t.Fatalf("parsed SpanContext is invalid")
			}
			if !sc.Remote {
				t.Fatalf("parsed SpanContext.Remote = false, want true")
			}
			if got := sc.TraceID.String(); got != tc.wantTrace {
				t.Fatalf("TraceID = %q, want %q", got, tc.wantTrace)
			}
			if got := sc.SpanID.String(); got != tc.wantSpan {
				t.Fatalf("SpanID = %q, want %q", got, tc.wantSpan)
			}
			if sc.Flags != tc.wantFlags {
				t.Fatalf("Flags = %#x, want %#x", sc.Flags, tc.wantFlags)
			}
			if sc.IsSampled() != tc.sampled {
				t.Fatalf("IsSampled() = %v, want %v", sc.IsSampled(), tc.sampled)
			}

			// Canonical round-trip via AppendTraceparent.
			buf := make([]byte, 0, TraceparentLen)
			buf = AppendTraceparent(buf, sc)
			if len(buf) != TraceparentLen {
				t.Fatalf("AppendTraceparent len = %d, want %d", len(buf), TraceparentLen)
			}
			sc2, ok := ParseTraceparent(string(buf))
			if !ok || sc2 != sc {
				t.Fatalf("round-trip mismatch: got (%+v, %v), want (%+v, true)", sc2, ok, sc)
			}
		})
	}

	invalidCases := []struct {
		name  string
		input string
	}{
		{"empty", ""},
		{"too_short", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0"},
		{"version_ff", "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"all_zero_trace_id", "00-00000000000000000000000000000000-00f067aa0ba902b7-01"},
		{"all_zero_span_id", "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"},
		{"uppercase_version", "0A-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"uppercase_trace_id", "00-4BF92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"uppercase_span_id", "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067aa0ba902b7-01"},
		{"uppercase_flags", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0A"},
		{"v00_trailing_fields", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"},
		{"v00_trailing_space", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 "},
		{"leading_space", " 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"bad_delim_1", "00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
		{"bad_delim_2", "00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7-01"},
		{"bad_delim_3", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7_01"},
		{"non_hex_trace", "00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01"},
		{"non_hex_span", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902bz-01"},
		{"non_hex_flags", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0g"},
		{"v01_missing_trailing_dash", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01extra"},
		{"v01_bare_trailing_dash", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-"},
		{"v01_trailing_space", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra "},
		{"v01_control_char_trailing", "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-foo\r\n"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if sc, ok := ParseTraceparent(tc.input); ok {
				t.Fatalf("ParseTraceparent(%q) = (%+v, true), want false", tc.input, sc)
			}
		})
	}
}

func TestBinarySpanContextRoundTrip(t *testing.T) {
	sc := SpanContext{
		TraceID: TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:  SpanID{0xa1, 0xb2, 0xc3, 0xd4, 0xe5, 0xf6, 0x07, 0x08},
		Flags:   FlagSampled,
		Remote:  true,
	}

	buf := make([]byte, 0, BinarySpanContextLen)
	buf = AppendBinary(buf, sc)
	if len(buf) != BinarySpanContextLen {
		t.Fatalf("AppendBinary len = %d, want %d", len(buf), BinarySpanContextLen)
	}
	if !bytes.Equal(buf[:16], sc.TraceID[:]) || !bytes.Equal(buf[16:24], sc.SpanID[:]) || buf[24] != byte(sc.Flags) {
		t.Fatalf("binary layout mismatch: %x", buf)
	}

	decoded, ok := DecodeBinary(buf)
	if !ok {
		t.Fatalf("DecodeBinary returned false")
	}
	if decoded != sc {
		t.Fatalf("DecodeBinary = %+v, want %+v", decoded, sc)
	}

	// Invalid lengths.
	if _, ok := DecodeBinary(nil); ok {
		t.Fatalf("DecodeBinary(nil) succeeded")
	}
	if _, ok := DecodeBinary(buf[:24]); ok {
		t.Fatalf("DecodeBinary(24 bytes) succeeded")
	}
	if _, ok := DecodeBinary(append(buf, 0)); ok {
		t.Fatalf("DecodeBinary(26 bytes) succeeded")
	}

	// All-zero TraceID or SpanID.
	zeroTrace := make([]byte, BinarySpanContextLen)
	copy(zeroTrace[16:24], sc.SpanID[:])
	if _, ok := DecodeBinary(zeroTrace); ok {
		t.Fatalf("DecodeBinary accepted all-zero TraceID")
	}
	zeroSpan := make([]byte, BinarySpanContextLen)
	copy(zeroSpan[0:16], sc.TraceID[:])
	if _, ok := DecodeBinary(zeroSpan); ok {
		t.Fatalf("DecodeBinary accepted all-zero SpanID")
	}
}

func TestTraceparentAndBinaryZeroAllocs(t *testing.T) {
	sc := SpanContext{
		TraceID: TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:  SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		Flags:   FlagSampled,
	}
	const tpStr = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"

	tpBuf := make([]byte, 0, TraceparentLen)
	if allocs := testing.AllocsPerRun(1000, func() {
		tpBuf = AppendTraceparent(tpBuf[:0], sc)
	}); allocs != 0 {
		t.Fatalf("AppendTraceparent allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(1000, func() {
		parsed, ok := ParseTraceparent(tpStr)
		if !ok || !parsed.IsValid() {
			t.Fatal("unexpected parse failure")
		}
	}); allocs != 0 {
		t.Fatalf("ParseTraceparent allocs = %v, want 0", allocs)
	}

	binBuf := make([]byte, 0, BinarySpanContextLen)
	if allocs := testing.AllocsPerRun(1000, func() {
		binBuf = AppendBinary(binBuf[:0], sc)
		decoded, ok := DecodeBinary(binBuf)
		if !ok || !decoded.IsValid() {
			t.Fatal("unexpected binary decode failure")
		}
	}); allocs != 0 {
		t.Fatalf("AppendBinary+DecodeBinary allocs = %v, want 0", allocs)
	}
}

func FuzzParseTraceparent(f *testing.F) {
	f.Add("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	f.Add("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
	f.Add("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra")
	f.Add("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	f.Add("00-00000000000000000000000000000000-00f067aa0ba902b7-01")
	f.Add("00-4BF92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	f.Add("")

	f.Fuzz(func(t *testing.T, input string) {
		sc, ok := ParseTraceparent(input)
		if !ok {
			return
		}
		if !sc.IsValid() {
			t.Fatalf("ParseTraceparent(%q) returned invalid SpanContext", input)
		}
		if !sc.Remote {
			t.Fatalf("ParseTraceparent(%q) did not set Remote=true", input)
		}
		var buf [TraceparentLen]byte
		out := AppendTraceparent(buf[:0], sc)
		sc2, ok2 := ParseTraceparent(string(out))
		if !ok2 || sc2 != sc {
			t.Fatalf("round-trip failed for %q -> %q: got (%+v, %v), want (%+v, true)", input, string(out), sc2, ok2, sc)
		}
		var bin [BinarySpanContextLen]byte
		binOut := AppendBinary(bin[:0], sc)
		sc3, ok3 := DecodeBinary(binOut)
		if !ok3 || sc3 != sc {
			t.Fatalf("binary round-trip failed: got (%+v, %v), want (%+v, true)", sc3, ok3, sc)
		}
	})
}

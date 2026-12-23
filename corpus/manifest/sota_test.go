package manifest

import "testing"

func TestNameChecksAndPinParseZeroAllocsAndEdgeCases(t *testing.T) {
	if !isReservedControlName("current") || !isReservedControlName("MANIFEST-1.json") || !isReservedControlName("x.TMP") {
		t.Fatal("expected reserved control names to match")
	}
	if isReservedControlName("segment-0001.bin") || isReservedControlName("current2") {
		t.Fatal("unexpected reserved control match")
	}
	if !isWindowsReservedName("com1.txt") || !isWindowsReservedName("LPT9") || !isWindowsReservedName("nul") {
		t.Fatal("expected windows reserved names to match")
	}
	if isWindowsReservedName("com0") || isWindowsReservedName("com10") || isWindowsReservedName("segment.bin") {
		t.Fatal("unexpected windows reserved match")
	}
	if gen, ok := parsePinFilename("42-0123456789abcdef.pin"); !ok || gen != 42 {
		t.Fatalf("parsePinFilename got (%d, %v), want (42, true)", gen, ok)
	}
	if _, ok := parsePinFilename("42-0123456789abcdeF.pin"); ok {
		t.Fatal("uppercase hex nonce must be rejected")
	}
	if _, ok := parsePinFilename("42-0123456789abcdeg.pin"); ok {
		t.Fatal("non-hex nonce must be rejected")
	}

	if a := testing.AllocsPerRun(50, func() {
		_ = isReservedControlName("segment-0001.bin")
		_ = isReservedControlName("MANIFEST-12.json")
	}); a != 0 {
		t.Fatalf("isReservedControlName allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_ = isWindowsReservedName("com1.txt")
		_ = isWindowsReservedName("segment-0001.bin")
	}); a != 0 {
		t.Fatalf("isWindowsReservedName allocs = %v, want 0", a)
	}
	if a := testing.AllocsPerRun(50, func() {
		_, _ = parsePinFilename("42-0123456789abcdef.pin")
	}); a != 0 {
		t.Fatalf("parsePinFilename allocs = %v, want 0", a)
	}
}

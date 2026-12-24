package settings

import "testing"

func TestSettingsHotPathZeroAllocs(t *testing.T) {
	// Mixed-case lookup must not allocate.
	if allocs := testing.AllocsPerRun(1000, func() {
		if _, ok := Lookup("Work_Mem"); !ok {
			t.Fatal("missing work_mem")
		}
		if _, ok := Lookup("SEARCH_PATH"); !ok {
			t.Fatal("missing search_path")
		}
	}); allocs != 0 {
		t.Fatalf("Lookup mixed-case allocs/run = %v, want 0", allocs)
	}

	// ParseBool mixed-case with whitespace must not allocate.
	if allocs := testing.AllocsPerRun(1000, func() {
		if v, ok := ParseBool("  TRUE "); !ok || !v {
			t.Fatal("expected true")
		}
		if v, ok := ParseBool("Off"); !ok || v {
			t.Fatal("expected false")
		}
	}); allocs != 0 {
		t.Fatalf("ParseBool allocs/run = %v, want 0", allocs)
	}

	// All() must return sorted settings and allocate only 1 slice clone.
	if allocs := testing.AllocsPerRun(100, func() {
		if len(All()) != len(definitions) {
			t.Fatal("All length mismatch")
		}
	}); allocs != 1 {
		t.Fatalf("All allocs/run = %v, want 1", allocs)
	}
	if !isLowerSettingName("app.custom_flag") || isLowerSettingName("app.Custom_Flag") {
		t.Fatal("isLowerSettingName wrong result")
	}
}

func BenchmarkSettingsLookupMixedCase(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		if _, ok := Lookup("Work_Mem"); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkSettingsAll(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		_ = All()
	}
}

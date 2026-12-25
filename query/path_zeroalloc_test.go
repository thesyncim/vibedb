package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestPointerFromDottedEscaping(t *testing.T) {
	tests := []struct {
		spec string
		want string
	}{
		{spec: "a", want: "/a"},
		{spec: "a.b.c", want: "/a/b/c"},
		{spec: "a~b", want: "/a~0b"},
		{spec: "a/b", want: "/a~1b"},
		{spec: "a~b.c/d.e~1f", want: "/a~0b/c~1d/e~01f"},
	}
	for _, tc := range tests {
		if got := pointerFromDotted(tc.spec); got != tc.want {
			t.Fatalf("pointerFromDotted(%q) = %q, want %q", tc.spec, got, tc.want)
		}
	}
	if allocs := alloctest.PerRun(200, func() {
		if got := pointerFromDotted("a~b.c/d.e~1f"); got != "/a~0b/c~1d/e~01f" {
			panic(got)
		}
	}); allocs > 2 {
		t.Fatalf("pointerFromDotted escaped allocs = %v, want <= 2", allocs)
	}
}

func BenchmarkPointerFromDottedEscaped(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = pointerFromDotted("a~b.c/d.e~1f")
	}
}

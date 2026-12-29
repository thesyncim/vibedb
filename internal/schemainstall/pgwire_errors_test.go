//go:build !norepl

package schemainstall

import (
	"fmt"
	"testing"
)

func TestSchemaInstallErrorsMapToTypedSQLStates(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"conflict", fmt.Errorf("alter failed: %w", ErrConflict), "40001"},
		{"bound", fmt.Errorf("alter bound: %w", ErrBound), "54000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, ok := mapPGWireError(tc.err)
			if !ok {
				t.Fatalf("mapPGWireError(%v) returned ok=false", tc.err)
			}
			if code != tc.want {
				t.Fatalf("mapPGWireError(%v) = %q, want %q", tc.err, code, tc.want)
			}
		})
	}
	// ErrOutcomeUnknown is registered as an unknown-outcome check (40003).
	if _, _, ok := mapPGWireError(fmt.Errorf("alter unknown: %w", ErrOutcomeUnknown)); ok {
		t.Fatal("ErrOutcomeUnknown should be handled by RegisterUnknownOutcomeCheck")
	}
}

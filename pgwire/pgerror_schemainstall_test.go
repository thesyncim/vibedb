//go:build !norepl

package pgwire

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/schemainstall"
)

func TestSchemaInstallErrorsMapToTypedSQLStates(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"conflict", fmt.Errorf("alter failed: %w", schemainstall.ErrConflict), sqlstateSerializationFailure},
		{"unknown", fmt.Errorf("alter unknown: %w", schemainstall.ErrOutcomeUnknown), sqlstateStatementCompletionUnknown},
		{"bound", fmt.Errorf("alter bound: %w", schemainstall.ErrBound), sqlstateProgramLimitExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := asPGError(tc.err)
			if got.code != tc.want {
				t.Fatalf("asPGError(%v).code = %q, want %q", tc.err, got.code, tc.want)
			}
		})
	}
}

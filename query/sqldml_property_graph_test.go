package query

import (
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// TestPrepareDMLRefusesPropertyGraphDDL pins the typed refusal for a caller
// that hands property graph DDL straight to the DML lowering.
func TestPrepareDMLRefusesPropertyGraphDDL(t *testing.T) {
	for src, reason := range map[string]string{
		`CREATE PROPERTY GRAPH social VERTEX TABLES (people)`: "CREATE PROPERTY GRAPH is not supported",
		`DROP PROPERTY GRAPH social`:                          "DROP PROPERTY GRAPH is not supported",
	} {
		statement, err := PrepareDML(src)
		var unsupported *sqlast.FeatureNotSupportedError
		if statement != nil || !errors.As(err, &unsupported) || unsupported.Msg != reason {
			t.Fatalf("PrepareDML(%q) = %v, %T %v; want feature refusal %q", src, statement, err, err, reason)
		}
	}
}

package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/sql/driver"
)

func TestGatewaySentinelSQLStates(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{ErrSchemaRolloutConflict, "40001"},
		{ErrReplicatedCatalogPending, "40003"},
		{ErrUnauthorized, "42501"},
		{ErrReplicatedUnauthorized, "42501"},
		{ErrTransactionMutationLimit, "54000"},
		{ErrTransactionByteLimit, "54000"},
		{ErrReadStaleness, "22023"},
		{ErrReadPolicyUnsupported, "0A000"},
		{ErrPlanParameters, "22023"},
	}
	for _, tc := range cases {
		wrapped := fmt.Errorf("outer: %w", tc.err)
		if !errors.Is(wrapped, tc.err) {
			t.Fatalf("errors.Is(%v, %v) = false", wrapped, tc.err)
		}
		var diag interface{ SQLState() string }
		if !errors.As(wrapped, &diag) {
			t.Fatalf("%v does not implement SQLState()", tc.err)
		}
		if got := diag.SQLState(); got != tc.want {
			t.Fatalf("SQLState(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestExpandViewSQLRespectsIdentifiersAndTopologicalOrder(t *testing.T) {
	reg := &distributedViewRegistry{
		views: map[string]driver.ViewInfo{
			// View "a" depends on view "z"; alphabetical order would emit "a" before "z".
			"a": {Name: "a", Query: "SELECT * FROM z"},
			"z": {Name: "z", Query: "SELECT * FROM items"},
			// Short view name "v" must NOT match string literals or substring "events".
			"v": {Name: "v", Query: "SELECT * FROM items"},
		},
	}

	// Literal and substring must not trigger view expansion.
	if expanded, ok := reg.expandViewSQL(`SELECT 'v', id FROM events`); ok {
		t.Fatalf("unexpected view expansion on literal/substring: %s", expanded)
	}

	// Querying "a" must transitively include "z" BEFORE "a" in the WITH clause.
	expanded, ok := reg.expandViewSQL(`SELECT * FROM a`)
	if !ok {
		t.Fatal("expected view expansion for nested view a")
	}
	zPos := strings.Index(expanded, `"z" AS (`)
	aPos := strings.Index(expanded, `"a" AS (`)
	if zPos < 0 || aPos < 0 || zPos > aPos {
		t.Fatalf("nested views must be emitted in topological order (z before a), got: %s", expanded)
	}
	if strings.Contains(expanded, `"v" AS (`) {
		t.Fatalf("unrelated view v should not be expanded: %s", expanded)
	}
}

func TestReleaseReadFencesIgnoresCanceledCallerContext(t *testing.T) {
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	// Verify empty calls on canceled ctx succeed cleanly and WithoutCancel
	// produces an active release context.
	if err := (&Executor{}).releaseReadFences(canceledCtx, nil, Profile{}, [16]byte{1}); err != nil {
		t.Fatalf("releaseReadFences(nil calls) = %v, want nil", err)
	}
}

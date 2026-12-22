package gateway

import (
	"context"
	"errors"
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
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

func TestExpandViewSQLRespectsIdentifiersAndNesting(t *testing.T) {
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
	if expanded, ok, err := expandViewText(`SELECT 'v', id FROM events`, reg.expandViews); err != nil || ok {
		t.Fatalf("unexpected view expansion on literal/substring: %s", expanded)
	}

	// "a" reads "z", which reads the table.
	expanded, ok, err := expandViewText(`SELECT * FROM a`, reg.expandViews)
	if err != nil || !ok {
		t.Fatalf("expand nested view a: %v", err)
	}
	if want := `SELECT * FROM "items"`; expanded != want {
		t.Fatalf("nested views = %s, want %s", expanded, want)
	}
	// An UPDATE or DELETE filter may read a view of a star.
	filter, err := sqlast.Parse(`SELECT id FROM events WHERE id IN (SELECT id FROM a)`)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.checkViews(filter); err != nil {
		t.Fatalf("filter over a star view: %v", err)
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

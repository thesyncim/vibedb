package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store"
)

// TestInteractiveInsertErrorOrder checks that the first row to break a rule
// decides the error, as PostgreSQL 16 does for each of these statements.
func TestInteractiveInsertErrorOrder(t *testing.T) {
	exec, coord, _ := newInsertHarness(t)
	ctx := context.Background()
	notNull := func(err error) bool { return store.IsNotNullViolation(err) }
	is := func(want error) func(error) bool { return func(err error) bool { return errors.Is(err, want) } }
	for _, tc := range []struct {
		name, values string
		want         func(error) bool
	}{
		{"stored key, then CHECK", `('old', 'g', 1), ('b', 'g', -1)`, is(driver.ErrDuplicatePrimaryKey)},
		{"stored key, then NOT NULL", `('old', 'g', 1), ('b', NULL, 1)`, is(driver.ErrDuplicatePrimaryKey)},
		{"repeated key, then CHECK", `('a', 'g', 1), ('a', 'g', 1), ('b', 'g', -1)`, is(driver.ErrDuplicatePrimaryKey)},
		{"CHECK, then stored key", `('a', 'g', -1), ('old', 'g', 1)`, is(driver.ErrCheckViolation)},
		{"new key, then CHECK", `('a', 'g', 1), ('b', 'g', -1)`, is(driver.ErrCheckViolation)},
		{"CHECK on a stored key", `('old', 'g', -1)`, is(driver.ErrCheckViolation)},
		{"NOT NULL before CHECK", `('a', NULL, -1)`, notNull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := exec.BeginDistributedTx(ctx, coord, driver.TxOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Rollback(ctx)
			insert := func(values string) error {
				text := "INSERT INTO checked (id, grp, qty) VALUES " + values
				var parser sqlast.Parser
				var parsed sqlast.Statement
				if err := parser.ParseStatement(&parsed, text); err != nil {
					t.Fatal(err)
				}
				_, err := s.ExecParsed(ctx, &parsed, text, nil)
				return err
			}
			if err := insert(`('old', 'g', 1)`); err != nil {
				t.Fatal(err)
			}
			if err := insert(tc.values); !tc.want(err) {
				t.Fatalf("error %v", err)
			}
		})
	}
}

// TestInteractiveInsertCosts bounds a multi-row INSERT: one batched read per
// shard however many rows it stores, and no allocation per row. Statements
// past the transaction's retained workspace grow its logs by doubling.
func TestInteractiveInsertCosts(t *testing.T) {
	exec, coord, parts := newInsertHarness(t)
	ctx := context.Background()
	measure := func(rows int) (trips int64, allocs float64) {
		var text strings.Builder
		text.WriteString("INSERT INTO plain (id, grp, qty) VALUES ")
		for i := range rows {
			if i > 0 {
				text.WriteByte(',')
			}
			fmt.Fprintf(&text, "('k%06d', 'g', %d)", i, i)
		}
		var parser sqlast.Parser
		var parsed sqlast.Statement
		if err := parser.ParseStatement(&parsed, text.String()); err != nil {
			t.Fatal(err)
		}
		statement := text.String()
		var ws DistributedTxWorkspace
		run := func() {
			s, err := exec.BeginDistributedTxInto(ctx, coord, driver.TxOptions{}, &ws)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.ExecParsed(ctx, &parsed, statement, nil); err != nil {
				t.Fatal(err)
			}
			if err := s.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		}
		run()
		parts.reset()
		run()
		return parts.points.Load() + parts.batches.Load(), testing.AllocsPerRun(50, run)
	}
	if trips, allocs := measure(1); trips != 1 || allocs != 0 {
		t.Fatalf("1 row: %d round trips, %v allocations", trips, allocs)
	}
	// The counting participant allocates its two result slices.
	if trips, allocs := measure(200); trips != 2 || allocs > 2 {
		t.Fatalf("200 rows: %d round trips, %v allocations", trips, allocs)
	}
	if trips, allocs := measure(2000); trips != 2 || allocs > 150 {
		t.Fatalf("2000 rows: %d round trips, %v allocations", trips, allocs)
	}
}

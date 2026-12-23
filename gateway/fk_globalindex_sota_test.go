package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

func TestEqFoldASCII(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"orders", "ORDERS", true},
		{"Orders_1", "orders_1", true},
		{"orders", "order", false},
		{"orders", "users!", false},
		{"café", "CAFÉ", true},
		{"", "", true},
	}
	for _, tc := range cases {
		if got := eqFoldASCII(tc.a, tc.b); got != tc.want {
			t.Errorf("eqFoldASCII(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestExtractDistinctFKTuplesAndSpill(t *testing.T) {
	ptr, err := vibejson.CompilePointer("/customer_id")
	if err != nil {
		t.Fatal(err)
	}
	ptrs := []vibejson.CompiledPointer{ptr}
	for _, n := range []int{0, 1, 8, 16, 40} {
		docs := make([][]byte, 0, n+2)
		docs = append(docs, []byte(`{"id":0,"customer_id":null}`))
		for i := range n {
			docs = append(docs, fmt.Appendf(nil, `{"id":%d,"customer_id":%d}`, i+1, i%20))
		}
		docs = append(docs, []byte(`{"id":999}`))
		distinct, tuples, err := extractDistinctFKTuples(docs, ptrs)
		if err != nil {
			t.Fatalf("n=%d: err=%v", n, err)
		}
		want := min(n, 20)
		if len(distinct) != want || len(tuples) != want {
			t.Fatalf("n=%d: got distinct=%d tuples=%d, want %d", n, len(distinct), len(tuples), want)
		}
		// Ensure returned tuple slices do not alias each other.
		for i := range tuples {
			for j := i + 1; j < len(tuples); j++ {
				if &tuples[i][0] == &tuples[j][0] {
					t.Fatalf("n=%d: tuples %d and %d share storage", n, i, j)
				}
			}
		}
	}
}

func TestDistinctScalarTuplesAndSpill(t *testing.T) {
	var in [][]distribution.Scalar
	for i := range 40 {
		s := distribution.NewString(fmt.Sprintf("k%02d", i%25))
		in = append(in, []distribution.Scalar{s})
	}
	out := distinctScalarTuples(in)
	if len(out) != 25 {
		t.Fatalf("len=%d, want 25", len(out))
	}
}

func TestDistributedResultHeaderAggs(t *testing.T) {
	cases := []struct {
		sql  string
		want string
	}{
		{"SELECT count(*) FROM t", "count(*)"},
		{"SELECT count(id) FROM t", "count(id)"},
		{"SELECT sum(amount) FROM t", "sum(amount)"},
		{"SELECT avg(price) FROM t", "avg(price)"},
		{"SELECT min(ts) FROM t", "min(ts)"},
		{"SELECT max(ts) FROM t", "max(ts)"},
	}
	for _, tc := range cases {
		sel, err := sqlast.Parse(tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		if got := distributedResultHeader(&sel.Columns[0]); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.sql, got, tc.want)
		}
	}
}

func TestCapturedUniqueClaimsInlineAndSpill(t *testing.T) {
	idxA := &preparedGlobalIndex{}
	idxA.program.metadata.Name = "idx_a"
	idxA.program.metadata.Flags = IndexUnique
	idxB := &preparedGlobalIndex{}
	idxB.program.metadata.Name = "idx_b"
	idxB.program.metadata.Flags = IndexUnique

	c := capturedUniqueClaims{table: "users", rows: 24}
	for i := range 24 {
		entry := fmt.Appendf(nil, "e%02d", i)
		if err := c.take(idxA, entry); err != nil {
			t.Fatalf("take(%d): %v", i, err)
		}
	}
	if c.taken == nil {
		t.Fatal("expected spill to map past inline capacity")
	}
	// Duplicate must fail both in spilled map and in free().
	if err := c.take(idxA, []byte("e05")); err == nil {
		t.Fatal("expected duplicate take error")
	}
	if err := c.free(idxA, []byte("e05")); err == nil {
		t.Fatal("expected conflicting free error")
	}
	// Different index name must not collide.
	if err := c.free(idxB, []byte("e05")); err != nil {
		t.Fatalf("unexpected conflict on other index: %v", err)
	}
	// Inline duplicate check without spilling.
	small := capturedUniqueClaims{table: "users", rows: 4}
	if err := small.take(idxA, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := small.take(idxA, []byte("x")); err == nil {
		t.Fatal("expected inline duplicate error")
	}
	if err := small.free(idxA, []byte("x")); err == nil {
		t.Fatal("expected inline free conflict")
	}
	if err := small.free(idxA, []byte("y")); err != nil {
		t.Fatalf("unexpected inline conflict: %v", err)
	}
	if small.taken != nil {
		t.Fatal("small claims should not have spilled to map")
	}
}

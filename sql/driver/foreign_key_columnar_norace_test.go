//go:build !race

package driver

import "testing"

// Race builds randomly discard pooled batches.
func TestColumnarFKMissAllocs(t *testing.T) {
	s := pagedProcedureSession(t, true, 0)
	ctx := t.Context()
	for _, q := range []string{
		"CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT) USING columnar",
		"INSERT INTO children (id,parent_id) VALUES (1,1),(2,2)",
	} {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	plan := newFKMutationPlan(db, nil, nil)
	defer plan.close()
	fk := foreignKeyMeta{Columns: []string{"/parent_id"}}
	vals := [][]byte{[]byte("-1")}
	scan := func() {
		rows, err := plan.findReferencingChildren(ctx, "children", fk, vals)
		if err != nil || len(rows) != 0 {
			t.Fatal(len(rows), err)
		}
	}
	scan()
	if n := testing.AllocsPerRun(100, scan); n != 0 {
		t.Fatalf("warmed miss allocated %g times per scan", n)
	}
}

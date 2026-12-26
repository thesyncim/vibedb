package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// Time the child search independently of the durable decision and fsync.
func BenchmarkColumnarFKScan(b *testing.B) {
	s := pagedProcedureSession(b, true, 0)
	ctx := b.Context()
	exec := func(q string) {
		if _, err := s.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	exec("CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT, note TEXT) USING columnar")
	var q strings.Builder
	q.WriteString("INSERT INTO children (id,parent_id,note) VALUES ")
	for i := range 4096 {
		if i > 0 {
			q.WriteByte(',')
		}
		fmt.Fprintf(&q, "(%d,%d,'test')", i, i)
	}
	exec(q.String())
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	plan := newFKMutationPlan(db, nil, ExprEnv{})
	defer plan.close()
	fk := foreignKeyMeta{Columns: []string{"/parent_id"}}
	ref := referencingFK{childTable: "children", fk: fk}
	for _, lookup := range []string{"0", "4095"} {
		b.Run("restrict/"+lookup, func(b *testing.B) {
			vals := [][]byte{[]byte(lookup)}
			probe := func() {
				rows, found, err := plan.childrenForAction(ctx, ref, vals, fkActionRestrict)
				if err != nil || !found || rows != nil {
					b.Fatal(rows, found, err)
				}
			}
			probe()
			b.ReportAllocs()
			for b.Loop() {
				probe()
			}
		})
	}
	for _, lookup := range []string{"-1", "4095"} {
		b.Run(lookup, func(b *testing.B) {
			vals := [][]byte{[]byte(lookup)}
			want := 0
			if lookup == "4095" {
				want = 1
			}
			scan := func() {
				rows, err := plan.scanReferencingChildren(ctx, "children", fk, vals, false)
				if err != nil || len(rows) != want {
					b.Fatal(len(rows), err)
				}
			}
			scan()
			b.ReportAllocs()
			for b.Loop() {
				scan()
			}
		})
	}
}

func TestColumnarFKScan(t *testing.T) {
	s := pagedProcedureSession(t, true, 0)
	ctx := t.Context()
	for _, q := range []string{
		"CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT, note TEXT) USING columnar",
		"INSERT INTO children (id,parent_id,note) VALUES (1,NULL,'a'),(2,0,'a'),(3,-7,'a'),(4,-7,'b'),(5,9007199254740993,'a')",
	} {
		if _, err := s.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db := s.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	plan := newFKMutationPlan(db, nil, ExprEnv{})
	defer plan.close()
	fk := foreignKeyMeta{Columns: []string{"/parent_id"}}
	check := func(f foreignKeyMeta, want int, values ...string) []fkMatchedRow {
		t.Helper()
		var raw [][]byte
		for _, v := range values {
			raw = append(raw, []byte(v))
		}
		rows, err := plan.scanReferencingChildren(ctx, "children", f, raw, false)
		if err != nil || len(rows) != want {
			t.Fatalf("%v got %d want %d err %v", values, len(rows), want, err)
		}
		return rows
	}
	check(fk, 1, "0")
	ref := referencingFK{childTable: "children", fk: fk}
	ref.fk.OnDelete = fkActionRestrict
	ref.fk.OnUpdate = fkActionCascade
	probe := func(action string, want bool, count int) {
		t.Helper()
		rows, found, err := plan.childrenForAction(ctx, ref, [][]byte{[]byte("-7")}, action)
		if err != nil || found != want || len(rows) != count {
			t.Fatal(action, found, len(rows), err)
		}
	}
	probe(ref.fk.OnDelete, true, 0)
	probe(ref.fk.OnUpdate, true, 2)
	check(fk, 2, "-7.0")
	check(fk, 0, "9007199254740992")
	check(fk, 1, "9007199254740993")
	composite := foreignKeyMeta{Columns: []string{"/note", "/parent_id"}}
	hit := check(composite, 1, `"a"`, "-7")[0]
	check(composite, 1, `"b"`, "-7")
	plan.recordEditBytes("children", plan.matchKeyBytes(hit), hit.doc, nil, true, true)
	check(composite, 0, `"a"`, "-7")
	probe(ref.fk.OnDelete, true, 0)
	last := check(fk, 1, "-7")[0]
	plan.recordEditBytes("children", plan.matchKeyBytes(last), last.doc, nil, true, true)
	probe(ref.fk.OnDelete, false, 0)
	plan.recordEditBytes("children", plan.matchKeyBytes(last), nil, last.doc, false, true)
	probe(fkActionNoAction, true, 0)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := plan.scanReferencingChildren(cancelled, "children", fk, [][]byte{[]byte("11")}, false); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

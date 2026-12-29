package query

import (
	"errors"
	"slices"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
)

func prepareKeyedMutation(t testing.TB) (*Statement, Source) {
	t.Helper()
	dml, err := PrepareDML(`UPDATE a SET label=b.label FROM b WHERE a.k=b.k`)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dml.Release)
	jf := dml.JoinFilter()
	return jf, FromDatabase(relationJoinDatabase(t).Snapshot(), jf.Table())
}

func TestJoinTargetKey(t *testing.T) {
	jf, src := prepareKeyedMutation(t)
	var exec Exec
	defer exec.Release()
	exec.Options.IntermediateBytes = 200
	_, err := jf.RunWithTargetKeysInto(&exec, src, nil)
	var budget *IntermediateBudgetError
	if !errors.As(err, &budget) || exec.Result.RowCount != 0 {
		t.Fatalf("budget: %v, rows %d", err, exec.Result.RowCount)
	}
	exec.Options.IntermediateBytes = 0
	var cancel CancelFlag
	exec.Options.Cancel = &cancel
	cancel.Cancel()
	if _, err := jf.RunWithTargetKeysInto(&exec, src, nil); !errors.Is(err, ErrCanceled) {
		t.Fatalf("cancellation: %v", err)
	}
	cancel.Reset()
	for _, keyed := range []bool{true, false, true} {
		run := jf.RunInto
		want := ""
		if keyed {
			run = jf.RunWithTargetKeysInto
			want = "a-1"
		}
		cursor, err := run(&exec, src, nil)
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		for cursor.Next() {
			if k := cursor.TargetKey(); k != want {
				t.Fatalf("row %d: key %q, want %q", rows, k, want)
			}
			if _, ok := cursor.Cell(0).Text(); ok || string(cursor.Cell(0).JSON()) != `{"k":2,"zone":"x","enabled":true,"label":"a2"}` {
				t.Fatal("storage key changed the target document")
			}
			rows++
		}
		if rows != 2 {
			t.Fatalf("got %d joined rows, want 2", rows)
		}
	}
}

func BenchmarkJoinTargetKey(b *testing.B) {
	jf, src := prepareKeyedMutation(b)
	for _, keyed := range []bool{false, true} {
		name, run := "document", jf.RunInto
		if keyed {
			name, run = "physical_key", jf.RunWithTargetKeysInto
		}
		b.Run(name, func(b *testing.B) {
			var exec Exec
			defer exec.Release()
			if _, err := run(&exec, src, nil); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				c, err := run(&exec, src, nil)
				if err != nil || !c.Next() || keyed && c.TargetKey() != "a-1" {
					b.Fatalf("join: %v", err)
				}
			}
		})
	}
}

// MERGE reads its source first and its target through a LEFT JOIN. Each
// matched target row keeps its own physical key, even when two rows are
// byte-identical; a null-extended row has none. Rows follow source order.
func TestRelationKeysOnSecondOperand(t *testing.T) {
	var db store.Database
	target, _ := db.CreateTable("t", store.Options{})
	source, _ := db.CreateTable("src", store.Options{})
	for _, k := range []string{"k1", "k2"} {
		if _, err := target.Put([]byte(k), []byte(`{"a":1,"v":10}`)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := target.Put([]byte("k3"), []byte(`{"a":3,"v":30}`)); err != nil {
		t.Fatal(err)
	}
	for i, doc := range []string{`{"a":9}`, `{"a":1}`, `{"a":3}`} {
		if _, err := source.Put([]byte{0, byte(i)}, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	const text = `SELECT t.*, s.* FROM src AS s LEFT JOIN t ON t.a = s.a`
	tree, err := sqlast.Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	st, err := PrepareMutationJoin(text, tree, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	var exec Exec
	defer exec.Release()
	cur, err := st.RunWithRelationKeysInto(&exec, FromDatabase(db.Snapshot(), "src"), nil, "t")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for cur.Next() {
		got = append(got, cur.TargetKey()+"|"+string(cur.Cell(1).JSON()))
	}
	want := []string{`|{"a":9}`, `k1|{"a":1}`, `k2|{"a":1}`, `k3|{"a":3}`}
	if !slices.Equal(got, want) {
		t.Fatalf("rows %q, want %q", got, want)
	}
	if _, err := st.RunWithRelationKeysInto(&exec, FromDatabase(db.Snapshot(), "src"), nil, "nope"); err == nil {
		t.Fatal("unknown relation accepted")
	}
}

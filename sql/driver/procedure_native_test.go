package driver

import "testing"

// Mirror BenchmarkProcedureDynamic through the native session. Use a key
// outside Go's small-integer cache and a populated table for the miss.
func nativeProcedureMiss(t testing.TB, variant string) func() {
	ctx := t.Context()
	s := NewMemorySession()
	t.Cleanup(func() { s.Close() })
	memoryViewExec(t, s, "CREATE TABLE t(id INTEGER PRIMARY KEY)", "INSERT INTO t(id) VALUES(5)",
		"CREATE PROCEDURE post_static(k INTEGER) LANGUAGE plpgsql AS $$ BEGIN EXECUTE 'DELETE FROM t WHERE id=$1' USING k; END; $$",
		"CREATE PROCEDURE post_dynamic(k INTEGER) LANGUAGE plpgsql AS $$ DECLARE q TEXT := 'DELETE FROM t WHERE id=$1'; BEGIN EXECUTE q USING k; END; $$")
	p, err := s.Prepare(ctx, "CALL post_"+variant+"(?)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	args := []any{int64(10000)}
	return func() {
		if _, err := p.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProcedureNativeMiss(t *testing.T) {
	for _, variant := range []string{"static", "dynamic"} {
		run := nativeProcedureMiss(t, variant)
		run()
		assertZeroAllocs(t, variant, 1000, run)
	}
}

func BenchmarkProcedureNativeMiss(b *testing.B) {
	for _, variant := range []string{"static", "dynamic"} {
		b.Run(variant, func(b *testing.B) {
			run := nativeProcedureMiss(b, variant)
			run()
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}

func TestProcedureNativeReassignedArgs(t *testing.T) {
	s := NewMemorySession()
	defer s.Close()
	ctx := t.Context()
	memoryViewExec(t, s,
		"CREATE TABLE keys_used(id INTEGER PRIMARY KEY, label TEXT)",
		"CREATE PROCEDURE rebind(k INTEGER, v TEXT) LANGUAGE plpgsql AS $$ BEGIN k := k+1; v := v || '!'; EXECUTE 'INSERT INTO keys_used(id,label) VALUES($1,$2)' USING k,v; END; $$")
	p, err := s.Prepare(ctx, "CALL rebind(?,?)")
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for _, args := range [][]any{{int64(10000), "first"}, {int64(12000), "second"}} {
		if _, err := p.Exec(ctx, args); err != nil {
			t.Fatal(err)
		}
	}
	del, err := s.Prepare(ctx, "DELETE FROM keys_used WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	defer del.Close()
	for _, tc := range []struct {
		key  any
		want int64
	}{{nil, 0}, {int64(10000), 0}, {int64(10001), 1}, {int64(10001), 0}} {
		got, err := del.Exec(ctx, []any{tc.key})
		if err != nil || got.RowsAffected != tc.want {
			t.Fatalf("delete %v: got %+v %v", tc.key, got, err)
		}
	}
	q, err := s.Prepare(ctx, "SELECT label FROM keys_used WHERE id=12001")
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	var rows Cursor
	if err := q.QueryInto(ctx, nil, &rows); err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing second key")
	}
	if label, ok := rows.Cell(0).TextBytes(); !ok || string(label) != "second!" {
		t.Fatalf("got %q", label)
	}
}

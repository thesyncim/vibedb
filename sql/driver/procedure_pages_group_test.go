package driver

import (
	"os"
	"testing"
)

func TestProcedurePagedGroupSpill(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := pagedProcedureSession(t, disk, 256)
		ctx := t.Context()
		prepareComplexOpen(t, s, "SELECT n, count(*),sum(id) FROM cursor_input GROUP BY n")
		defer s.Rollback(ctx)
		opts := &s.conn.exec.Options
		opts.IntermediateBytes = 32 << 10
		opts.SpillDirectory = t.TempDir()
		pagedCall(t, s, "CALL complex_open('report')")
		if s.conn.exec.Stats.SpillRuns == 0 {
			t.Fatal("did not spill groups")
		}
		if files, err := os.ReadDir(opts.SpillDirectory); err != nil || len(files) != 0 {
			t.Fatal(files, err)
		}
		c, err := s.Query(ctx, "FETCH ALL FROM report")
		if err != nil {
			t.Fatal(err)
		}
		var seen [256]bool
		for c.Next() {
			key, ok := c.Cell(0).Int64()
			if !ok || key < 0 || key >= 256 || seen[key] {
				t.Fatal(key)
			}
			seen[key] = true
			count, _ := c.Cell(1).Int64()
			sum, _ := c.Cell(2).Int64()
			if count != 1 || sum != key {
				t.Fatal(key, count, sum)
			}
		}
		if err = c.Close(); err != nil {
			t.Fatal(err)
		}
		for i, v := range seen {
			if !v {
				t.Fatal("missing", i)
			}
		}
	}
}

func TestProcedurePagedDistinctSpill(t *testing.T) {
	for _, disk := range []bool{false, true} {
		s := pagedProcedureSession(t, disk, 512)
		ctx := t.Context()
		prepareComplexOpen(t, s, "SELECT DISTINCT n FROM cursor_input")
		defer s.Rollback(ctx)
		if _, err := s.Exec(ctx, "UPDATE cursor_input SET n=n-256 WHERE id>=256"); err != nil {
			t.Fatal(err)
		}
		opts := &s.conn.exec.Options
		opts.IntermediateBytes = 32 << 10
		opts.SpillDirectory = t.TempDir()
		pagedCall(t, s, "CALL complex_open('report')")
		if s.conn.exec.Stats.SpillRuns == 0 {
			t.Fatal("DISTINCT did not spill")
		}
		c, err := s.Query(ctx, "FETCH ALL FROM report")
		if err != nil {
			t.Fatal(err)
		}
		var seen [256]bool
		count := 0
		for c.Next() {
			key, ok := c.Cell(0).Int64()
			if !ok || key < 0 || key >= 256 || seen[key] {
				t.Fatalf("disk=%v invalid or duplicate key %d", disk, key)
			}
			seen[key] = true
			count++
		}
		if err = c.Close(); err != nil || count != len(seen) {
			t.Fatal(count, err)
		}
		if files, err := os.ReadDir(opts.SpillDirectory); err != nil || len(files) != 0 {
			t.Fatal(files, err)
		}
	}
}

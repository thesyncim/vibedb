package driver

import (
	"context"
	stdsql "database/sql"
	sqldriver "database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestExplainAnalyzeMultiBatchReturning(t *testing.T) {
	db, err := stdsql.Open("vibedb", filepath.Join(t.TempDir(), "explain_multi.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	cn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cn.Close()

	const total = insertReturningChunk + 25
	if err := cn.Raw(func(dc any) error {
		c := dc.(*conn)
		ps, err := c.PrepareContext(ctx, `SELECT 1`)
		if err != nil {
			return err
		}
		defer ps.Close()
		st := ps.(*stmt)

		// Attach a multi-batch returningStream (> insertReturningChunk rows)
		// to verify analyzeRows drains every batch via resultRows.more.next.
		retQS, err := query.PrepareStatement(`SELECT id FROM dst`)
		if err != nil {
			return err
		}
		stream := &insertReturning{stmt: retQS}
		stream.spool.Reset(1 << 20)
		for i := range total {
			if err := stream.spool.Add([]byte(fmt.Sprintf(`{"id":%d}`, i+1))); err != nil {
				stream.close()
				return err
			}
		}
		if err := stream.spool.Rewind(); err != nil {
			stream.close()
			return err
		}
		c.returningStream = stream

		rs, err := st.analyzeRows(ctx, nil)
		if err != nil {
			return err
		}
		var dest [1]sqldriver.Value
		if err := rs.Next(dest[:]); err != nil {
			_ = rs.Close()
			return err
		}
		if err := rs.Close(); err != nil {
			return err
		}
		var plan string
		switch v := dest[0].(type) {
		case string:
			plan = v
		case []byte:
			plan = string(v)
		}
		// 1 row from initial cursor + total rows from multi-batch returningStream.
		want := fmt.Sprintf(`"rows":%d`, total+1)
		if !strings.Contains(plan, want) {
			t.Fatalf("EXPLAIN ANALYZE plan missing %q:\n%s", want, plan)
		}

		// Attach a failing returningStream and verify analyzeRows propagates the
		// error and closes resultRows cleanly.
		failQS, err := query.PrepareStatement(`SELECT 1 / 0`)
		if err != nil {
			return err
		}
		failStream := &insertReturning{stmt: failQS}
		failStream.spool.Reset(1024)
		if err := failStream.spool.Add([]byte(`{"id":1}`)); err != nil {
			failStream.close()
			return err
		}
		if err := failStream.spool.Rewind(); err != nil {
			failStream.close()
			return err
		}
		c.returningStream = failStream
		if rs, err := st.analyzeRows(ctx, nil); err == nil {
			if rs != nil {
				_ = rs.Close()
			}
			t.Fatal("expected error from failing returningStream in analyzeRows")
		}
		if c.open {
			t.Fatal("expected conn.open to be false after analyzeRows error")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

package pgwire

import (
	"context"
	"fmt"
	"strings"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func setupDirectDB(t *testing.T, rows int) (*sqldriver.Database, *Server) {
	t.Helper()
	db, err := sqldriver.Open(t.TempDir() + "/direct.vdb")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	if _, err := sess.Exec(context.Background(), `CREATE TABLE vdirect (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		score DOUBLE PRECISION,
		active BOOLEAN NOT NULL,
		label TEXT
	)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		t.Fatalf("begin: %v", err)
	}
	var sb strings.Builder
	for start := 0; start < rows; start += 64 {
		end := min(start+64, rows)
		sb.Reset()
		sb.WriteString("INSERT INTO vdirect (id, grp, score, active, label) VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			id := i + 1
			grp := i % 16
			active := i%2 == 0
			score := fmt.Sprintf("%.2f", float64(i)*1.25)
			if i%19 == 0 {
				score = "NULL"
			}
			label := fmt.Sprintf("'row-%04d'", id)
			if i%23 == 0 {
				label = "NULL"
			}
			fmt.Fprintf(&sb, "(%d, %d, %s, %t, %s)", id, grp, score, active, label)
		}
		if _, err := sess.Exec(context.Background(), sb.String()); err != nil {
			_ = sess.Rollback(context.Background())
			t.Fatalf("insert: %v", err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}
	srv := newTestServerWithDB(t, db, Options{})
	return db, srv
}

func newTestServerWithDB(t *testing.T, db *sqldriver.Database, opts Options) *Server {
	t.Helper()
	opts.Auth = Trust()
	srv, err := NewServer(db, opts)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return srv
}

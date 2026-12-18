package vibedb_test

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb"
)

type frameCounter struct {
	net.Conn
	writes int
}

func (c *frameCounter) Write(p []byte) (int, error) {
	c.writes++
	return c.Conn.Write(p)
}

func TestRemotePreviewRoundTrips(t *testing.T) {
	for _, limited := range []bool{false, true} {
		t.Run(map[bool]string{false: "default", true: "explicit quota"}[limited], func(t *testing.T) { checkPreviewFrames(t, limited) })
	}
}
func checkPreviewFrames(t *testing.T, limited bool) {
	ctx := t.Context()
	a, b := net.Pipe()
	server := vibedb.OpenMemory()
	if limited {
		if err := server.SetResultLimits(10, 0); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- vibedb.ServeRemote(context.Background(), a, server) }()
	counter := &frameCounter{Conn: b}
	db, err := vibedb.OpenRemote(ctx, counter)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		db.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	p, _ := prepareRemoteReport(t, db)
	defer p.Close()
	for _, large := range []bool{false, true} {
		if large {
			if _, err := db.Exec(ctx, "INSERT INTO tickets(id,label) VALUES (3,$1)", strings.Repeat("x", 9000)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		before := counter.writes
		var c vibedb.Cursor
		if err := p.QueryInto(ctx, nil, &c); err != nil {
			t.Fatal(err)
		}
		want := 1
		for set, n := range []int{1, 2, 0, 2} {
			if set != 0 {
				if ok, err := c.NextResultSet(); !ok || err != nil {
					t.Fatal(ok, err)
				}
			}
			if large && (set == 1 || set == 3) {
				n++
			}
			if limited && set > 0 || large && set == 3 {
				want++
			}
			if got := counter.writes - before; got != want {
				t.Fatalf("set %d: %d writes, want %d", set, got, want)
			}
			got := 0
			for c.Next() {
				got++
				if large && set == 3 && got == 3 {
					if value, _ := c.Cell(1).Text(); len(value) != 9000 {
						t.Fatalf("large fallback length %d", len(value))
					}
				}
			}
			if got != n {
				t.Fatalf("set %d: %d rows, want %d", set, got, n)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := db.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		if counter.writes-before != want+1 {
			t.Fatal("extra acknowledgement frame")
		}
	}
}

func TestRemotePreviewEarlyCloseLargeFallback(t *testing.T) {
	db, p, _ := remoteReport(t)
	ctx := t.Context()
	if _, err := db.Exec(ctx, "INSERT INTO tickets(id,label) VALUES (3,$1)", strings.Repeat("x", 9000)); err != nil {
		t.Fatal(err)
	}
	if err := db.Begin(ctx, vibedb.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	defer db.Rollback(ctx)
	var c vibedb.Cursor
	if err := p.QueryInto(ctx, nil, &c); err != nil {
		t.Fatal(err)
	}
	if !c.Next() {
		t.Fatal("missing CALL result")
	}
	name, _ := c.Cell(2).Text()
	fetch := "FETCH NEXT FROM \"" + name + "\""
	if ok, err := c.NextResultSet(); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryInto(ctx, fetch, nil, &c); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !c.Next() {
		t.Fatal("fallback portal was exhausted")
	}
	if id, _ := c.Cell(0).Int64(); id != 1 {
		t.Fatalf("first id %d", id)
	}
}

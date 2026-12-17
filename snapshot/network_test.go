package snapshot

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Run only inside scripts/ci/snapshot-partition.sh. Every node has its
// own filesystem, including the mirror destination and source journals.
func TestSnapshotNetworkNode(t *testing.T) {
	role := os.Getenv("VIBEDB_SNAPSHOT_TEST_NODE")
	if role == "" {
		t.Skip("requires isolated snapshot network")
	}
	const root = "/tmp/repo"
	ctx := t.Context()
	switch role {
	case "publisher":
		s := openSource(t, "local")
		seed(t, s)
		server := http.Server{Addr: ":8443", Handler: Handler(root, "test"), ReadHeaderTimeout: 5 * time.Second}
		defer server.Close()
		failed := make(chan error, 1)
		go func() { failed <- server.ListenAndServeTLS("/test.crt", "/test.key") }()
		src := Source{DB: s, Name: "test", OnError: func(e error) { t.Log(e) }}
		if _, err := src.Save(ctx, root); err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"INSERT INTO items (id,kind) VALUES (2,'a')", "INSERT INTO items (id,kind) VALUES (3,'a')"} {
			for {
				if err := os.Remove("/tmp/advance"); err == nil {
					break
				}
				select {
				case e := <-failed:
					t.Fatal(e)
				case <-time.After(50 * time.Millisecond):
				}
			}
			execSQL(t, s, q)
			if _, err := src.Save(ctx, root); err != nil {
				t.Fatal(err)
			}
		}
		t.Fatal(<-failed)
	case "ledger":
		db, e := driver.Open(filepath.Join(t.TempDir(), "control"))
		if e != nil {
			t.Fatal(e)
		}
		defer db.Close()
		ctl, e := db.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		if e = InitLedger(ctx, ctl); e != nil {
			t.Fatal(e)
		}
		ctl.Close()
		ln, e := net.Listen("tcp", ":8444")
		if e != nil {
			t.Fatal(e)
		}
		defer ln.Close()
		for {
			conn, e := ln.Accept()
			if e != nil {
				t.Fatal(e)
			}
			session, e := db.NewSession(ctx)
			if e != nil {
				t.Fatal(e)
			}
			go func() { _ = vibedb.ServeRemote(ctx, conn, session) }()
		}
	case "mirror":
		for {
			if e := mirrorOnce(ctx, root); e != nil {
				t.Log(e)
			}
			time.Sleep(250 * time.Millisecond)
		}
	case "verify":
		checkRows(t, root, "", 3)
	default:
		t.Fatal("unknown test node")
	}
}

func mirrorOnce(parent context.Context, root string) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	var d net.Dialer
	conn, e := d.DialContext(ctx, "tcp", "ledger:8444")
	if e != nil {
		return e
	}
	defer conn.Close()
	ctl, e := vibedb.OpenRemote(ctx, conn)
	if e != nil {
		return e
	}
	defer ctl.Close()
	_, e = (Source{URL: "https://publisher:8443", Name: "replica", Token: "test", Ledger: ctl}).Save(ctx, root)
	return e
}

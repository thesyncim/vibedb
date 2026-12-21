package snapshot

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/sql/driver"
)

// Run only inside the isolated Docker and Linux VM fixtures. Every node has its
// own filesystem, including the mirror destination and source journals.
func TestSnapshotNetworkNode(t *testing.T) {
	role := os.Getenv("VIBEDB_SNAPSHOT_TEST_NODE")
	if role == "" {
		t.Skip("requires isolated snapshot network")
	}
	const root = "/tmp/repo"
	ctx := t.Context()
	mode := os.Getenv("VIBEDB_WAL_TEST")
	columnar := mode == "columnar"
	stream := mode == "wal" || columnar
	record := func(pos Position) {
		if e := dbimage.Replace("/tmp/progress", []byte(pos.String())); e != nil {
			t.Error(e)
		}
	}
	var token string
	if role == "publisher" || role == "mirror" {
		b, err := os.ReadFile("/auth/token")
		token = strings.TrimSpace(string(b))
		if err != nil || len(token) != 64 {
			t.Fatal("missing snapshot test token", err)
		}
	}
	switch role {
	case "publisher":
		s := openSource(t, "local")
		seed(t, s)
		if columnar {
			execSQL(t, s, "CREATE TABLE versions (id TEXT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
			for _, table := range []string{"bulk", "rotating"} {
				execSQL(t, s, "CREATE TABLE "+table+" (id BIGINT PRIMARY KEY, kind TEXT, pad TEXT) USING columnar")
			}
			execSQL(t, s, "INSERT INTO versions (id,kind) VALUES ('v','first')")
		}
		if stream {
			execSQL(t, s, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
			execSQL(t, s, "INSERT INTO other (id) VALUES (1)")
		}
		server := http.Server{Addr: ":8443", Handler: Handler(root, token), ReadHeaderTimeout: 5 * time.Second}
		defer server.Close()
		src := Source{DB: s, Name: "test"}
		var pub *Cursor
		if stream {
			var e error
			pub, e = src.OpenCursor(ctx, root)
			if e != nil {
				t.Fatal(e)
			}
			defer pub.Close()
			server.Handler = pub.Handler(token)
			record(pub.Position())
		} else if _, err := src.Save(ctx, root); err != nil {
			t.Fatal(err)
		}
		failed := make(chan error, 1)
		go func() { failed <- server.ListenAndServeTLS("/auth/publisher.crt", "/auth/publisher.key") }()
		for i, q := range []string{"INSERT INTO items (id,kind) VALUES (2,'a')", "INSERT INTO items (id,kind) VALUES (3,'a')"} {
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
			if stream {
				base := pub.Position().Base
				txPair(t, s, i+2)
				pos := step(t, pub)
				if columnar {
					if i == 0 {
						for batch := range 52 {
							execSQL(t, s, strings.Replace(wideColumnarInsert(batch*512), "items", "bulk", 1))
						}
						execSQL(t, s, "INSERT INTO rotating (id,kind) VALUES (50000,'before')")
						before := pos
						pos = publishWithRotations(t, s, pub, "rotating")
						if pos.Base != base || pos.End <= before.End {
							t.Fatal("rotation lost original seed", before, pos)
						}
						t.Logf("retried interrupted frame on original seed, WAL advanced %d bytes", pos.End-before.End)
					} else {
						execSQL(t, s, "INSERT INTO rotating (id,kind) VALUES (50001,'after')")
						pos = step(t, pub)
					}
					update, err := s.Prepare(ctx, "UPDATE versions SET kind = ? WHERE id = 'v'")
					if err != nil {
						t.Fatal(err)
					}
					for n := range 32 {
						kind := []string{"even", "odd"}[n%2]
						if n == 31 {
							kind = []string{"second", "third"}[i]
						}
						if _, err = update.Exec(ctx, []any{kind}); err != nil {
							t.Fatal(err)
						}
						next := step(t, pub)
						if next.Base != base || next.End <= pos.End {
							t.Fatal("columnar stream lost its seed or stalled", pos, next)
						}
						pos = next
					}
					if err = update.Close(); err != nil {
						t.Fatal(err)
					}
					t.Logf("round %d synced 32 columnar commits through %s", i+1, pos.String())
				}
				record(pos)
			} else {
				execSQL(t, s, q)
				if _, err := src.Save(ctx, root); err != nil {
					t.Fatal(err)
				}
			}
		}
		if stream {
			for {
				if _, e := os.Stat("/tmp/release"); e == nil {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			ctl, e := controlSession(ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer ctl.Close()
			h := Handoff{"transfer", ctl}
			e = h.Cutover(ctx, pub, 50*time.Millisecond)
			if e != nil {
				t.Fatal(e)
			}
			if e = os.WriteFile("/tmp/released", nil, 0600); e != nil {
				t.Fatal(e)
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
		cfg, e := ledgerTLS(true)
		if e != nil {
			t.Fatal(e)
		}
		ln, e := tls.Listen("tcp", ":8444", cfg)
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
		if stream {
			src := Source{URL: "https://publisher:8443", Token: token,
				Client: stallClient(http.DefaultTransport.(*http.Transport).Clone(), 2*time.Second)}
			claimed := func() bool { _, err := os.Stat("/tmp/claim"); return err == nil }
			follow, claim := context.WithCancel(t.Context())
			defer claim()
			go func() {
				for !claimed() {
					select {
					case <-follow.Done():
						return
					case <-time.After(50 * time.Millisecond):
					}
				}
				claim()
			}()
			followMirror(follow, src, root, record, t.Log)
			if !claimed() {
				return
			}
			b, err := os.ReadFile("/tmp/progress")
			if err != nil {
				t.Fatal(err)
			}
			pos, err := ParsePosition(string(b))
			if err != nil {
				t.Fatal(err)
			}
			ctl, err := controlSession(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer ctl.Close()
			if err = (Handoff{"transfer", ctl}).Promote(t.Context(), root, pos, "/tmp/active"); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile("/tmp/promoted", nil, 0600); err != nil {
				t.Fatal(err)
			}
			select {}
		}
		for {
			if e := mirrorOnce(ctx, root, token); e != nil {
				t.Log(e)
			}
			time.Sleep(250 * time.Millisecond)
		}
	case "verify":
		checkRows(t, root, "", 3)
		if stream {
			db, e := vibedb.Open("/tmp/active/data.vdb")
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			if columnar {
				for _, check := range []struct {
					query string
					want  int
				}{
					{"SELECT id FROM bulk WHERE kind = 'a'", 52 * 512},
					{"SELECT id FROM rotating WHERE kind = 'a'", 10 * 512},
					{"SELECT id FROM rotating WHERE kind = 'before' AND id = 50000", 1},
					{"SELECT id FROM rotating WHERE kind = 'after' AND id = 50001", 1},
				} {
					rows, err := db.Query(ctx, check.query)
					if err != nil {
						t.Fatal(err)
					}
					n := 0
					for rows.Next() {
						n++
					}
					if err := rows.Close(); err != nil || n != check.want {
						t.Fatal(check.query, n, check.want, err)
					}
				}
				execSQL(t, db, "INSERT INTO rotating (id,kind) VALUES (50002,'active')")
				t.Log("verified rotated journals and post-handoff write")
				cur, err := db.Query(ctx, "SELECT id FROM versions WHERE kind = 'third'")
				if err != nil {
					t.Fatal(err)
				}
				found := cur.Next() && !cur.Next()
				if err := cur.Close(); err != nil || !found {
					t.Fatal("missing final columnar image", err)
				}
				execSQL(t, db, "UPDATE versions SET kind = 'active' WHERE id = 'v'")
			}
			rows, e := db.Query(ctx, "SELECT id FROM other")
			if e != nil {
				t.Fatal(e)
			}
			n := 0
			for rows.Next() {
				n++
			}
			if e = rows.Close(); e != nil || n != 3 {
				t.Fatal(n, e)
			}
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (4,'a')")
		}
	default:
		t.Fatal("unknown test node")
	}
}

// followMirror keeps an HTTPS mirror following until ctx ends. Bound the
// client by stalls (stallClient), never by a deadline on the whole attempt:
// one large frame can outlast any fixed deadline on a slow host, and a frame
// cancelled midway is discarded and restarts from the same cut every time.
func followMirror(ctx context.Context, src Source, root string, record func(Position), logf func(...any)) {
	for ctx.Err() == nil {
		m, e := src.OpenCursor(ctx, root)
		if e == nil {
			record(m.Position())
			e = m.Follow(ctx, time.Millisecond, record)
			m.Close()
		}
		if e != nil && ctx.Err() == nil {
			logf(e)
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// stallClient fails a dial, read or write that makes no progress for d, so a
// partitioned publisher is detected quickly while a long frame keeps streaming.
func stallClient(transport *http.Transport, d time.Duration) *http.Client {
	dialer := net.Dialer{Timeout: d}
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return stallConn{conn, d}, nil
	}
	transport.TLSHandshakeTimeout = d
	transport.ResponseHeaderTimeout = d
	return &http.Client{Transport: transport}
}

type stallConn struct {
	net.Conn
	stall time.Duration
}

func (c stallConn) Read(b []byte) (int, error) {
	if err := c.SetReadDeadline(time.Now().Add(c.stall)); err != nil {
		return 0, err
	}
	return c.Conn.Read(b)
}

func (c stallConn) Write(b []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.stall)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func mirrorOnce(parent context.Context, root, token string) error {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	ctl, e := controlSession(ctx)
	if e != nil {
		return e
	}
	defer ctl.Close()
	_, e = (Source{URL: "https://publisher:8443", Name: "replica", Token: token, Ledger: ctl}).Save(ctx, root)
	return e
}

// Pin the ledger and its test clients to the certificates created for this run.
func ledgerTLS(server bool) (*tls.Config, error) {
	self, peer := "client", "ledger"
	if server {
		self, peer = peer, self
	}
	cert, err := tls.LoadX509KeyPair("/auth/"+self+".crt", "/auth/"+self+".key")
	if err != nil {
		return nil, err
	}
	pem, err := os.ReadFile("/auth/" + peer + ".crt")
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("invalid %s certificate", peer)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	if server {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = roots
	} else {
		cfg.RootCAs = roots
	}
	return cfg, nil
}

func controlSession(ctx context.Context) (vibedb.DB, error) {
	cfg, e := ledgerTLS(false)
	if e != nil {
		return nil, e
	}
	d := tls.Dialer{Config: cfg}
	conn, e := d.DialContext(ctx, "tcp", "ledger:8444")
	if e != nil {
		return nil, e
	}
	ctl, e := vibedb.OpenRemote(ctx, conn)
	if e != nil {
		conn.Close()
		return nil, e
	}
	return ctl, nil
}

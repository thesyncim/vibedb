//go:build !norepl

package main

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestPromotionOnline(t *testing.T) { testPromotionOnline(t, "", false) }

func TestPromotionOnlineColumnar(t *testing.T) { testPromotionOnline(t, " USING columnar", false) }

func TestPromotionOnlineColumnarRaft(t *testing.T) { testPromotionOnline(t, " USING columnar", true) }

func testPromotionOnline(t *testing.T, layout string, live bool) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	dir, err := os.MkdirTemp("/tmp", "vpo-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path, schema := promotionFixture(t, dir)
	ddl := "CREATE TABLE dev_items (id TEXT PRIMARY KEY, kind TEXT NOT NULL)" + layout
	extra := filepath.Join(dir, "items.sql")
	localExec(t, path, ddl, "INSERT INTO dev_items (id,kind) VALUES ('old','obsolete')")
	if err := os.WriteFile(extra, []byte(ddl), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	sessions := func(path string) (*sqldriver.Session, *sqldriver.Session) {
		owner, e := sqldriver.Open(path)
		if e != nil {
			t.Fatal(e)
		}
		defer owner.Close()
		a, e := owner.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		b, e := owner.NewSession(ctx)
		if e != nil {
			t.Fatal(e)
		}
		return a, b
	}
	db, writer := sessions(path)
	defer writer.Close()
	defer db.Close()
	ctl, sourceCtl := sessions(filepath.Join(dir, "control"))
	defer sourceCtl.Close()
	defer ctl.Close()

	if err = snapshot.InitLedger(ctx, ctl); err != nil {
		t.Fatal(err)
	}
	h := snapshot.Handoff{Name: "online", Ledger: ctl}
	pub, err := (snapshot.Source{DB: db, Name: "test"}).OpenCursor(ctx, filepath.Join(dir, "pub"))
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	server := httptest.NewTLSServer(pub.Handler("key"))
	defer server.Close()
	ports, err := reserveDevPorts(1)
	if err != nil {
		t.Fatal(err)
	}
	p := onlinePromotion{ledgerAddr: "127.0.0.1:1", root: filepath.Join(dir, "work"), listen: ports[0], source: snapshot.Source{URL: server.URL, Token: "key", Client: server.Client()}, handoff: h, schemas: []string{schema, extra}, shard: shard}
	if live {
		p.nodes = &promotionNodes{}
		defer p.nodes.close()
	}
	stopNodes := func() {
		if live {
			p.nodes.close()
			*p.nodes = promotionNodes{}
		}
	}
	interrupted := errors.New("coordinator stopped")
	base := pub.Position().Base
	wrote, partial := false, false
	finished := make(chan error, 1)
	go func() {
		source := snapshot.Handoff{Name: h.Name, Ledger: sourceCtl}
		e := source.Cutover(ctx, pub, 20*time.Millisecond)
		if e != nil {
			cancel()
		}
		finished <- e
	}()
	p.afterFirst = func() error { partial = true; return interrupted }
	p.hook = func(phase string) error {
		switch phase {
		case "seed":
			if !wrote {
				if err := writer.Begin(ctx, vibedb.TxOptions{}); err != nil {
					return err
				}
				for _, q := range []string{
					"INSERT INTO dev_local (id,kind) VALUES ('late','initial')",
					"DELETE FROM dev_items WHERE id = 'old'",
					"INSERT INTO dev_items (id,kind) VALUES ('second','before')",
				} {
					if _, err := writer.Exec(ctx, q); err != nil {
						return err
					}
				}
				if err := writer.Commit(ctx); err != nil {
					return err
				}
				if _, err := writer.Exec(ctx, "UPDATE dev_items SET kind = 'after' WHERE id = 'second'"); err != nil {
					return err
				}
				if _, err := writer.Exec(ctx, "UPDATE dev_local SET kind = 'c' WHERE id = 'late'"); err != nil {
					return err
				}
				wrote = true
			}
		case "advanced":
			if live && !partial {
				partial = true
				return interrupted
			}
		case "claimed":
			return interrupted
		}
		return nil
	}
	err = superviseRoot(ctx, p.root, false, func() error { _, e := p.run(ctx); return e })
	if !partial || !errors.Is(err, interrupted) {
		cancel()
		t.Fatalf("partial checkpoint: %v, source %v", err, <-finished)
	}
	stopNodes()
	p.afterFirst = nil
	err = superviseRoot(ctx, p.root, true, func() error { _, e := p.run(ctx); return e })
	if !errors.Is(err, interrupted) {
		cancel()
	}
	if e := <-finished; !errors.Is(err, interrupted) || !wrote || e != nil {
		t.Fatal(err, wrote, e)
	}
	if got := pub.Position(); got.Base != base || got.End == 0 {
		t.Fatalf("expected incremental promotion from %s, got %v", base, got)
	}
	stopNodes()
	server.Close()
	if _, e := writer.Exec(ctx, "INSERT INTO dev_local (id,kind) VALUES ('old','c')"); e == nil {
		t.Fatal("old session can write")
	}
	writer.Close()
	if s, e := vibedb.Open(path); e == nil {
		s.Close()
		t.Fatal("unfenced source")
	}
	candidates, _ := filepath.Glob(filepath.Join(p.root, "rf3-*"))
	if len(candidates) != 1 {
		t.Fatal("obsolete seed retained", candidates)
	}
	for _, candidate := range candidates {
		if dbimage.RequireActive(candidate) == nil {
			t.Fatal("unpublished cluster available")
		}
		if e := promote(candidate, "", "", shard, nil, nil); e == nil {
			t.Fatal("offline resume bypassed claim")
		}
	}
	p.hook = nil
	var active string
	err = superviseRoot(ctx, p.root, true, func() error { var e error; active, e = p.run(ctx); return e })
	if err != nil {
		t.Fatal(err)
	}
	stopNodes()
	for _, scratch := range []string{filepath.Join(p.root, "mirror"), filepath.Join(active, dbimage.Directory, "image")} {
		if _, e := os.Lstat(scratch); !errors.Is(e, os.ErrNotExist) {
			t.Fatalf("private promotion scratch still present %s: %v", scratch, e)
		}
	}
	j, err := dbimage.ReadJob(active)
	// Raft replay appends to the live group. Its immutable image metadata
	// describes the original seed. Static replay updates the image itself.
	wantRows := uint64(2)
	if live {
		wantRows = 1
	}
	if err != nil || j.RaftTail != live || j.Phase != "active" || j.Completed != 6 || j.Images["dev_items"].Rows != 1 || j.Images["dev_local"].Rows != wantRows || j.CaughtUp != pub.Position().String() {
		t.Fatal(j, err)
	}
	// The publisher has exited. The ledger address is unreachable and
	// credentials have been retired. Only the exact active cut may restart.
	for _, key := range []string{"VIBEDB_SNAPSHOT_TOKEN", "VIBEDB_LEDGER_CERT", "VIBEDB_LEDGER_KEY"} {
		t.Setenv(key, "")
	}
	if code := runOnlinePromotion(p.root, p.source.URL, p.ledgerAddr, p.handoff.Name, p.listen, p.shard, p.schemas, true, false); code != 0 {
		t.Fatal("active standby required control services", code)
	}
	if _, err = exec.LookPath("psql"); err == nil {
		checkPromotionRead(t, active, p.listen, shard,
			promotionRead{"SELECT id FROM dev_local WHERE kind = 'c'", "late"},
			promotionRead{"SELECT id FROM dev_items WHERE kind = 'after'", "second"},
			promotionRead{"SELECT id FROM dev_items", "second"})
	}
}

// Kill the coordinator after all members have been verified but before
// activation. A waiting supervisor must observe actual kernel lock release.
func TestPromotionOnlineExit(t *testing.T) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Skip("requires vibedb-shard")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	if dir := os.Getenv("VDB_ONLINE_CHILD"); dir != "" {
		p := onlinePromotion{nodes: &promotionNodes{}, root: filepath.Join(dir, "work"), source: snapshot.Source{URL: os.Getenv("VDB_ONLINE_URL"), Token: "key"}, schemas: []string{filepath.Join(dir, "schema")}, shard: shard, handoff: snapshot.Handoff{Name: "exit"}}
		p.hook = func(phase string) error {
			if phase == "preflight" {
				if e := os.WriteFile(filepath.Join(dir, "waiting"), nil, 0600); e != nil {
					return e
				}
				for ctx.Err() == nil {
					if _, e := os.Stat(filepath.Join(dir, "exit")); e == nil {
						os.Exit(75)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			return ctx.Err()
		}
		e := superviseRoot(ctx, p.root, false, func() error { _, e := p.run(ctx); return e })
		t.Fatal("failed to interrupt", e)
	}
	dir, e := os.MkdirTemp("/tmp", "vpx-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	path, schema := promotionFixture(t, dir)
	db, e := vibedb.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	pub, e := (snapshot.Source{DB: db, Name: "test"}).OpenCursor(ctx, filepath.Join(dir, "pub"))
	if e != nil {
		t.Fatal(e)
	}
	defer pub.Close()
	server := httptest.NewTLSServer(pub.Handler("key"))
	defer server.Close()
	cert := filepath.Join(dir, "ca.pem")
	if e = os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); e != nil {
		t.Fatal(e)
	}
	ctl, e := sqldriver.Open(filepath.Join(dir, "control"))
	if e != nil {
		t.Fatal(e)
	}
	defer ctl.Close()
	first, e := ctl.NewSession(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer first.Close()
	second, e := ctl.NewSession(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	if e = snapshot.InitLedger(ctx, first); e != nil {
		t.Fatal(e)
	}
	p := onlinePromotion{root: filepath.Join(dir, "work"), source: snapshot.Source{URL: server.URL, Token: "key", Client: server.Client()}, schemas: []string{schema}, shard: shard, handoff: snapshot.Handoff{Name: "exit", Ledger: second}}
	p.nodes = &promotionNodes{}
	defer p.nodes.close()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPromotionOnlineExit$")
	cmd.Env = append(os.Environ(), "VDB_ONLINE_CHILD="+dir, "VDB_ONLINE_URL="+server.URL, "SSL_CERT_FILE="+cert)
	child := make(chan error, 1)
	go func() {
		out, e := cmd.CombinedOutput()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 75 {
			child <- fmt.Errorf("%v: %s", e, out)
			return
		}
		child <- nil
	}()
	for {
		if _, e = os.Stat(filepath.Join(dir, "waiting")); e == nil {
			break
		}
		select {
		case e := <-child:
			t.Fatal(e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	standby := make(chan error, 1)
	go func() {
		standby <- superviseRoot(ctx, p.root, true, func() error {
			active, e := p.run(ctx)
			if e != nil {
				return e
			}
			return dbimage.RequireActive(active)
		})
	}()
	select {
	case e := <-standby:
		t.Fatal("standby bypassed coordinator", e)
	case <-time.After(100 * time.Millisecond):
	}
	if e = os.WriteFile(filepath.Join(dir, "exit"), nil, 0600); e != nil {
		t.Fatal(e)
	}
	if e = <-child; e != nil {
		t.Fatal(e)
	}
	go func() {
		if e := <-standby; e != nil {
			cancel()
		}
		child <- e
	}()
	h := snapshot.Handoff{Name: "exit", Ledger: first}
	err := h.Cutover(ctx, pub, 20*time.Millisecond)
	if e = <-child; e != nil || err != nil {
		t.Fatal(e, err)
	}
}

func BenchmarkPromotionOnline(b *testing.B) { benchmarkPromotionOnline(b, benchmarkSource) }

func BenchmarkPromotionOnlineColumnar(b *testing.B) {
	benchmarkPromotionOnline(b, func(b *testing.B, dir string) (string, string) {
		path, schema := columnarSource(b, dir)
		return fillBenchmarkSource(b, path, schema)
	})
}

func benchmarkPromotionOnline(b *testing.B, fixture func(*testing.B, string) (string, string)) {
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		b.Skip("requires vibedb-shard")
	}
	ctx := b.Context()
	var cutover time.Duration
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		dir, e := os.MkdirTemp("/tmp", "vpb-")
		if e != nil {
			b.Fatal(e)
		}
		b.Cleanup(func() { os.RemoveAll(dir) })
		path, schema := fixture(b, dir)
		db, e := vibedb.Open(path)
		if e != nil {
			b.Fatal(e)
		}
		ctl, e := vibedb.Open(filepath.Join(dir, "control"))
		if e != nil {
			b.Fatal(e)
		}
		if e = snapshot.InitLedger(ctx, ctl); e != nil {
			b.Fatal(e)
		}
		pub, e := (snapshot.Source{DB: db, Name: "test"}).OpenCursor(ctx, filepath.Join(dir, "pub"))
		if e != nil {
			b.Fatal(e)
		}
		server := httptest.NewTLSServer(pub.Handler("key"))
		h := snapshot.Handoff{Name: "bench", Ledger: ctl}
		p := onlinePromotion{root: filepath.Join(dir, "work"), source: snapshot.Source{URL: server.URL, Token: "key", Client: server.Client()}, schemas: []string{schema}, shard: shard, handoff: h}
		var start time.Time
		p.hook = func(phase string) error {
			if phase == "ready" {
				start = time.Now()
				return h.Release(ctx, pub)
			}
			return nil
		}
		b.StartTimer()
		e = superviseRoot(ctx, p.root, false, func() error { _, err := p.run(ctx); return err })
		cutover += time.Since(start)
		b.StopTimer()
		server.Close()
		pub.Close()
		db.Close()
		ctl.Close()
		if e != nil || start.IsZero() {
			b.Fatal(e)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(cutover.Microseconds())/float64(b.N), "cutover-us")
}

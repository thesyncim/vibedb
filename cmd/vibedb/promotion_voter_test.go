//go:build !norepl

package main

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

func TestPromotionRemoteVoters(t *testing.T) {
	if os.Getenv(voterEnv) == "" {
		t.Skip("requires private voter network")
	}
	t.Setenv("VIBEDB_PROMOTION_PG_LISTENS", "127.0.0.1:25431,127.0.0.1:25432,127.0.0.1:25433")
	hosts, err := promotionHosts()
	if err != nil {
		t.Fatal(err)
	}
	shard := os.Getenv("VIBEDB_PHYSICAL_TEST_SHARD_BINARY")
	if shard == "" {
		t.Fatal("missing shard binary")
	}
	ctx := t.Context()
	dir, e := os.MkdirTemp("/tmp", "vpr-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	path, schema := columnarSource(t, dir)
	db, e := vibedb.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var ctl vibedb.DB
	var control *promotionLedger
	addr := os.Getenv("VIBEDB_TEST_LEDGER")
	if addr != "" {
		l := promotionLedger{dial: promotionLedgerDialer(addr)}
		var handoff snapshot.Handoff
		if e = l.connect(ctx, &handoff); e != nil {
			t.Fatal(e)
		}
		ctl = handoff.Ledger
		if e = l.conn.SetDeadline(time.Now().Add(4 * time.Minute)); e != nil {
			t.Fatal(e)
		}
		control = &promotionLedger{dial: promotionLedgerDialer(addr)}
	} else {
		ctl, e = vibedb.Open(filepath.Join(dir, "control"))
	}
	if e != nil {
		t.Fatal(e)
	}
	defer ctl.Close()
	if e = snapshot.InitLedger(ctx, ctl); e != nil {
		t.Fatal(e)
	}
	pub, e := (snapshot.Source{DB: db, Name: "test"}).OpenCursor(ctx, filepath.Join(dir, "pub"))
	if e != nil {
		t.Fatal(e)
	}
	defer pub.Close()
	server := httptest.NewTLSServer(pub.Handler("key"))
	defer server.Close()
	h := snapshot.Handoff{Name: "voters", Ledger: ctl}
	p := onlinePromotion{ledger: control, root: filepath.Join(dir, "work"), source: snapshot.Source{URL: server.URL, Token: "key", Client: server.Client()}, schemas: []string{schema}, shard: shard, handoff: h, nodes: &promotionNodes{}}
	defer p.nodes.close()
	defer func() {
		if t.Failed() {
			for _, child := range p.nodes.children {
				t.Log(child.diagnostics.String())
			}
		}
	}()
	var cut time.Time
	initial := pub.Position()
	updates := 0
	delayed := os.Getenv("VIBEDB_DELAY_RELEASE") == "1"
	awaitRelease := func() error {
		if delayed {
			if err := os.WriteFile("/tmp/await-release", nil, 0600); err != nil {
				return err
			}
			for {
				if _, err := os.Stat("/tmp/allow-release"); err == nil {
					t.Logf("release-start-ns %d", time.Now().UnixNano())
					break
				} else if !os.IsNotExist(err) {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		return nil
	}
	p.hook = func(phase string) error {
		if phase == "advanced" && updates == 32 && os.Getenv("VIBEDB_TEST_CHECKPOINT") == "1" {
			// An independent candidate has already made the exact suffix ready.
			// The source really fences, but our job has not registered this cut.
			if err := h.TryClaim(ctx, pub.Position(), strings.Repeat("e", 64)); err != snapshot.ErrNotReady {
				return fmt.Errorf("peer readiness: %v", err)
			}
			if err := awaitRelease(); err != nil {
				return err
			}
			if err := h.Release(ctx, pub); err != nil {
				return err
			}
			if err := os.WriteFile("/tmp/checkpoint", []byte(fmt.Sprintf("%x", pub.Position().Digest)), 0600); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		}
		if phase == "claimed" && addr != "" {
			if err := os.WriteFile("/tmp/claimed", nil, 0600); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		}
		if phase == "ready" && cut.IsZero() {
			// Keep changing an already prepared columnar row across
			// several readiness rounds. The three voters must follow the
			// same seed and serve the final value after activation.
			if updates == 0 && os.Getenv("VIBEDB_TEST_VOTER_FAULT") == "split" {
				// Fill the original leaf and cross its row limit after all
				// voters have acknowledged the seed.
				for first := 0; first < 8192; first += 512 {
					var q strings.Builder
					q.WriteString("INSERT INTO dev_local (id,kind) VALUES ")
					for i := first; i < first+512; i++ {
						if i != first {
							q.WriteByte(',')
						}
						fmt.Fprintf(&q, "('b%04d','split')", i)
					}
					if _, err := db.Exec(ctx, q.String()); err != nil {
						return err
					}
				}
				// Observe one backlog spanning multiple leaf splits.
				if changed, err := pub.Next(ctx); err != nil || !changed || pub.Position().Base != initial.Base {
					return fmt.Errorf("split backlog: changed=%v pos=%v err=%v", changed, pub.Position(), err)
				}
			}
			if updates < 32 {
				for range 8 {
					updates++
					if _, err := db.Exec(ctx, fmt.Sprintf("UPDATE dev_local SET kind = 'v%d' WHERE id = 'a'", updates)); err != nil {
						return err
					}
					prev := pub.Position()
					changed, err := pub.Next(ctx)
					if err != nil {
						return err
					}
					next := pub.Position()
					if !changed || next.Base != initial.Base || next.End <= prev.End {
						return fmt.Errorf("commit %d: unexpected publication %v -> %v", updates, prev, next)
					}
				}
				return nil
			}
			if err := awaitRelease(); err != nil {
				return err
			}
			cut = time.Now()
			if err := h.Release(ctx, pub); err != nil {
				return err
			}
			if os.Getenv("VIBEDB_TEST_PRECLAIM") == "1" {
				if _, err := h.ClaimedPosition(ctx, promotionTestOwner(t, p.root)); !delayed && !errors.Is(err, snapshot.ErrNotReady) {
					return fmt.Errorf("expected unclaimed release, got %v", err)
				}
				if err := os.WriteFile("/tmp/released", nil, 0600); err != nil {
					return err
				}
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
		return nil
	}
	start := time.Now()
	e = superviseRoot(ctx, p.root, false, func() error { _, err := p.run(ctx); return err })
	if e != nil || cut.IsZero() {
		t.Fatal(e)
	}
	if e = p.nodes.activate(); e != nil {
		t.Fatal(e)
	}
	for _, host := range hosts {
		addr := voterAddress(host, 5)
		for {
			if e = p.nodes.check(); e != nil {
				t.Fatal(e)
			}
			conn, e := net.DialTimeout("tcp", addr, 200*time.Millisecond)
			if e == nil {
				conn.Close()
				break
			}
			if time.Since(cut) > 30*time.Second {
				t.Fatal(addr, e)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	t.Logf("remote voters %v total %v release through three listeners %v", hosts, time.Since(start), time.Since(cut))
	client := connectVoter(t, "1")
	if _, e := client.query("INSERT INTO dev_local (id,kind) VALUES ('new','replicated')"); e != nil {
		t.Fatal(e)
	}
	checkVoterRows(t, client)
	if e := os.WriteFile("/tmp/voter-ready", nil, 0600); e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, e := os.Stat("/tmp/voter-verified"); e == nil {
			break
		}
		if e := p.nodes.check(); e != nil {
			t.Fatal(e)
		}
		if time.Now().After(deadline) {
			t.Fatal("remote verification timed out")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func connectVoter(t *testing.T, number string) *devPGConn {
	t.Helper()
	address := "127.0.0.1:2543" + number
	deadline := time.Now().Add(30 * time.Second)
	for {
		conn, e := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if e == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(e)
		}
		time.Sleep(100 * time.Millisecond)
	}
	start := time.Now()
	c := dialDevPG(t, address)
	t.Logf("SQL handshake %s", time.Since(start))
	t.Cleanup(c.close)
	return c
}

func checkVoterRows(t *testing.T, c *devPGConn) {
	t.Helper()
	for _, q := range []struct{ id, kind string }{{"a", "v32"}, {"x", "y"}, {"new", "replicated"}, {"b0000", "split"}, {"b4095", "split"}, {"b8191", "split"}} {
		if q.kind == "split" && os.Getenv("VIBEDB_TEST_VOTER_FAULT") != "split" {
			continue
		}
		if q.id == "new" && os.Getenv("VIBEDB_LOST_ACK") == "1" {
			continue
		}
		rows, e := c.query("SELECT kind FROM dev_local WHERE id = '" + q.id + "'")
		if e != nil || len(rows) != 1 || len(rows[0]) != 1 || (rows[0][0] != q.kind && rows[0][0] != fmt.Sprintf("%q", q.kind)) {
			t.Fatalf("id %s: %v %v", q.id, rows, e)
		}
	}
}

// A standby must keep its SQL listener closed until it can prove the
// ownership decision. A timeout or routing error is inconclusive.
func TestRemoteVoterFenced(t *testing.T) {
	id := os.Getenv("VIBEDB_VERIFY_NODE")
	if id != "2" && id != "3" {
		t.Skip("requires remote promotion test")
	}
	address := "127.0.0.1:2543" + id
	until := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			t.Fatalf("voter %s accepted SQL before ledger recovery", id)
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatal(err)
		}
		if time.Now().After(until) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The Linux containers share a host clock. Start sampling before the
// publisher releases, independent of how long candidate removal takes.
func TestRemoteVoterFirstRead(t *testing.T) {
	id := os.Getenv("VIBEDB_VERIFY_NODE")
	if id != "2" && id != "3" {
		t.Skip("requires remote promotion test")
	}
	addr := "127.0.0.1:2543" + id
	if err := os.WriteFile("/tmp/sampling", nil, 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if !errors.Is(err, syscall.ECONNREFUSED) || time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	c := dialDevPG(t, addr)
	defer c.close()
	rows, err := c.query("SELECT kind FROM dev_local WHERE id = 'a'")
	end := time.Now()
	if err != nil || len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "v32" && rows[0][0] != `"v32"` {
		t.Fatal(rows, err)
	}
	t.Logf("first-read-ns %d", end.UnixNano())
}

func TestCheckRemoteVoterSQL(t *testing.T) {
	id := os.Getenv("VIBEDB_VERIFY_NODE")
	if id != "2" && id != "3" {
		t.Skip("requires remote promotion test")
	}
	start := time.Now()
	c := connectVoter(t, id)
	connected := time.Now()
	checkVoterRows(t, c)
	checked := time.Now()
	defer func() {
		t.Logf("voter %s connect %s, source reads %s, survivor SQL %s", id, connected.Sub(start), checked.Sub(connected), time.Since(checked))
	}()
	if os.Getenv("VIBEDB_VERIFY_SURVIVORS") == "1" {
		if id == "2" {
			if _, err := c.query("INSERT INTO dev_local (id,kind) VALUES ('survivor','committed')"); err != nil {
				t.Fatal(err)
			}
		}
		rows, e := c.query("SELECT kind FROM dev_local WHERE id = 'survivor'")
		if e != nil || len(rows) != 1 || len(rows[0]) != 1 || (rows[0][0] != "committed" && rows[0][0] != `"committed"`) {
			t.Fatal(rows, e)
		}
	}
}

func TestVoterHostValidation(t *testing.T) {
	t.Setenv(launchEnv, "/run/launch")
	for _, bad := range []string{"10.1.1.1:2000", "10.1.1.1:2000,10.1.1.1:3000,10.1.1.3:2000", "127.0.0.1:2000,10.1.1.2:3000,10.1.1.3:2000", "10.1.1.1:65531,10.1.1.2:3000,10.1.1.3:2000"} {
		t.Setenv(voterEnv, bad)
		if _, e := promotionHosts(); e == nil {
			t.Fatal(bad)
		}
	}
	t.Setenv(voterEnv, "10.1.1.1:2000,10.1.1.2:2000,10.1.1.3:2000")
	if physicalAddressValidator(t.TempDir())("10.1.1.2:2005") {
		t.Fatal("unrelated cluster admitted private address")
	}
	_, placement, err := readVoterPlacement()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(voterEnv, "10.1.1.1:2000,10.1.1.2:3000,10.1.1.4:2000")
	for _, invalid := range []string{"10.1.1.2:02005", "10.1.1.2:1999", "10.1.1.2:3000", "10.1.1.4:2000", "10.1.1.2:2006"} {
		if placement.allows(invalid) {
			t.Fatal(invalid)
		}
	}
	if !placement.allows("10.1.1.2:2005") || !placement.allows("127.0.0.1:2006") {
		t.Fatal("voter port bounds")
	}
}

func TestVoterRejectsUnsafeSeed(t *testing.T) {
	for _, name := range []string{"node-1-key.pem", "node-3-key.pem", "node-7-key.pem", "node-2/../node-1-key.pem", "../outside", "/tmp/outside", ".promotion/job", "node-2/../../outside"} {
		var raw bytes.Buffer
		tw := tar.NewWriter(&raw)
		if e := tw.WriteHeader(&tar.Header{Name: name, Mode: 0600}); e != nil {
			t.Fatal(e)
		}
		if e := tw.Close(); e != nil {
			t.Fatal(e)
		}
		if e := readVoterFiles(&raw, t.TempDir(), 2); e == nil || e.Error() != "invalid promotion seed entry" {
			t.Fatal(name)
		}
	}
}
func voterFixture(t testing.TB) (string, devClusterManifest) {
	t.Helper()
	src := t.TempDir()
	put := func(name string) string {
		p := filepath.Join(src, name)
		if e := os.MkdirAll(filepath.Dir(p), 0700); e != nil {
			t.Fatal(e)
		}
		if e := os.WriteFile(p, []byte(name), 0600); e != nil {
			t.Fatal(e)
		}
		return p
	}
	node := devPhysicalNode{Certificate: put("node-2-cert.pem"), Key: put("node-2-key.pem"), GatewayCertificate: put("node-5-cert.pem"), GatewayKey: put("node-5-key.pem"), ServeManifest: put("node-2/serve-rf3.vibejson")}
	c := devClusterManifest{CatalogPath: put("catalog.vibejson"), Roots: put("roots.pem"), AuthorizationPolicy: put("authorization-policy.vibejson"), DurableAckKey: put("durable-ack-key"), NodeManifests: []devPhysicalNode{{}, node, {}}}
	for _, name := range []string{"node-2-replica-control.vibejson", "initial-node-directory.vibejson", "catalog-genesis-node-2.vibejson", "node-2/group-1/member.vdb", "node-3-key.pem", "node-7-key.pem", "node-1/group-1/member.vdb"} {
		put(name)
	}
	if e := os.MkdirAll(filepath.Join(src, "node-2/group-1/split-runtime"), 0700); e != nil {
		t.Fatal(e)
	}
	return src, c
}
func BenchmarkVoterSeedStream(b *testing.B) {
	src, c := voterFixture(b)
	const size = 1 << 20
	if e := os.Truncate(filepath.Join(src, "node-2/group-1/member.vdb"), size); e != nil {
		b.Fatal(e)
	}
	b.SetBytes(size)
	b.ReportAllocs()
	for b.Loop() {
		if e := writeVoterFiles(io.Discard, src, c, 1); e != nil {
			b.Fatal(e)
		}
	}
}
func TestVoterSeedScope(t *testing.T) {
	src, c := voterFixture(t)
	dest := t.TempDir()
	var stream bytes.Buffer
	if e := writeVoterFiles(&stream, src, c, 1); e != nil {
		t.Fatal(e)
	}
	stream.WriteByte('G')
	if e := readVoterFiles(&stream, dest, 2); e != nil {
		t.Fatal(e)
	}
	if d, e := os.Stat(filepath.Join(dest, "node-2/group-1/split-runtime")); e != nil || !d.IsDir() {
		t.Fatal("missing empty runtime directory", e)
	}
	if stream.String() != "G" {
		t.Fatal("consumed gate")
	}
	for _, name := range []string{"node-2/group-1/member.vdb", "node-2-key.pem", "node-5-key.pem", "node-2/serve-rf3.vibejson"} {
		b, e := os.ReadFile(filepath.Join(dest, name))
		if e != nil || string(b) != name {
			t.Fatal(name, e)
		}
	}
	for _, name := range []string{"node-1", "node-3-key.pem", "node-7-key.pem"} {
		if _, e := os.Lstat(filepath.Join(dest, name)); !os.IsNotExist(e) {
			t.Fatal(name, e)
		}
	}
}

func TestVoterSenderRejectsLinkedKey(t *testing.T) {
	src, c := voterFixture(t)
	key := c.NodeManifests[1].Key
	if err := os.Remove(key); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(c.Roots, key); err != nil {
		t.Skip(err)
	}
	if err := writeVoterFiles(io.Discard, src, c, 1); err == nil {
		t.Fatal("followed linked key")
	}
}

func TestVoterRestartReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipt")
	sum := [32]byte{1}
	for range 2 {
		if err := confirmVoterReceipt(path, sum); err != nil {
			t.Fatal(err)
		}
	}
	if confirmVoterReceipt(path, [32]byte{2}) == nil {
		t.Fatal("replaced existing identity")
	}
	if err := confirmVoterReceipt(path, sum); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, sum[:31], 0600); err != nil {
		t.Fatal(err)
	}
	if confirmVoterReceipt(path, sum) == nil {
		t.Fatal("accepted truncated receipt")
	}
}

func TestVoterRestartFinalCut(t *testing.T) {
	seed := dbimage.Job{ID: "a", Online: "base", Phase: "prepared", RaftTail: true, Schemas: []string{"items"}}
	active := seed
	active.CaughtUp = "final"
	active.Phase = "active"
	if !voterCanResume(&seed, &active) || !voterCanResume(&active, &active) {
		t.Fatal("rejected valid resume")
	}
	if voterCanResume(&active, &seed) {
		t.Fatal("regressed to prepared")
	}
	other := active
	other.CaughtUp = "different"
	if voterCanResume(&active, &other) {
		t.Fatal("changed final cut")
	}
	other = active
	other.Schemas = []string{"other"}
	if voterCanResume(&seed, &other) {
		t.Fatal("substituted schema")
	}
}

func promotionTestOwner(t *testing.T, root string) string {
	t.Helper()
	matches, e := filepath.Glob(filepath.Join(root, "rf3-*"))
	if e != nil || len(matches) != 1 {
		t.Fatal(matches, e)
	}
	job, e := dbimage.ReadJob(matches[0])
	if e != nil || job.Phase != "prepared" {
		t.Fatal(job.Phase, e)
	}
	return job.ID
}

func BenchmarkVoterPlacementValidation(b *testing.B) {
	b.Setenv(launchEnv, "/run/launch")
	b.Setenv(voterEnv, "10.1.1.1:2000,10.1.1.2:3000,10.1.1.3:65530")
	hosts, err := promotionHosts()
	if err != nil {
		b.Fatal(err)
	}
	var listeners [18]string
	for i, base := range hosts {
		for offset := range 6 {
			listeners[i*6+offset] = voterAddress(base, offset)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		_, placement, err := readVoterPlacement()
		if err != nil {
			b.Fatal(err)
		}
		for _, listener := range listeners {
			if !placement.allows(listener) {
				b.Fatal(listener)
			}
		}
	}
}

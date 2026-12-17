package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func snapshotTestVersion(t testing.TB, root string, data []byte) string {
	t.Helper()
	digest := sha256.Sum256(data)
	if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("%x.blob", digest)), data, 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(snapshotManifest{1, map[string][32]byte{"data.vdb": digest}})
	if err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%x", sha256.Sum256(raw))
	if err = publishSnapshot(root, id, raw); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestSnapshotPeer(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	path, _ := promotionFixture(t, t.TempDir())
	first, err := saveSnapshot(path, src)
	if err != nil {
		t.Fatal(err)
	}
	h := snapshotHandler(src, "key")
	var broken atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if broken.Load() && r.URL.Query().Get("base") != "" {
			w.Header().Set("Vibedb-Delta", "1")
			w.Write([]byte("torn"))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		h.ServeHTTP(w, r)
	}))
	defer server.Close()
	p := snapshotPeer{server.URL, "wrong", server.Client()}
	if _, err = p.pull(t.Context(), dst); err == nil {
		t.Fatal("missing authentication")
	}
	p.token = "key"
	if _, err = p.get(t.Context(), ".supervisor.lock"); err == nil {
		t.Fatal("served private metadata")
	}
	if got, e := p.pull(t.Context(), dst); e != nil || got != first {
		t.Fatal(got, e)
	}
	localExec(t, path, "INSERT INTO dev_local (id,kind) VALUES ('c','b')")
	next, err := saveSnapshot(path, src)
	if err != nil || next == first {
		t.Fatal(err)
	}
	broken.Store(true)
	if _, err = p.pull(t.Context(), dst); err == nil {
		t.Fatal("accepted interrupted delta")
	}
	if b, e := os.ReadFile(filepath.Join(dst, "CURRENT")); e != nil || string(b) != first {
		t.Fatal("lost prior version", e)
	}
	broken.Store(false)
	if got, e := p.pull(t.Context(), dst); e != nil || got != next {
		t.Fatal(got, e)
	}
	for _, id := range []string{first, next} {
		if err = restoreSnapshot(dst, id, filepath.Join(t.TempDir(), "clone")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSnapshotMissingBaseAndCorruption(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	first := snapshotTestVersion(t, src, []byte("original"))
	server := httptest.NewTLSServer(snapshotHandler(src, "key"))
	defer server.Close()
	p := snapshotPeer{server.URL, "key", server.Client()}
	if _, err := p.pull(t.Context(), dst); err != nil {
		t.Fatal(err)
	}
	// A publisher may no longer retain the receiver's base. Fall back
	// to the full blob, but never trust a complete HTTP response alone.
	if err := os.Remove(filepath.Join(src, fmt.Sprintf("%x.blob", sha256.Sum256([]byte("original"))))); err != nil {
		t.Fatal(err)
	}
	data := []byte("replacement")
	next := snapshotTestVersion(t, src, data)
	file := filepath.Join(src, fmt.Sprintf("%x.blob", sha256.Sum256(data)))
	if err := os.WriteFile(file, []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.pull(t.Context(), dst); err == nil {
		t.Fatal("accepted corrupt object")
	}
	if b, e := os.ReadFile(filepath.Join(dst, "CURRENT")); e != nil || string(b) != first {
		t.Fatal("lost prior version", e)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := p.pull(t.Context(), dst); err != nil || got != next {
		t.Fatal(got, err)
	}
}

func TestSnapshotTakeover(t *testing.T) {
	if url := os.Getenv("VIBEDB_TEST_SNAPSHOT_ORIGIN"); url != "" {
		args := os.Args[len(os.Args)-2:]
		der, err := os.ReadFile(args[1])
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		pool := x509.NewCertPool()
		pool.AddCert(cert)
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
		t.Fatal(watchSnapshots(t.Context(), args[0], "", snapshotPeer{url, "key", client}, 20*time.Millisecond, func(string) {}))
	}
	root, src := t.TempDir(), t.TempDir()
	first := snapshotTestVersion(t, src, []byte("first"))
	server := httptest.NewTLSServer(snapshotHandler(src, "key"))
	defer server.Close()
	p := snapshotPeer{server.URL, "key", server.Client()}
	start := func() (context.CancelFunc, chan error) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- watchSnapshots(ctx, root, "", p, 20*time.Millisecond, func(string) {}) }()
		return cancel, done
	}
	wait := func(id string) {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if b, _ := os.ReadFile(filepath.Join(root, "CURRENT")); string(b) == id {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("missing snapshot", id)
	}
	ca := filepath.Join(t.TempDir(), "publisher.der")
	if err := os.WriteFile(ca, server.Certificate().Raw, 0600); err != nil {
		t.Fatal(err)
	}
	leader := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSnapshotTakeover$", "--", root, ca)
	leader.Env = append(os.Environ(), "VIBEDB_TEST_SNAPSHOT_ORIGIN="+server.URL)
	leader.Stderr = os.Stderr
	if err := leader.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if leader.ProcessState == nil {
			_ = leader.Process.Kill()
			_ = leader.Wait()
		}
	}()
	wait(first)
	finish, standby := start()
	select {
	case e := <-standby:
		t.Fatal("standby exited", e)
	case <-time.After(60 * time.Millisecond):
	}
	if err := leader.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := leader.Wait(); err == nil {
		t.Fatal("leader unexpectedly completed")
	}
	wait(snapshotTestVersion(t, src, []byte("second")))
	wait(snapshotTestVersion(t, src, []byte("third")))
	finish()
	if e := <-standby; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if err := bindSnapshotSource(root, "", "https://other", time.Second); err == nil {
		t.Fatal("source changed")
	}
}

func TestSnapshotDelta(t *testing.T) {
	before := make([]byte, 16*snapshotBlock)
	after := bytes.Clone(before)
	after[7*snapshotBlock] = 1
	for _, next := range [][]byte{after, after[:123], append(bytes.Clone(after), 1, 2), nil} {
		var stream bytes.Buffer
		if err := writeSnapshotDelta(t.Context(), &stream, bytes.NewReader(next), bytes.NewReader(before)); err != nil {
			t.Fatal(err)
		}
		if stream.Len() > snapshotBlock+40 {
			t.Fatal("sent unchanged blocks", stream.Len())
		}
		path := filepath.Join(t.TempDir(), "data")
		if err := os.WriteFile(path, before, 0600); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if err = errors.Join(applySnapshotDelta(f, &stream, make([]byte, snapshotBlock)), f.Close()); err != nil {
			t.Fatal(err)
		}
		if got, e := os.ReadFile(path); e != nil || !bytes.Equal(got, next) {
			t.Fatal("bad delta", e)
		}
	}
}

func BenchmarkSnapshotPeer(b *testing.B) {
	src := b.TempDir()
	data := make([]byte, 1<<20)
	first := snapshotTestVersion(b, src, data)
	data[100] = 1
	next := snapshotTestVersion(b, src, data)
	server := httptest.NewTLSServer(snapshotHandler(src, "key"))
	defer server.Close()
	p := snapshotPeer{server.URL, "key", server.Client()}
	for _, mode := range []string{"Cold", "Unchanged", "Delta"} {
		b.Run(mode, func(b *testing.B) {
			dst := b.TempDir()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				if mode != "Unchanged" || i == 0 {
					if err := os.RemoveAll(dst); err != nil {
						b.Fatal(err)
					}
					if err := os.Mkdir(dst, 0700); err != nil {
						b.Fatal(err)
					}
					if mode != "Cold" {
						id := next
						if mode == "Delta" {
							id = first
						}
						if e := replaceDevFile(filepath.Join(src, "CURRENT"), []byte(id)); e != nil {
							b.Fatal(e)
						}
						if _, e := p.pull(b.Context(), dst); e != nil {
							b.Fatal(e)
						}
					}
					if e := replaceDevFile(filepath.Join(src, "CURRENT"), []byte(next)); e != nil {
						b.Fatal(e)
					}
				}
				b.StartTimer()
				if got, e := p.pull(b.Context(), dst); e != nil || got != next {
					b.Fatal(got, e)
				}
				if mode == "Cold" {
					b.SetBytes(int64(len(data)))
				}
			}
		})
	}
}

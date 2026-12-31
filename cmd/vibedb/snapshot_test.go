package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestSnapshotVersions(t *testing.T) {
	dir := t.TempDir()
	path, _ := promotionFixture(t, dir)
	root := filepath.Join(dir, "archive")
	first, err := saveSnapshot(path, root)
	if err != nil {
		t.Fatal(err)
	}
	again, err := saveSnapshot(path, root)
	if err != nil || again != first {
		t.Fatal("unstable snapshot", again, first, err)
	}
	localExec(t, path, "INSERT INTO dev_local (id,kind) VALUES ('c','b')")
	next, err := saveSnapshot(path, root)
	if err != nil || first == next {
		t.Fatal(err)
	}
	for version, n := range map[string]int{first: 1, "": 2} {
		dst := filepath.Join(dir, "restore"+version)
		if err = snapshot.Restore(root, version, dst); err != nil {
			t.Fatal(err)
		}
		if err = snapshot.Restore(root, version, dst); err == nil {
			t.Fatal("overwrite")
		}
		clone := filepath.Join(dst, "data.vdb")
		db, e := sqldriver.Open(clone)
		if e != nil {
			t.Fatal(e)
		}
		s, e := db.NewSession(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		c, e := s.Query(t.Context(), "SELECT id FROM dev_local WHERE kind = 'b'")
		if e != nil {
			t.Fatal(e)
		}
		count := 0
		for c.Next() {
			count++
		}
		if count != n {
			t.Fatal(count, n)
		}
		c.Close()
		s.Close()
		db.Close()
		localExec(t, clone, "INSERT INTO dev_local (id,kind) VALUES ('new','clone')")
	}
	files, _ := filepath.Glob(filepath.Join(root, "*.blob"))
	for _, file := range files {
		if err = os.WriteFile(file, []byte("torn"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	dst := filepath.Join(dir, "bad")
	if err = snapshot.Restore(root, "", dst); err == nil {
		t.Fatal("accepted damaged backup")
	}
	if _, err = os.Stat(dst); !os.IsNotExist(err) {
		t.Fatal("published partial restore")
	}
}

func BenchmarkSnapshot(b *testing.B) {
	dir := b.TempDir()
	src, _ := benchmarkSource(b, dir)
	root := filepath.Join(dir, "archive")
	if _, err := saveSnapshot(src, root); err != nil {
		b.Fatal(err)
	}
	b.Run("save", func(b *testing.B) {
		for b.Loop() {
			if _, err := saveSnapshot(src, b.TempDir()); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("sync", func(b *testing.B) {
		for b.Loop() {
			if _, err := saveSnapshot(src, root); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("restore", func(b *testing.B) {
		for b.Loop() {
			if err := snapshot.Restore(root, "", filepath.Join(b.TempDir(), "copy")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestSnapshotRefusesBusyOrForeignDirectory(t *testing.T) {
	dir := t.TempDir()
	src, _ := promotionFixture(t, dir)
	db, err := sqldriver.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "repo")
	if _, err = saveSnapshot(src, root); err == nil {
		t.Fatal("captured busy database")
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(root, "CURRENT")); !os.IsNotExist(err) {
		t.Fatal("published incomplete version")
	}
	if _, err = saveSnapshot(src, dir); err == nil {
		t.Fatal("used non-repository")
	}
}

func saveSnapshot(src, root string) (string, error) {
	var result string
	err := snapshot.Source{Path: src}.Run(context.Background(), root, 0, func(id string) { result = id })
	return result, err
}

func TestServeSnapshotTLSGracefulShutdown(t *testing.T) {
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveSnapshotTLS(ctx, addr, certPath, keyPath, http.NotFoundHandler())
	}()

	// Wait briefly until the listener accepts TCP connections.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c, dialErr := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serveSnapshotTLS did not shut down after context cancellation")
	}
}

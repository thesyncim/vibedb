//go:build !norepl

package main

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Run in a fourth network namespace, independent of all three voters.
func TestPromotionControlServer(t *testing.T) {
	if os.Getenv("VIBEDB_TEST_CONTROL") != "1" {
		t.Skip("requires isolated test ledger")
	}
	cert, err := tls.LoadX509KeyPair("/tls/cert", "/tls/key")
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots.AddCert(leaf)
	l, err := tls.Listen("tcp", ":8443", &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "control"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = os.WriteFile("/tmp/listening", nil, 0600); err != nil {
		t.Fatal(err)
	}
	for {
		c, e := l.Accept()
		if e != nil {
			t.Fatal(e)
		}
		session, e := db.NewSession(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		go func(conn net.Conn, session vibedb.DB) { _ = vibedb.ServeRemote(t.Context(), conn, session) }(c, session)
	}
}

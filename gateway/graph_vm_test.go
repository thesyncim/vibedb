package gateway

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

// Each guest starts just one member of each group. The credentials are
// ephemeral and shared only inside the disconnected test network.
type graphGuest struct {
	member  int
	metrics []*raftservice.ProgressMetrics
}

func TestGraphGuestCredentials(t *testing.T) {
	dir := os.Getenv("VIBEDB_GRAPH_KEYS")
	if dir == "" {
		t.Skip("only used by the VM harness")
	}
	ca := newGatewayTLSAuthority(t)
	save := func(name string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	save("ca", ca.certificate.Raw)
	for _, id := range []byte{0, 16, 17, 18, 32, 33, 34, 48, 49, 50, 0x53} {
		k := ca.key
		if id != 0 {
			var err error
			k, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
		}
		der, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		save(strconv.Itoa(int(id)), der)
	}
}

func guestKey(t testing.TB, dir string, id byte) *ecdsa.PrivateKey {
	b, err := os.ReadFile(filepath.Join(dir, strconv.Itoa(int(id))))
	if err != nil {
		t.Fatal(err)
	}
	k, err := x509.ParseECPrivateKey(b)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func graphGuestConfig(t testing.TB, ca *gatewayTLSAuthority) *graphGuest {
	id := os.Getenv("VIBEDB_GRAPH_GUEST")
	if id == "" {
		return nil
	}
	n, err := strconv.Atoi(id)
	if err != nil || n < 1 || n > 3 {
		t.Fatal("invalid guest id")
	}
	ca.guestDir = "/keys"
	b, err := os.ReadFile(filepath.Join(ca.guestDir, "ca"))
	if err != nil {
		t.Fatal(err)
	}
	ca.certificate, err = x509.ParseCertificate(b)
	if err != nil {
		t.Fatal(err)
	}
	ca.key = guestKey(t, ca.guestDir, 0)
	ca.roots = x509.NewCertPool()
	ca.roots.AddCert(ca.certificate)
	return &graphGuest{member: n - 1}
}

func (s liveRF3BundleShardSpec) local(i int) bool { return s.guest == nil || s.guest.member == i }
func (s liveRF3BundleShardSpec) addr(i, port int) string {
	if s.guest == nil {
		return "127.0.0.1:0"
	}
	return fmt.Sprintf("192.0.2.%d:%d", i+2, port+int(s.nodeBase))
}

// Peers stay up until the benchmark finishes. Report actual authority hits
// from all leaders, including those outside the gateway process.
func (v *graphGuest) rendezvous(t testing.TB, authority bool) {
	hits := func() uint64 {
		var n uint64
		for _, m := range v.metrics {
			n += m.Snapshot().AuthorityReadHits
		}
		return n
	}
	if v.member != 0 {
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{Port: 32000})
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		ln.SetDeadline(time.Now().Add(4 * time.Minute))
		c, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(4 * time.Minute))
		var cmd string
		if _, err = fmt.Fscanln(c, &cmd); err != nil || cmd != "done" {
			t.Fatal(cmd, err)
		}
		if _, err = fmt.Fprintln(c, hits()); err != nil {
			t.Fatal(err)
		}
		return
	}
	var peers []net.Conn
	for _, addr := range []string{"192.0.2.3:32000", "192.0.2.4:32000"} {
		deadline := time.Now().Add(time.Minute)
		for {
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err == nil {
				peers = append(peers, c)
				break
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	t.Cleanup(func() {
		total := hits()
		for _, c := range peers {
			defer c.Close()
			c.SetDeadline(time.Now().Add(10 * time.Second))
			var n uint64
			if _, err := fmt.Fprintln(c, "done"); err != nil {
				t.Error(err)
				continue
			}
			if _, err := fmt.Fscanln(c, &n); err != nil {
				t.Error(err)
			}
			total += n
		}
		t.Logf("authority hits=%d", total)
		if (total > 0) != authority {
			t.Errorf("authority=%v hits=%d", authority, total)
		}
	})
}

func TestGraphGuestVoter(t *testing.T) {
	if os.Getenv("VIBEDB_GRAPH_GUEST") == "" {
		t.Skip("only used by the VM harness")
	}
	openGraphWithEdges(t, airportEdges, os.Getenv("VIBEDB_GRAPH_AUTHORITY") == "1")
}

package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/gatewayruntime"
	"github.com/thesyncim/vibedb/internal/statstatements"
)

func BenchmarkParsePrometheusLabels(b *testing.B) {
	const raw = `profile="gateway",certificate="leaf",current="1.1",min_supported="1.0",max_supported="1.1"`
	var dst promLabels
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst.index.Reset()
		dst.vals = dst.vals[:0]
		appendPrometheusLabels(&dst, raw)
		_ = dst.equal("profile", "gateway")
	}
}

func TestDoctorPrometheusLabelsZeroAlloc(t *testing.T) {
	raw := `kind="old",kind="new",profile="a\"}b\\c\nd",empty="",long="` + strings.Repeat("x", 256) + `"`
	sample, ok := parsePrometheusLine("requests{" + raw + "} 12.5 123456")
	if !ok || sample.name != "requests" || sample.value != 12.5 ||
		sample.labels.get("profile") != "a\"}b\\c\nd" || sample.labels.get("kind") != "new" ||
		!sample.labels.equal("empty", "") || !sample.labels.equal("missing", "") ||
		sample.labels.equal("missing", "new") || len(sample.labels.get("long")) != 256 {
		t.Fatal("wrong parsed metric or label value")
	}
	var labels promLabels
	if allocs := testing.AllocsPerRun(100, func() {
		labels.index.Reset()
		labels.vals = labels.vals[:0]
		appendPrometheusLabels(&labels, raw)
		if !labels.equal("kind", "new") {
			t.Fatal("lost duplicate label on reuse")
		}
	}); allocs != 0 {
		t.Fatalf("reused label parser allocated %v times per run", allocs)
	}
}

func TestClusterDoctorHealthyClusterExit0(t *testing.T) {
	now := time.Now().UTC()
	recentBackup := now.Add(-2 * time.Hour).Unix()
	validCertExpiry := now.Add(90 * 24 * time.Hour).Unix()

	makeNode := func(leaders int) *httptest.Server {
		reg := statstatements.NewRegistry(64)
		for i := 0; i < 20; i++ {
			reg.RecordQuery("prod", "app", "SELECT * FROM users WHERE id = 1", 2*time.Millisecond, 1, nil)
		}
		act := statstatements.NewActivityTracker("node")
		act.Upsert(statstatements.ActivityEntry{PID: 10, User: "app", State: "active", Query: "SELECT 1", TxAgeMs: 40})

		metricsBody := fmt.Sprintf(`# TYPE vibedb_cluster_binary_version_info gauge
vibedb_cluster_binary_version_info{current="1.1",min_supported="1.0",max_supported="1.1"} 1
vibedb_raft_leader_groups %d
vibedb_raft_groups_without_leader 0
vibedb_raft_under_replicated_groups 0
vibedb_rf3_committed_entries_total 5000
vibedb_rf3_applied_entries_total 5000
vibedb_resource_memory_bytes 268435456
vibedb_resource_memory_limit_bytes 1073741824
vibedb_memory_share_charged_bytes{share="page_cache"} 67108864
vibedb_memory_share_bytes{share="page_cache"} 268435456
vibedb_memory_shedding 0
vibedb_resource_watermark_tripped{kind="memory"} 0
vibedb_pitr_archive_lag_seconds 2
vibedb_pitr_gaps_total 0
vibedb_pitr_retention_ceiling_exceeded 0
vibedb_backup_last_success_timestamp_seconds %d
vibedb_tls_cert_not_after_seconds{profile="gateway",certificate="leaf"} %d
`, leaders, recentBackup, validCertExpiry)

		mux := http.NewServeMux()
		gatewayruntime.RegisterDebugObservabilityRoutes(mux, gatewayruntime.DebugObservabilityConfig{
			NodeName:   "gw",
			Statements: reg,
			Activity:   act,
		})
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
		mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		})
		mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			_, _ = w.Write([]byte(metricsBody))
		})
		return httptest.NewServer(mux)
	}

	n1 := makeNode(4)
	defer n1.Close()
	n2 := makeNode(4)
	defer n2.Close()
	n3 := makeNode(4)
	defer n3.Close()

	// 1. Human-readable output.
	var stdout, stderr bytes.Buffer
	code := runClusterDoctorTo([]string{
		"--endpoints", strings.Join([]string{n1.URL, n2.URL, n3.URL}, ","),
		"--timeout", "2s",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("healthy cluster exit = %d, want 0\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "VibeDB Cluster Doctor — OK") {
		t.Fatalf("unexpected text output:\n%s", stdout.String())
	}

	// 2. JSON output.
	stdout.Reset()
	stderr.Reset()
	code = runClusterDoctorTo([]string{
		"--endpoints", strings.Join([]string{n1.URL, n2.URL, n3.URL}, ","),
		"--json",
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("healthy JSON exit = %d, want 0\n%s", code, stdout.String())
	}
	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("invalid JSON output: %v\n%s", err, stdout.String())
	}
	if report.Overall != DoctorOK || report.ExitCode != 0 || report.Counts.Warn != 0 || report.Counts.Crit != 0 {
		t.Fatalf("unexpected healthy report: %+v", report)
	}
	// Verify all 8 check families are represented.
	seenChecks := map[string]bool{}
	for _, f := range report.Findings {
		seenChecks[f.Check] = true
	}
	for _, want := range []string{
		"endpoint_health", "raft_quorum", "leader_balance", "version_skew",
		"memory_pagecache", "wal_backup", "tls_cert_expiry", "query_health",
	} {
		if !seenChecks[want] {
			t.Fatalf("missing check %q in report findings: %v", want, seenChecks)
		}
	}
}

func TestClusterDoctorDegradedQuorumSkewMemoryWALAndSlowQueries(t *testing.T) {
	now := time.Now().UTC()
	staleBackup := now.Add(-60 * time.Hour).Unix()

	reg := statstatements.NewRegistry(64)
	for i := 0; i < 15; i++ {
		var err error
		if i < 5 {
			err = errors.New("lock timeout")
		}
		reg.RecordQuery("prod", "app", "UPDATE orders SET status = 2 WHERE id = 1", 80*time.Millisecond, 1, err)
	}
	act := statstatements.NewActivityTracker("gw-1")
	act.Upsert(statstatements.ActivityEntry{
		PID: 999, User: "migrator", State: "idle in transaction", Query: "ALTER TABLE big ...", TxAgeMs: 45_000, WaitEvent: "ClientRead",
	})

	degradedNode := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.WriteHeader(http.StatusOK)
		case "/readyz":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready","reason":"draining"}`))
		case "/metrics":
			fmt.Fprintf(w, `vibedb_cluster_binary_version_info{current="1.0",min_supported="1.0",max_supported="1.1"} 1
vibedb_raft_leader_groups 10
vibedb_raft_groups_without_leader 1
vibedb_raft_under_replicated_groups 2
vibedb_resource_memory_bytes 980000000
vibedb_resource_memory_limit_bytes 1000000000
vibedb_memory_shedding 1
vibedb_pitr_archive_lag_seconds 420
vibedb_pitr_gaps_total 1
vibedb_backup_last_success_timestamp_seconds %d
`, staleBackup)
		default:
			gatewayruntime.NewDebugObservabilityHandler(gatewayruntime.DebugObservabilityConfig{
				NodeName:   "gw-1",
				Statements: reg,
				Activity:   act,
			}).ServeHTTP(w, r)
		}
	}))
	defer degradedNode.Close()

	// Second node running newer version 1.1 and holding 0 leaders -> triggers version_skew + leader_balance skew.
	peerNode := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz", "/readyz":
			w.WriteHeader(http.StatusOK)
		case "/metrics":
			fmt.Fprint(w, `vibedb_cluster_binary_version_info{current="1.1",min_supported="1.0",max_supported="1.1"} 1
vibedb_raft_leader_groups 0
`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerNode.Close()

	var stdout, stderr bytes.Buffer
	code := runClusterDoctorTo([]string{
		"--gateways", degradedNode.URL,
		"--shards", degradedNode.URL + "," + peerNode.URL,
		"--json",
	}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("degraded cluster exit = %d, want 2\n%s", code, stdout.String())
	}

	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal report: %v\n%s", err, stdout.String())
	}
	if report.Overall != DoctorCRIT {
		t.Fatalf("overall = %s, want CRIT", report.Overall)
	}

	byCheck := map[string][]DoctorFinding{}
	for _, f := range report.Findings {
		byCheck[f.Check] = append(byCheck[f.Check], f)
	}

	assertCheckStatus := func(check string, want DoctorStatus) {
		t.Helper()
		for _, f := range byCheck[check] {
			if f.Status == want {
				return
			}
		}
		t.Fatalf("check %q did not produce %s finding; got: %+v", check, want, byCheck[check])
	}

	assertCheckStatus("endpoint_health", DoctorWARN) // /readyz 503 draining
	assertCheckStatus("raft_quorum", DoctorCRIT)     // group without leader
	assertCheckStatus("leader_balance", DoctorWARN)  // 10 vs 0 leaders across 2 nodes
	assertCheckStatus("version_skew", DoctorWARN)    // compatible 1.0 + 1.1 skew
	assertCheckStatus("memory_pagecache", DoctorCRIT)
	assertCheckStatus("wal_backup", DoctorCRIT)
	assertCheckStatus("query_health", DoctorCRIT) // stuck 45s tx + 33% error rate
}

func TestClusterDoctorIncompatibleVersionSkewIsCrit(t *testing.T) {
	makeVerNode := func(cur, minS, maxS string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/metrics" {
				fmt.Fprintf(w, "vibedb_cluster_binary_version_info{current=%q,min_supported=%q,max_supported=%q} 1\n", cur, minS, maxS)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
	}
	n1 := makeVerNode("1.0", "1.0", "1.0")
	defer n1.Close()
	n2 := makeVerNode("2.0", "2.0", "2.0")
	defer n2.Close()

	var stdout, stderr bytes.Buffer
	code := runClusterDoctorTo([]string{"--shards", n1.URL + "," + n2.URL, "--json"}, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("incompatible version exit = %d, want 2\n%s", code, stdout.String())
	}
	var report DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	foundCrit := false
	for _, f := range report.Findings {
		if f.Check == "version_skew" && f.Status == DoctorCRIT {
			foundCrit = true
		}
	}
	if !foundCrit {
		t.Fatalf("expected version_skew CRIT, got findings: %+v", report.Findings)
	}
}

func TestClusterDoctorTLSCertExpiryWarnCritAndExpired(t *testing.T) {
	now := time.Now().UTC()
	caCert, caKey, caPEM := generateTestCA(t, now.Add(-time.Hour), now.Add(365*24*time.Hour))
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0600); err != nil {
		t.Fatal(err)
	}

	startTLSServer := func(notBefore, notAfter time.Time) *httptest.Server {
		leafTLS := generateSignedServerCert(t, caCert, caKey, notBefore, notAfter)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/metrics" {
				fmt.Fprint(w, "vibedb_cluster_binary_version_info{current=\"1.1\",min_supported=\"1.0\",max_supported=\"1.1\"} 1\n")
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{leafTLS},
		}
		srv.StartTLS()
		return srv
	}

	// 1. Healthy cert (valid 90 days) -> OK (0)
	healthySrv := startTLSServer(now.Add(-time.Hour), now.Add(90*24*time.Hour))
	defer healthySrv.Close()

	// 2. Near-expiry 90-day cert (15 days < 30 days warn threshold) -> WARN (1)
	warnSrv := startTLSServer(now.Add(-75*24*time.Hour), now.Add(15*24*time.Hour))
	defer warnSrv.Close()

	// 3. Critical near-expiry 90-day cert (3 days < 7 days crit threshold) -> CRIT (2)
	critSrv := startTLSServer(now.Add(-87*24*time.Hour), now.Add(3*24*time.Hour))
	defer critSrv.Close()

	// 4. Already expired cert (expired 2 hours ago) -> CRIT (2)
	expiredSrv := startTLSServer(now.Add(-48*time.Hour), now.Add(-2*time.Hour))
	defer expiredSrv.Close()

	cases := []struct {
		name          string
		url           string
		insecure      bool
		wantExit      int
		wantTLSStatus DoctorStatus
		wantSubstr    string
	}{
		{"valid_90d", healthySrv.URL, false, 0, DoctorOK, "valid for"},
		{"near_expiry_15d", warnSrv.URL, false, 1, DoctorWARN, "expires in"},
		{"critical_3d", critSrv.URL, false, 2, DoctorCRIT, "expires in"},
		{"expired_strict", expiredSrv.URL, false, 2, DoctorCRIT, "EXPIRED"},
		{"expired_insecure_inspect", expiredSrv.URL, true, 2, DoctorCRIT, "EXPIRED"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--shards", tc.url, "--ca-cert", caFile, "--json"}
			if tc.insecure {
				args = append(args, "--insecure-skip-verify")
			}
			var stdout, stderr bytes.Buffer
			code := runClusterDoctorTo(args, &stdout, &stderr)
			if code != tc.wantExit {
				t.Fatalf("exit = %d, want %d\nstdout:\n%s\nstderr:\n%s", code, tc.wantExit, stdout.String(), stderr.String())
			}
			var report DoctorReport
			if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
				t.Fatalf("bad JSON: %v\n%s", err, stdout.String())
			}
			found := false
			for _, f := range report.Findings {
				if f.Check == "tls_cert_expiry" {
					found = true
					if f.Status != tc.wantTLSStatus || !strings.Contains(f.Summary, tc.wantSubstr) {
						t.Fatalf("tls_cert_expiry = %+v, want status=%s summary containing %q", f, tc.wantTLSStatus, tc.wantSubstr)
					}
				}
			}
			if !found {
				t.Fatalf("missing tls_cert_expiry finding in %+v", report.Findings)
			}
		})
	}
}

func TestClusterDoctorClusterRootDiscoveryAndCLIValidation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	root := t.TempDir()
	epRaw, err := json.Marshal(doctorClusterRootEndpoints{
		Endpoints: []string{srv.URL},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "doctor-endpoints.json"), epRaw, 0600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := runClusterDoctorTo([]string{"--cluster-root", root, "--json"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("cluster-root doctor exit = %d, want 0\n%s\n%s", code, stdout.String(), stderr.String())
	}

	// Missing targets returns exit 2.
	stdout.Reset()
	stderr.Reset()
	if code := runClusterDoctorTo(nil, &stdout, &stderr); code != 2 {
		t.Fatalf("missing targets exit = %d, want 2", code)
	}
}

func generateTestCA(t *testing.T, notBefore, notAfter time.Time) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "vibedb-test-ca"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return cert, key, pemBytes
}

func generateSignedServerCert(t *testing.T, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, notBefore, notAfter time.Time) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "vibedb-test-node"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der, caCert.Raw},
		PrivateKey:  key,
	}
}

// TestClusterDoctorTLSExpiryScalesToCertificateLifetime feeds the exported
// expiry gauges of plain-HTTP loopback endpoints, the path a local
// development cluster takes. A certificate issued for 30 days an hour ago
// is healthy; the absolute thresholds still apply when a node exports no
// not_before gauge.
func TestClusterDoctorTLSExpiryScalesToCertificateLifetime(t *testing.T) {
	now := time.Now().UTC()
	opts := doctorOptions{tlsWarnDays: 30, tlsCritDays: 7}
	probe := func(notBefore, notAfter time.Time) targetProbe {
		body := fmt.Sprintf("vibedb_tls_cert_not_after_seconds{profile=\"node\",certificate=\"leaf\"} %d\n", notAfter.Unix())
		if !notBefore.IsZero() {
			body += fmt.Sprintf("vibedb_tls_cert_not_before_seconds{profile=\"node\",certificate=\"leaf\"} %d\n", notBefore.Unix())
		}
		return targetProbe{target: doctorTarget{URL: "http://127.0.0.1:1"}, isLoopback: true, metrics: parsePrometheusText([]byte(body))}
	}
	cases := []struct {
		name                string
		notBefore, notAfter time.Time
		want                DoctorStatus
	}{
		{"fresh_30d", now.Add(-time.Hour), now.Add(30*24*time.Hour - time.Hour), DoctorOK},
		{"30d_two_thirds_used", now.Add(-21 * 24 * time.Hour), now.Add(9 * 24 * time.Hour), DoctorWARN},
		{"30d_last_tenth", now.Add(-28 * 24 * time.Hour), now.Add(2 * 24 * time.Hour), DoctorCRIT},
		{"1y_15d_left", now.Add(-350 * 24 * time.Hour), now.Add(15 * 24 * time.Hour), DoctorWARN},
		{"no_not_before_15d_left", time.Time{}, now.Add(15 * 24 * time.Hour), DoctorWARN},
		{"no_not_before_3d_left", time.Time{}, now.Add(3 * 24 * time.Hour), DoctorCRIT},
	}
	for _, tc := range cases {
		f := checkTLSCertExpiry(probe(tc.notBefore, tc.notAfter), opts, now)
		if f.Status != tc.want {
			t.Errorf("%s: tls_cert_expiry = %+v, want %s", tc.name, f, tc.want)
		}
	}
}

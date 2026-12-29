//go:build noext

package gatewayruntime

import (
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb-ext/statstatements"
	"github.com/thesyncim/vibedb/pgwire"
)

func TestNoextObservabilityClusterAggregationLocalOnly(t *testing.T) {
	reg := statstatements.NewRegistry(16)
	reg.RecordQuery("prod", "app", "SELECT 1", 5*time.Millisecond, 1, nil)

	act := statstatements.NewActivityTracker("gw-local")
	act.Upsert(statstatements.ActivityEntry{PID: 42, User: "app", State: "active", Query: "SELECT 1"})

	const peer = "http://127.0.0.1:19999"
	handler := NewDebugObservabilityHandler(DebugObservabilityConfig{
		NodeName:     "gw-local",
		Statements:   reg,
		Activity:     act,
		PeerGateways: []string{peer + "/"},
	})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_statements?cluster=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stat_statements HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var stmtResp StatStatementsHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &stmtResp); err != nil {
		t.Fatal(err)
	}
	if stmtResp.Count != 1 {
		t.Fatalf("stat_statements count = %d, want 1", stmtResp.Count)
	}
	if got := stmtResp.NodeErrors[peer]; !strings.Contains(got, "noext") {
		t.Fatalf("stat_statements NodeErrors[%q] = %q, want noext error", peer, got)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/v1/stat_activity?cluster=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stat_activity HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var actResp StatActivityHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &actResp); err != nil {
		t.Fatal(err)
	}
	if actResp.Count != 1 {
		t.Fatalf("stat_activity count = %d, want 1", actResp.Count)
	}
	if got := actResp.NodeErrors[peer]; !strings.Contains(got, "noext") {
		t.Fatalf("stat_activity NodeErrors[%q] = %q, want noext error", peer, got)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/v1/stat_statements/reset?cluster=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stat_statements reset HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var resetResp StatStatementsResetHTTPResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resetResp); err != nil {
		t.Fatal(err)
	}
	if got := resetResp.NodeErrors[peer]; !strings.Contains(got, "noext") {
		t.Fatalf("reset NodeErrors[%q] = %q, want noext error", peer, got)
	}
	if got := len(reg.Snapshot(statstatements.SnapshotOptions{})); got != 0 {
		t.Fatalf("local statements after reset = %d, want 0", got)
	}
}

func TestNoextConfigurePGTLSFailsClosed(t *testing.T) {
	var pgOpts pgwire.Options
	configurePGTLS(&pgOpts, nil)
	if pgOpts.RequireTLS {
		t.Fatal("nil TLS config must not set RequireTLS")
	}
	configurePGTLS(&pgOpts, &tls.Config{MinVersion: tls.VersionTLS13})
	if !pgOpts.RequireTLS {
		t.Fatal("non-nil TLS config must set RequireTLS so noext fails closed")
	}
}

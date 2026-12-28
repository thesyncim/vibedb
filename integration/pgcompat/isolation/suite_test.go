package isolation_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func strictVibeDB() bool {
	v := strings.TrimSpace(os.Getenv("VIBEDB_ISOLATION_STRICT"))
	return v == "1" || strings.EqualFold(v, "true")
}

func startInProcessVibeDB(t *testing.T) string {
	t.Helper()
	catalogPath := filepath.Join(t.TempDir(), "catalog.vdb")
	db, err := vibedriver.Open(catalogPath)
	if err != nil {
		t.Fatalf("open vibedb catalog: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close vibedb catalog: %v", err)
		}
	})
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		DefaultTypedResults: true,
	})
	if err != nil {
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		t.Fatalf("listen loopback: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close pgwire server: %v", err)
		}
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("pgwire serve error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for pgwire server shutdown")
		}
	})
	return fmt.Sprintf("postgres://regress@%s/regression?sslmode=disable", ln.Addr().String())
}

// activeTargets returns the endpoints to exercise: always VibeDB (either
// VIBEDB_PGDIFF_VIBEDB_DSN or a fresh in-process server), plus live PostgreSQL
// whenever VIBEDB_PGDIFF_PG_DSN is set.
func activeTargets(t *testing.T) []isolation.Target {
	t.Helper()
	var targets []isolation.Target

	if vibeDSN := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_VIBEDB_DSN")); vibeDSN != "" {
		targets = append(targets, isolation.Target{
			Kind: isolation.TargetVibeDB,
			Name: "vibedb",
			DSN:  vibeDSN,
		})
	} else {
		targets = append(targets, isolation.Target{
			Kind: isolation.TargetVibeDB,
			Name: "vibedb",
			DSN:  startInProcessVibeDB(t),
		})
	}

	if pgDSN := strings.TrimSpace(os.Getenv("VIBEDB_PGDIFF_PG_DSN")); pgDSN != "" {
		targets = append(targets, isolation.Target{
			Kind: isolation.TargetPostgres,
			Name: "postgres18.6",
			DSN:  pgDSN,
		})
	}
	return targets
}

func recordAndCheck(t *testing.T, report *isolation.SuiteReport, target isolation.Target, cr isolation.CaseResult, knownVibeGap bool) {
	t.Helper()
	cr.Target = target.Name
	switch {
	case target.Kind == isolation.TargetPostgres:
		report.Record(cr)
		if cr.Status != isolation.StatusPass {
			t.Errorf("[%s] %s (%s): expected %s, got %s (%s)", target.Name, cr.ID, cr.Isolation, cr.Expected, cr.Actual, cr.Detail)
		}
	case cr.Status == isolation.StatusPass && knownVibeGap:
		cr.Status = isolation.StatusFixed
		report.Record(cr)
		t.Logf("[%s] FIXED %s (%s): %s", target.Name, cr.ID, cr.Isolation, cr.Actual)
	case cr.Status != isolation.StatusPass && knownVibeGap && !strictVibeDB():
		cr.Status = isolation.StatusKnownGap
		report.Record(cr)
		t.Logf("[%s] KNOWN_GAP %s (%s): expected=%s actual=%s detail=%s", target.Name, cr.ID, cr.Isolation, cr.Expected, cr.Actual, cr.Detail)
	default:
		report.Record(cr)
		if cr.Status != isolation.StatusPass {
			t.Errorf("[%s] %s (%s): expected %s, got %s (%s)", target.Name, cr.ID, cr.Isolation, cr.Expected, cr.Actual, cr.Detail)
		}
	}
}

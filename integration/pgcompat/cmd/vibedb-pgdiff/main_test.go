package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func startTestServer(t *testing.T) string {
	t.Helper()
	db, err := vibedriver.Open(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close catalog: %v", err)
		}
	})
	srv, err := pgwire.NewServer(db, pgwire.Options{Auth: pgwire.Trust()})
	if err != nil {
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		if closeErr := srv.Close(); closeErr != nil {
			t.Errorf("close pgwire server after listen failure: %v", closeErr)
		}
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Errorf("close pgwire server: %v", err)
		}
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("server shutdown timeout")
		}
	})

	return fmt.Sprintf("postgres://regress@%s/regression?sslmode=disable", ln.Addr().String())
}

func readReport(t *testing.T, path string) pgdiff.Report {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read json report %s: %v", path, err)
	}
	var report pgdiff.Report
	if err := vibejson.Unmarshal(raw, &report); err != nil {
		t.Fatalf("unmarshal json report %s: %v", path, err)
	}
	return report
}

func TestCLIMissingFlagsExit2(t *testing.T) {
	t.Setenv("VIBEDB_PGDIFF_VIBEDB_DSN", "")
	t.Setenv("VIBEDB_PGDIFF_PG_DSN", "")
	if code := run([]string{"--seeds", "1"}); code != 2 {
		t.Fatalf("expected exit code 2 when DSNs missing, got %d", code)
	}
}

func TestCLISeedReplayAndJSONReport(t *testing.T) {
	dsnA := startTestServer(t)
	dsnB := startTestServer(t)

	reportPath := filepath.Join(t.TempDir(), "pgdiff-report.json")
	code := runWith([]string{
		"--postgres-dsn", dsnA,
		"--vibedb-dsn", dsnB,
		"--seed", "0xdeadbeef01",
		"--queries", "25",
		"--json-report", reportPath,
	}, func(ctx context.Context, cfg pgdiff.Config) (*pgdiff.Report, error) {
		// Each endpoint already owns a private temporary catalog. Only a
		// real PostgreSQL reference can select the pg_temp schema.
		return pgdiff.RunWithDialers(ctx, cfg,
			func(ctx context.Context) (*pgdiff.Client, error) { return pgdiff.Dial(ctx, cfg.PostgresDSN) },
			func(ctx context.Context) (*pgdiff.Client, error) { return pgdiff.Dial(ctx, cfg.VibeDBDSN) })
	})
	if code != 0 {
		t.Fatalf("expected exit code 0 for self-diff replay, got %d", code)
	}

	report := readReport(t, reportPath)
	if report.SeedsRun != 1 || report.MismatchCount != 0 || report.StatementsExecuted < 25 {
		t.Fatalf("unexpected report: %+v", report)
	}
}

// startDivergingMockPGServer starts a minimal PostgreSQL v3 wire server that
// accepts DDL/DML with CommandComplete and returns a single bogus row on SELECT,
// guaranteeing a deterministic differential mismatch against VibeDB.
func startDivergingMockPGServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	var (
		mu    sync.Mutex
		conns = make(map[net.Conn]struct{})
		wg    sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns[conn] = struct{}{}
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer func() {
					mu.Lock()
					delete(conns, conn)
					mu.Unlock()
					wg.Done()
				}()
				handleDivergingConn(conn)
			}()
		}
	}()
	t.Cleanup(func() {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close mock pg listener: %v", err)
		}
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ln.Addr().String())
}

func writePGMsg(w *bytes.Buffer, tag byte, body []byte) {
	w.WriteByte(tag)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(4+len(body)))
	w.Write(lenBuf[:])
	w.Write(body)
}

func handleDivergingConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:]))
	if n < 4 {
		return
	}
	if _, err := io.ReadFull(conn, make([]byte, n-4)); err != nil {
		return
	}
	// AuthenticationOk + ReadyForQuery('I')
	if _, err := conn.Write([]byte{'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'}); err != nil {
		return
	}
	for {
		var hdr [5]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		mLen := int(binary.BigEndian.Uint32(hdr[1:5]))
		if mLen < 4 {
			return
		}
		payload := make([]byte, mLen-4)
		if len(payload) > 0 {
			if _, err := io.ReadFull(conn, payload); err != nil {
				return
			}
		}
		switch hdr[0] {
		case 'X':
			return
		case 'Q':
			sql := strings.TrimSpace(strings.TrimRight(string(payload), "\x00"))
			var resp bytes.Buffer
			if strings.HasPrefix(strings.ToUpper(sql), "SELECT") {
				// RowDescription: 1 column "bogus" (OIDInt4 = 23)
				var rd bytes.Buffer
				_ = binary.Write(&rd, binary.BigEndian, int16(1))
				rd.WriteString("bogus")
				rd.WriteByte(0)
				_ = binary.Write(&rd, binary.BigEndian, int32(0))  // tableOID
				_ = binary.Write(&rd, binary.BigEndian, int16(0))  // attrNum
				_ = binary.Write(&rd, binary.BigEndian, int32(23)) // OIDInt4
				_ = binary.Write(&rd, binary.BigEndian, int16(4))  // typeSize
				_ = binary.Write(&rd, binary.BigEndian, int32(-1)) // typeMod
				_ = binary.Write(&rd, binary.BigEndian, int16(0))  // format text
				writePGMsg(&resp, 'T', rd.Bytes())

				// DataRow: 1 cell "999999"
				var dr bytes.Buffer
				_ = binary.Write(&dr, binary.BigEndian, int16(1))
				_ = binary.Write(&dr, binary.BigEndian, int32(6))
				dr.WriteString("999999")
				writePGMsg(&resp, 'D', dr.Bytes())
				writePGMsg(&resp, 'C', []byte("SELECT 1\x00"))
			} else {
				tag := "OK\x00"
				if strings.HasPrefix(strings.ToUpper(sql), "CREATE TABLE ") {
					tag = "CREATE TABLE\x00"
				}
				writePGMsg(&resp, 'C', []byte(tag))
			}
			resp.Write([]byte{'Z', 0, 0, 0, 5, 'I'})
			if _, err := conn.Write(resp.Bytes()); err != nil {
				return
			}
		}
	}
}

func TestCLIDivergenceExit1AndReproducer(t *testing.T) {
	vibeDSN := startTestServer(t)
	mockPGDSN := startDivergingMockPGServer(t)

	reportPath := filepath.Join(t.TempDir(), "divergence-report.json")
	code := run([]string{
		"--postgres-dsn", mockPGDSN,
		"--vibedb-dsn", vibeDSN,
		"--seed", "0xdeadbeef01",
		"--queries", "15",
		"--json-report", reportPath,
	})
	if code != 1 {
		t.Fatalf("expected exit code 1 on divergence, got %d", code)
	}

	report := readReport(t, reportPath)
	if report.MismatchCount != 1 || len(report.Mismatches) != 1 {
		t.Fatalf("expected 1 mismatch in report, got %+v", report)
	}
	m := report.Mismatches[0]
	if m.SeedHex != "0x000000deadbeef01" {
		t.Fatalf("unexpected SeedHex %q, want 0x000000deadbeef01", m.SeedHex)
	}
	if len(m.History) == 0 || m.SQL == "" {
		t.Fatalf("expected non-empty history and SQL in mismatch: %+v", m)
	}
}

func TestCLIInvalidStorageModeExit2(t *testing.T) {
	if code := run([]string{
		"--postgres-dsn", "postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable",
		"--vibedb-dsn", "postgres://postgres@127.0.0.1:5433/postgres?sslmode=disable",
		"--storage-mode", "invalid",
	}); code != 2 {
		t.Fatalf("expected exit code 2 for invalid --storage-mode, got %d", code)
	}
}

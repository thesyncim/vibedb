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
	"testing"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

func startTestServer(t *testing.T) (string, func()) {
	t.Helper()
	db, err := vibedriver.Open(filepath.Join(t.TempDir(), "catalog.vdb"))
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{Auth: pgwire.Trust()})
	if err != nil {
		_ = db.Close()
		t.Fatalf("new pgwire server: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()

	return fmt.Sprintf("postgres://regress@%s/regression?sslmode=disable", ln.Addr().String()), func() {
		_ = srv.Close()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, pgwire.ErrServerClosed) {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("server shutdown timeout")
		}
		_ = db.Close()
	}
}

func TestCLIMissingFlagsExit2(t *testing.T) {
	t.Setenv("VIBEDB_PGDIFF_VIBEDB_DSN", "")
	t.Setenv("VIBEDB_PGDIFF_PG_DSN", "")
	if code := run([]string{"--seeds", "1"}); code != 2 {
		t.Fatalf("expected exit code 2 when DSNs missing, got %d", code)
	}
}

func TestCLISeedReplayAndJSONReport(t *testing.T) {
	dsnA, stopA := startTestServer(t)
	defer stopA()
	dsnB, stopB := startTestServer(t)
	defer stopB()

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

	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read json report: %v", err)
	}
	var report pgdiff.Report
	if err := vibejson.Unmarshal(raw, &report); err != nil {
		t.Fatalf("unmarshal json report: %v", err)
	}
	if report.SeedsRun != 1 || report.MismatchCount != 0 || report.StatementsExecuted < 25 {
		t.Fatalf("unexpected report: %+v", report)
	}
}

// startDivergingMockPGServer starts a minimal PostgreSQL v3 wire server that
// accepts DDL/DML with CommandComplete and returns a single bogus row on SELECT,
// guaranteeing a deterministic differential mismatch against VibeDB.
func startDivergingMockPGServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go handleDivergingConn(conn)
		}
	}()
	return fmt.Sprintf("postgres://postgres@%s/postgres?sslmode=disable", ln.Addr().String()), func() {
		_ = ln.Close()
		<-done
	}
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
				resp.WriteByte('T')
				_ = binary.Write(&resp, binary.BigEndian, int32(4+rd.Len()))
				resp.Write(rd.Bytes())

				// DataRow: 1 cell "999999"
				var dr bytes.Buffer
				_ = binary.Write(&dr, binary.BigEndian, int16(1))
				_ = binary.Write(&dr, binary.BigEndian, int32(6))
				dr.WriteString("999999")
				resp.WriteByte('D')
				_ = binary.Write(&resp, binary.BigEndian, int32(4+dr.Len()))
				resp.Write(dr.Bytes())

				tag := "SELECT 1\x00"
				resp.WriteByte('C')
				_ = binary.Write(&resp, binary.BigEndian, int32(4+len(tag)))
				resp.WriteString(tag)
			} else {
				tag := "OK\x00"
				if strings.HasPrefix(strings.ToUpper(sql), "CREATE TABLE ") {
					tag = "CREATE TABLE\x00"
				}
				resp.WriteByte('C')
				_ = binary.Write(&resp, binary.BigEndian, int32(4+len(tag)))
				resp.WriteString(tag)
			}
			resp.Write([]byte{'Z', 0, 0, 0, 5, 'I'})
			if _, err := conn.Write(resp.Bytes()); err != nil {
				return
			}
		}
	}
}

func TestCLIDivergenceExit1AndReproducer(t *testing.T) {
	vibeDSN, stopVibe := startTestServer(t)
	defer stopVibe()
	mockPGDSN, stopPG := startDivergingMockPGServer(t)
	defer stopPG()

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

	raw, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read divergence json report: %v", err)
	}
	var report pgdiff.Report
	if err := vibejson.Unmarshal(raw, &report); err != nil {
		t.Fatalf("unmarshal divergence json report: %v", err)
	}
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

package copycompare

import (
	"bytes"
	"fmt"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/bench/pgcompare"
	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCopyCrossCompatPG18(t *testing.T) {
	initdbPath, postgresPath, err := pgcompare.FindPostgresBinaries()
	if err != nil {
		t.Skip("initdb/postgres not found; skipping live PG 18.6 COPY cross-compat test")
	}
	tmpDir := t.TempDir()
	pgAddr, stopPG, err := startPG(initdbPath, postgresPath, tmpDir)
	if err != nil {
		t.Fatalf("start pg: %v", err)
	}
	defer stopPG()

	vibeAddr, stopVibe, err := startVibe(tmpDir)
	if err != nil {
		t.Fatalf("start vibedb: %v", err)
	}
	defer stopVibe()

	pgConn, err := pgcompare.DialPG(pgAddr, "postgres", "postgres", 5*time.Second)
	if err != nil {
		t.Fatalf("dial pg: %v", err)
	}
	defer pgConn.Close()

	vibeConn, err := pgcompare.DialPG(vibeAddr, "postgres", "bench", 5*time.Second)
	if err != nil {
		t.Fatalf("dial vibedb: %v", err)
	}
	defer vibeConn.Close()

	const ddl = `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		s2 SMALLINT,
		i4 INTEGER,
		f8 DOUBLE PRECISION,
		flag BOOLEAN,
		label TEXT,
		raw BYTEA,
		uid UUID,
		ts TIMESTAMPTZ
	)`
	if _, err := pgConn.ExecSimple(ddl); err != nil {
		t.Fatalf("pg ddl: %v", err)
	}
	if _, err := vibeConn.ExecSimple(ddl); err != nil {
		t.Fatalf("vibedb ddl: %v", err)
	}

	const seedSQL = `INSERT INTO items (id, s2, i4, f8, flag, label, raw, uid, ts) VALUES
		(1, -12, 123456, 3.141592653589793, true, 'plain', E'\\xdeadbeef', '550e8400-e29b-41d4-a716-446655440000', '2026-01-15 12:34:56+00'),
		(2, 32767, -98765, 0.125, false, E'tab\there\n"quoted",comma\\slash', E'\\x000102ff', '00000000-0000-0000-0000-000000000001', '1999-12-31 23:59:59+00'),
		(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
		(4, 0, 0, 0, true, '', E'\\x', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '2000-01-01 00:00:00+00')`
	if _, err := pgConn.ExecSimple(seedSQL); err != nil {
		t.Fatalf("pg seed: %v", err)
	}

	const cols = `(id, s2, i4, f8, flag, label, raw, uid, ts)`
	const checkSQL = `SELECT id, s2, i4, f8, flag, label, raw, uid, ts FROM items ORDER BY id`

	pgWant, err := pgConn.QuerySimpleRows(checkSQL, "<NULL>")
	if err != nil {
		t.Fatalf("pg baseline query: %v", err)
	}
	pgWantText, err := pgConn.CopyOut(fmt.Sprintf(`COPY (%s) TO STDOUT WITH (FORMAT text)`, checkSQL))
	if err != nil {
		t.Fatalf("pg baseline copy text: %v", err)
	}

	for _, fm := range []string{"text", "csv", "binary"} {
		t.Run("Bidirectional_"+fm, func(t *testing.T) {
			// Direction 1: PG 18.6 COPY TO STDOUT -> VibeDB COPY FROM STDIN
			pgDump, err := pgConn.CopyOut(fmt.Sprintf(`COPY items %s TO STDOUT WITH (FORMAT %s)`, cols, fm))
			if err != nil {
				t.Fatalf("pg export %s: %v", fm, err)
			}
			if _, err := vibeConn.ExecSimple(`DELETE FROM items`); err != nil {
				t.Fatalf("vibedb clear: %v", err)
			}
			// Send in 37-byte chunks to exercise mid-tuple CopyData boundary splitting.
			n, err := vibeConn.CopyIn(fmt.Sprintf(`COPY items %s FROM STDIN WITH (FORMAT %s)`, cols, fm), pgDump, 37)
			if err != nil || n != 4 {
				t.Fatalf("vibedb import %s: n=%d err=%v", fm, n, err)
			}
			vibeText, err := vibeConn.CopyOut(fmt.Sprintf(`COPY (%s) TO STDOUT WITH (FORMAT text)`, checkSQL))
			if err != nil {
				t.Fatalf("vibedb verify copy after %s import: %v", fm, err)
			}
			// Compare canonical PG TEXT export byte-for-byte (normalizing trailing ".000000" if any).
			if !bytes.Equal(vibeText, pgWantText) {
				t.Fatalf("%s PG->VibeDB mismatch:\nwant=%q\ngot =%q", fm, string(pgWantText), string(vibeText))
			}

			// Direction 2: VibeDB COPY TO STDOUT -> PG 18.6 COPY FROM STDIN
			vibeDump, err := vibeConn.CopyOut(fmt.Sprintf(`COPY items %s TO STDOUT WITH (FORMAT %s)`, cols, fm))
			if err != nil {
				t.Fatalf("vibedb export %s: %v", fm, err)
			}
			if _, err := pgConn.ExecSimple(`TRUNCATE TABLE items`); err != nil {
				t.Fatalf("pg truncate: %v", err)
			}
			pn, err := pgConn.CopyIn(fmt.Sprintf(`COPY items %s FROM STDIN WITH (FORMAT %s)`, cols, fm), vibeDump, 37)
			if err != nil || pn != 4 {
				t.Fatalf("pg import %s (from vibedb dump): n=%d err=%v", fm, pn, err)
			}
			pgRoundTrip, err := pgConn.QuerySimpleRows(checkSQL, "<NULL>")
			if err != nil {
				t.Fatalf("pg query after %s roundtrip: %v", fm, err)
			}
			assertRowsEqual(t, fm+" VibeDB->PG", pgWant, pgRoundTrip)

			// Re-seed PG for next format iteration.
			if _, err := pgConn.ExecSimple(`TRUNCATE TABLE items`); err != nil {
				t.Fatalf("pg reset truncate: %v", err)
			}
			if _, err := pgConn.ExecSimple(seedSQL); err != nil {
				t.Fatalf("pg reseed: %v", err)
			}
		})
	}
}

func assertRowsEqual(t *testing.T, label string, want, got [][]string) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s row count mismatch: want %d got %d", label, len(want), len(got))
	}
	for r := range want {
		if len(want[r]) != len(got[r]) {
			t.Fatalf("%s row %d col count mismatch: want %d got %d", label, r, len(want[r]), len(got[r]))
		}
		for c := range want[r] {
			w, g := want[r][c], got[r][c]
			if w == g {
				continue
			}
			// Normalize PG "+00" vs "+00:00" or "Z" timestamp suffix only when both parse identically.
			if c == 7 && normTS(w) == normTS(g) {
				continue
			}
			t.Fatalf("%s row %d col %d mismatch: want=%q got=%q\nwantRow=%q\ngotRow =%q", label, r, c, w, g, want[r], got[r])
		}
	}
}

func normTS(s string) string {
	s = strings.Replace(s, "T", " ", 1)
	s = strings.TrimSuffix(s, "Z")
	s = strings.TrimSuffix(s, "+00:00")
	s = strings.TrimSuffix(s, "+00")
	return s
}

func startPG(initdbPath, postgresPath, baseDir string) (string, func(), error) {
	dataDir := filepath.Join(baseDir, "pgdata")
	var out bytes.Buffer
	initCmd := exec.Command(initdbPath, "-D", dataDir, "-U", "postgres", "--auth=trust", "--encoding=UTF8", "--locale=C", "--no-sync")
	initCmd.Stdout = &out
	initCmd.Stderr = &out
	if err := initCmd.Run(); err != nil {
		return "", nil, fmt.Errorf("initdb: %w\n%s", err, out.String())
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	var pgLog bytes.Buffer
	cmd := exec.Command(postgresPath, "-D", dataDir, "-h", "127.0.0.1", "-p", strconv.Itoa(port), "-k", "", "-c", "fsync=on", "-c", "synchronous_commit=on", "-c", "logging_collector=off")
	cmd.Stdout = &pgLog
	cmd.Stderr = &pgLog
	if err := cmd.Start(); err != nil {
		return "", nil, err
	}
	stop := func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_, _ = cmd.Process.Wait()
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		c, err := pgcompare.DialPG(addr, "postgres", "postgres", 5*time.Second)
		if err == nil {
			_ = c.Close()
			return addr, stop, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	return "", nil, fmt.Errorf("pg not ready:\n%s", pgLog.String())
}

func startVibe(baseDir string) (string, func(), error) {
	db, err := sqldriver.Open(filepath.Join(baseDir, "vibe.db"))
	if err != nil {
		return "", nil, err
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{Auth: pgwire.Trust(), Database: "bench"})
	if err != nil {
		_ = db.Close()
		return "", nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		return "", nil, err
	}
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String(), func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = db.Close()
	}, nil
}

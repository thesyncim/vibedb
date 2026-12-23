package copycompare

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCopyCrossCompatPG18(t *testing.T) {
	initdbPath, postgresPath, err := findPG()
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

	pgConn, err := dial(pgAddr, "postgres", "postgres")
	if err != nil {
		t.Fatalf("dial pg: %v", err)
	}
	defer pgConn.Close()

	vibeConn, err := dial(vibeAddr, "postgres", "bench")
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
	if _, err := pgConn.exec(ddl); err != nil {
		t.Fatalf("pg ddl: %v", err)
	}
	if _, err := vibeConn.exec(ddl); err != nil {
		t.Fatalf("vibedb ddl: %v", err)
	}

	const seedSQL = `INSERT INTO items (id, s2, i4, f8, flag, label, raw, uid, ts) VALUES
		(1, -12, 123456, 3.141592653589793, true, 'plain', E'\\xdeadbeef', '550e8400-e29b-41d4-a716-446655440000', '2026-01-15 12:34:56+00'),
		(2, 32767, -98765, 0.125, false, E'tab\there\n"quoted",comma\\slash', E'\\x000102ff', '00000000-0000-0000-0000-000000000001', '1999-12-31 23:59:59+00'),
		(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
		(4, 0, 0, 0, true, '', E'\\x', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '2000-01-01 00:00:00+00')`
	if _, err := pgConn.exec(seedSQL); err != nil {
		t.Fatalf("pg seed: %v", err)
	}

	const cols = `(id, s2, i4, f8, flag, label, raw, uid, ts)`
	const checkSQL = `SELECT id, s2, i4, f8, flag, label, raw, uid, ts FROM items ORDER BY id`

	pgWant, err := pgConn.queryAll(checkSQL)
	if err != nil {
		t.Fatalf("pg baseline query: %v", err)
	}
	pgWantText, err := pgConn.copyOut(fmt.Sprintf(`COPY (%s) TO STDOUT WITH (FORMAT text)`, checkSQL))
	if err != nil {
		t.Fatalf("pg baseline copy text: %v", err)
	}

	for _, fm := range []string{"text", "csv", "binary"} {
		t.Run("Bidirectional_"+fm, func(t *testing.T) {
			// Direction 1: PG 18.6 COPY TO STDOUT -> VibeDB COPY FROM STDIN
			pgDump, err := pgConn.copyOut(fmt.Sprintf(`COPY items %s TO STDOUT WITH (FORMAT %s)`, cols, fm))
			if err != nil {
				t.Fatalf("pg export %s: %v", fm, err)
			}
			if _, err := vibeConn.exec(`DELETE FROM items`); err != nil {
				t.Fatalf("vibedb clear: %v", err)
			}
			n, err := vibeConn.copyIn(fmt.Sprintf(`COPY items %s FROM STDIN WITH (FORMAT %s)`, cols, fm), pgDump)
			if err != nil || n != 4 {
				t.Fatalf("vibedb import %s: n=%d err=%v", fm, n, err)
			}
			vibeText, err := vibeConn.copyOut(fmt.Sprintf(`COPY (%s) TO STDOUT WITH (FORMAT text)`, checkSQL))
			if err != nil {
				t.Fatalf("vibedb verify copy after %s import: %v", fm, err)
			}
			// Compare canonical PG TEXT export byte-for-byte (normalizing trailing ".000000" if any).
			if !bytes.Equal(vibeText, pgWantText) {
				t.Fatalf("%s PG->VibeDB mismatch:\nwant=%q\ngot =%q", fm, string(pgWantText), string(vibeText))
			}

			// Direction 2: VibeDB COPY TO STDOUT -> PG 18.6 COPY FROM STDIN
			vibeDump, err := vibeConn.copyOut(fmt.Sprintf(`COPY items %s TO STDOUT WITH (FORMAT %s)`, cols, fm))
			if err != nil {
				t.Fatalf("vibedb export %s: %v", fm, err)
			}
			if _, err := pgConn.exec(`TRUNCATE TABLE items`); err != nil {
				t.Fatalf("pg truncate: %v", err)
			}
			pn, err := pgConn.copyIn(fmt.Sprintf(`COPY items %s FROM STDIN WITH (FORMAT %s)`, cols, fm), vibeDump)
			if err != nil || pn != 4 {
				t.Fatalf("pg import %s (from vibedb dump): n=%d err=%v", fm, pn, err)
			}
			pgRoundTrip, err := pgConn.queryAll(checkSQL)
			if err != nil {
				t.Fatalf("pg query after %s roundtrip: %v", fm, err)
			}
			assertRowsEqual(t, fm+" VibeDB->PG", pgWant, pgRoundTrip)

			// Re-seed PG for next format iteration.
			if _, err := pgConn.exec(`TRUNCATE TABLE items`); err != nil {
				t.Fatalf("pg reset truncate: %v", err)
			}
			if _, err := pgConn.exec(seedSQL); err != nil {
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

type testPG struct {
	conn net.Conn
	rbuf []byte
	rpos int
	rlen int
}

func findPG() (string, string, error) {
	ip, e1 := exec.LookPath("initdb")
	pp, e2 := exec.LookPath("postgres")
	if e1 == nil && e2 == nil {
		return ip, pp, nil
	}
	for _, dir := range []string{"/opt/homebrew/bin", "/usr/local/bin"} {
		ip = filepath.Join(dir, "initdb")
		pp = filepath.Join(dir, "postgres")
		if _, err1 := os.Stat(ip); err1 == nil {
			if _, err2 := os.Stat(pp); err2 == nil {
				return ip, pp, nil
			}
		}
	}
	return "", "", errors.New("not found")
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
		c, err := dial(addr, "postgres", "postgres")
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

func dial(addr, user, db string) (*testPG, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	c := &testPG{conn: conn, rbuf: make([]byte, 64<<10)}
	var startup bytes.Buffer
	_ = binary.Write(&startup, binary.BigEndian, int32(0))
	_ = binary.Write(&startup, binary.BigEndian, int32(196608))
	startup.WriteString("user\x00" + user + "\x00database\x00" + db + "\x00\x00")
	b := startup.Bytes()
	binary.BigEndian.PutUint32(b[:4], uint32(len(b)))
	if _, err := conn.Write(b); err != nil {
		_ = conn.Close()
		return nil, err
	}
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		if tag == 'Z' {
			return c, nil
		}
		if tag == 'E' {
			_ = conn.Close()
			return nil, parseErr(body)
		}
	}
}

func (c *testPG) Close() error {
	_, _ = c.conn.Write([]byte{'X', 0, 0, 0, 4})
	return c.conn.Close()
}

func (c *testPG) readExact(dst []byte) error {
	off := 0
	for off < len(dst) {
		if c.rpos < c.rlen {
			n := copy(dst[off:], c.rbuf[c.rpos:c.rlen])
			c.rpos += n
			off += n
			continue
		}
		n, err := c.conn.Read(c.rbuf)
		if n > 0 {
			c.rpos = 0
			c.rlen = n
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *testPG) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if err := c.readExact(hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	body := make([]byte, n)
	if n > 0 {
		if err := c.readExact(body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func (c *testPG) send(tag byte, body []byte) error {
	var hdr [5]byte
	hdr[0] = tag
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(body)+4))
	if _, err := c.conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(body) > 0 {
		_, err := c.conn.Write(body)
		return err
	}
	return nil
}

func (c *testPG) exec(q string) (int64, error) {
	if err := c.send('Q', append([]byte(q), 0)); err != nil {
		return 0, err
	}
	var count int64
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'C':
			s := strings.TrimRight(string(body), "\x00")
			if i := strings.LastIndexByte(s, ' '); i >= 0 {
				if n, e := strconv.ParseInt(s[i+1:], 10, 64); e == nil {
					count = n
				}
			}
		case 'E':
			qErr = parseErr(body)
		case 'Z':
			return count, qErr
		}
	}
}

func (c *testPG) queryAll(q string) ([][]string, error) {
	if err := c.send('Q', append([]byte(q), 0)); err != nil {
		return nil, err
	}
	var rows [][]string
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return nil, err
		}
		switch tag {
		case 'D':
			nCols := int(binary.BigEndian.Uint16(body[0:2]))
			row := make([]string, nCols)
			off := 2
			for i := range nCols {
				flen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
				off += 4
				if flen < 0 {
					row[i] = "<NULL>"
				} else {
					row[i] = string(body[off : off+flen])
					off += flen
				}
			}
			rows = append(rows, row)
		case 'E':
			qErr = parseErr(body)
		case 'Z':
			return rows, qErr
		}
	}
}

func (c *testPG) copyOut(q string) ([]byte, error) {
	if err := c.send('Q', append([]byte(q), 0)); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return nil, err
		}
		switch tag {
		case 'd':
			buf.Write(body)
		case 'E':
			qErr = parseErr(body)
		case 'Z':
			return buf.Bytes(), qErr
		}
	}
}

func (c *testPG) copyIn(q string, payload []byte) (int64, error) {
	if err := c.send('Q', append([]byte(q), 0)); err != nil {
		return 0, err
	}
	var qErr error
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		if tag == 'G' {
			break
		}
		if tag == 'E' {
			qErr = parseErr(body)
		}
		if tag == 'Z' {
			return 0, qErr
		}
	}
	// Send in varied chunks to exercise mid-tuple CopyData boundary splitting.
	for off := 0; off < len(payload); {
		step := 37
		if off+step > len(payload) {
			step = len(payload) - off
		}
		if err := c.send('d', payload[off:off+step]); err != nil {
			return 0, err
		}
		off += step
	}
	if err := c.send('c', nil); err != nil {
		return 0, err
	}
	var count int64
	for {
		tag, body, err := c.readMsg()
		if err != nil {
			return 0, err
		}
		switch tag {
		case 'C':
			s := strings.TrimRight(string(body), "\x00")
			if i := strings.LastIndexByte(s, ' '); i >= 0 {
				if n, e := strconv.ParseInt(s[i+1:], 10, 64); e == nil {
					count = n
				}
			}
		case 'E':
			qErr = parseErr(body)
		case 'Z':
			return count, qErr
		}
	}
}

func parseErr(body []byte) error {
	msg := "pg error"
	for i := 0; i < len(body) && body[i] != 0; {
		k := body[i]
		i++
		end := bytes.IndexByte(body[i:], 0)
		if end < 0 {
			break
		}
		if k == 'M' {
			msg = string(body[i : i+end])
		}
		i += end + 1
	}
	return errors.New(msg)
}

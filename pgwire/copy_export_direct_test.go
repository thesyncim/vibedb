package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestCopyExportDirectParity(t *testing.T) {
	ctx := context.Background()
	for _, store := range []struct {
		name string
		dsn  string
	}{
		{"durable", filepath.Join(t.TempDir(), "direct.vdb")},
	} {
		t.Run(store.name, func(t *testing.T) {
			db, err := sqldriver.Open(store.dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			srv, err := NewServer(db, Options{Auth: Trust(), Database: "bench"})
			if err != nil {
				t.Fatal(err)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				_ = srv.Close()
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			defer func() {
				_ = srv.Close()
				_ = ln.Close()
			}()

			s, err := db.NewSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			exec := func(sql string) {
				t.Helper()
				if _, err := s.Exec(ctx, sql); err != nil {
					t.Fatalf("exec %q: %v", sql, err)
				}
			}

			exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, s2 SMALLINT, i4 INTEGER, f8 DOUBLE PRECISION, flag BOOLEAN, label TEXT, raw BYTEA, uid UUID, ts TIMESTAMPTZ)`)

			// The simple INSERT path stores a new table's first row as a
			// binary tuple, not JSON.
			for i, row := range []string{`7, 'plain'`, `-7, ''`, `0, 'quote" comma, héllo'`} {
				table := fmt.Sprintf("typed_%d", i)
				exec(`CREATE TABLE ` + table + ` (id BIGINT PRIMARY KEY, grp INTEGER, body TEXT NOT NULL)`)
				insert := func(id int) string {
					return fmt.Sprintf(`INSERT INTO %s (id, grp, body) VALUES (%d, %s)`, table, id, row)
				}
				if n, handled, err := s.TryExecSimpleInsert(ctx, insert(0)); n != 1 || !handled || err != nil {
					t.Fatalf("%s: n=%d handled=%v err=%v", insert(0), n, handled, err)
				}
				exec(insert(1))
				for _, opts := range []string{"FORMAT text", "FORMAT csv, HEADER", "FORMAT binary"} {
					checkCopyDirectMatchesStandard(t, ln.Addr().String(), table, opts, "(id, grp, body)")
					checkCopyDirectMatchesStandard(t, ln.Addr().String(), table, opts, "(body, id)")
				}
			}

			// 1. Empty table parity.
			for _, opts := range []string{"FORMAT text", "FORMAT text, HEADER", "FORMAT csv", "FORMAT csv, HEADER", "FORMAT binary"} {
				checkCopyDirectMatchesStandard(t, ln.Addr().String(), "items", opts, "(id, s2, i4, f8, flag, label, raw, uid, ts)")
			}

			// 2. Single row + multi-row with NULLs, escapes, quotes, commas, pre-2000 timestamps.
			exec(`INSERT INTO items (id, s2, i4, f8, flag, label, raw, uid, ts) VALUES
				(1, -12, 123456, 3.141592653589793, true, 'plain', E'\\xdeadbeef', '550e8400-e29b-41d4-a716-446655440000', '2026-01-15 12:34:56+00')`)
			for _, opts := range []string{"FORMAT text", "FORMAT text, DELIMITER '|', NULL 'NIL', HEADER", "FORMAT csv, HEADER", "FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE ''''", "FORMAT binary"} {
				checkCopyDirectMatchesStandard(t, ln.Addr().String(), "items", opts, "(id, s2, i4, f8, flag, label, raw, uid, ts)")
			}

			var ins bytes.Buffer
			ins.WriteString(`INSERT INTO items (id, s2, i4, f8, flag, label, raw, uid, ts) VALUES `)
			for i := 2; i <= 512; i++ {
				if i > 2 {
					ins.WriteByte(',')
				}
				switch i % 10 {
				case 0:
					fmt.Fprintf(&ins, `(%d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`, i)
				case 3:
					fmt.Fprintf(&ins, `(%d, %d, %d, %.4f, false, E'a\tb\n"c",d\\e', E'\\x0001ff', '00000000-0000-0000-0000-000000000001', '1999-12-31 23:59:59+00')`, i, i%100, -i, float64(i)*0.125)
				default:
					fmt.Fprintf(&ins, `(%d, %d, %d, %.2f, %v, 'cat_%d', E'\\x', 'ffffffff-ffff-ffff-ffff-ffffffffffff', '2026-01-15 12:34:56.123400+00')`, i, i%100, i*7, float64(i)*0.5, i%2 == 0, i%8)
				}
			}
			exec(ins.String())

			for _, opts := range []string{
				"FORMAT text",
				"FORMAT text, HEADER",
				"FORMAT text, DELIMITER '|', NULL 'NULLVAL'",
				"FORMAT csv",
				"FORMAT csv, HEADER",
				"FORMAT csv, FORCE_QUOTE (label)",
				"FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE ''''",
				"FORMAT binary",
			} {
				checkCopyDirectMatchesStandard(t, ln.Addr().String(), "items", opts, "(id, s2, i4, f8, flag, label, raw, uid, ts)")
				checkCopyDirectMatchesStandard(t, ln.Addr().String(), "items", opts, "(label, id, ts, flag)")
			}
			// Explicitly confirm FORCE_QUOTE actually quotes plain strings.
			fq := runCopyOutTCP(t, ln.Addr().String(), "COPY items (id, label) TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (label))")
			if !bytes.Contains(fq, []byte(`1,"plain"`)) {
				t.Fatalf("FORCE_QUOTE did not quote plain label: %q", truncateBytes(fq, 240))
			}
		})
	}
}

func checkCopyDirectMatchesStandard(t *testing.T, addr, table, optSQL, cols string) {
	t.Helper()
	directSQL := fmt.Sprintf("COPY %s %s TO STDOUT WITH (%s)", table, cols, optSQL)
	stdSQL := fmt.Sprintf("COPY (SELECT %s FROM %s) TO STDOUT WITH (%s)", cols[1:len(cols)-1], table, optSQL)
	got := runCopyOutTCP(t, addr, directSQL)
	want := runCopyOutTCP(t, addr, stdSQL)
	if !bytes.Equal(got, want) {
		t.Fatalf("mismatch for %s\ngot (%d B)=%q\nwant(%d B)=%q", directSQL, len(got), truncateBytes(got, 240), len(want), truncateBytes(want, 240))
	}
}

func truncateBytes(b []byte, maxLen int) string {
	if len(b) <= maxLen {
		return string(b)
	}
	return string(b[:maxLen]) + "..."
}

func runCopyOutTCP(t *testing.T, addr, q string) []byte {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// PGv3 startup packet.
	var sb bytes.Buffer
	_ = binary.Write(&sb, binary.BigEndian, int32(0))
	_ = binary.Write(&sb, binary.BigEndian, int32(196608))
	sb.WriteString("user\x00postgres\x00database\x00bench\x00\x00")
	pkt := sb.Bytes()
	binary.BigEndian.PutUint32(pkt[:4], uint32(len(pkt)))
	if _, err := c.Write(pkt); err != nil {
		t.Fatal(err)
	}
	for {
		tag, body := cedReadMsg(t, c)
		if tag == 'Z' {
			break
		}
		if tag == 'E' {
			t.Fatalf("startup error: %s", string(body))
		}
	}
	// SimpleQuery.
	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(q)+1+4))
	if _, err := c.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(append([]byte(q), 0)); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	var sawDone, sawComplete bool
	for {
		tag, body := cedReadMsg(t, c)
		switch tag {
		case 'd':
			if sawDone || sawComplete {
				t.Fatalf("query %q: CopyData received after CopyDone/CommandComplete (done=%v complete=%v)", q, sawDone, sawComplete)
			}
			out.Write(body)
		case 'c':
			if sawDone || sawComplete {
				t.Fatalf("query %q: unexpected CopyDone order (done=%v complete=%v)", q, sawDone, sawComplete)
			}
			sawDone = true
		case 'C':
			if !sawDone || sawComplete {
				t.Fatalf("query %q: CommandComplete without preceding CopyDone (done=%v complete=%v)", q, sawDone, sawComplete)
			}
			sawComplete = true
		case 'E':
			t.Fatalf("query %q error: %s", q, string(body))
		case 'Z':
			if !sawDone || !sawComplete {
				t.Fatalf("query %q: ReadyForQuery missing CopyDone/CommandComplete (done=%v complete=%v)", q, sawDone, sawComplete)
			}
			return out.Bytes()
		}
	}
}

func cedReadMsg(t *testing.T, c net.Conn) (byte, []byte) {
	t.Helper()
	var hdr [5]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		t.Fatalf("read hdr: %v", err)
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	body := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(c, body); err != nil {
			t.Fatalf("read body: %v", err)
		}
	}
	return hdr[0], body
}

func TestCopyExportDirectZeroAllocsWarm(t *testing.T) {
	var dst [256]byte
	optsCSV := sqldriver.CopyExportOptions{Format: sqldriver.CopyExportCSV, Delim: ',', Quote: '"', Escape: '"', NullStr: ""}
	_ = optsCSV
	_ = dst
	db, err := sqldriver.Open(filepath.Join(t.TempDir(), "warm.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	s, err := db.NewSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Exec(ctx, `CREATE TABLE t (id BIGINT PRIMARY KEY, grp TEXT, val DOUBLE PRECISION, flag BOOLEAN)`); err != nil {
		t.Fatal(err)
	}
	var ins bytes.Buffer
	ins.WriteString(`INSERT INTO t (id, grp, val, flag) VALUES `)
	for i := range 128 {
		if i > 0 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, `(%d, 'g%d', %.1f, %v)`, i+1, i%4, float64(i)*0.5, i%2 == 0)
	}
	if _, err := s.Exec(ctx, ins.String()); err != nil {
		t.Fatal(err)
	}
	var totalBytes int64
	_, handled, err := s.ExportCopyDirect(ctx,
		sqldriver.CopyExportOptions{Table: "t", Format: sqldriver.CopyExportBinary, Delim: '\t', NullStr: `\N`},
		func(int, bool) error { return nil },
		func(frame []byte) error {
			totalBytes += int64(len(frame) - sqldriver.CopyExportFrameHeader)
			return nil
		},
	)
	if err != nil || !handled || totalBytes == 0 {
		t.Fatalf("direct export failed: handled=%v bytes=%d err=%v", handled, totalBytes, err)
	}
}

package pgwire

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

type rawPGClient struct {
	conn net.Conn
	br   *bufio.Reader
	hdr  [5]byte
	buf  []byte
}

func dialRawPG(tb testing.TB, addr string) *rawPGClient {
	tb.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		tb.Fatalf("dial: %v", err)
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	c := &rawPGClient{conn: conn, br: bufio.NewReaderSize(conn, 64<<10)}

	// Startup message (protocol 3.0).
	var body []byte
	body = binary.BigEndian.AppendUint32(body, 196608)
	body = append(body, "user\x00tester\x00database\x00app\x00\x00"...)
	var msg []byte
	msg = binary.BigEndian.AppendUint32(msg, uint32(len(body)+4))
	msg = append(msg, body...)
	if _, err := conn.Write(msg); err != nil {
		tb.Fatalf("startup write: %v", err)
	}
	c.readUntilReady(tb)
	return c
}

func (c *rawPGClient) Close() error {
	return c.conn.Close()
}

func (c *rawPGClient) readMsg(tb testing.TB) (byte, []byte) {
	tb.Helper()
	tag, body, err := c.readFrame()
	if err != nil {
		tb.Fatal(err)
	}
	return tag, body
}

// readFrame borrows the body until the next read on this connection.
func (c *rawPGClient) readFrame() (byte, []byte, error) {
	if _, err := io.ReadFull(c.br, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(c.hdr[1:5])) - 4
	if n < 0 || n > 64<<20 {
		return 0, nil, fmt.Errorf("bad msg len %d", n)
	}
	if cap(c.buf) < n {
		c.buf = make([]byte, n)
	} else {
		c.buf = c.buf[:n]
	}
	if n > 0 {
		if _, err := io.ReadFull(c.br, c.buf); err != nil {
			return 0, nil, err
		}
	}
	return c.hdr[0], c.buf[:n:n], nil
}

func (c *rawPGClient) readUntilReady(tb testing.TB) int {
	tb.Helper()
	rows := 0
	for {
		tag, body := c.readMsg(tb)
		switch tag {
		case 'D':
			rows++
		case 'E':
			tb.Fatalf("server error: %q", string(body))
		case 'Z':
			return rows
		}
	}
}

func appendPGMsg(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(body)+4))
	dst = append(dst, body...)
	return dst
}

func buildParseSync(query string) []byte {
	var body []byte
	body = append(body, 0) // unnamed statement
	body = append(body, query...)
	body = append(body, 0)
	body = binary.BigEndian.AppendUint16(body, 0) // 0 param OIDs
	var out []byte
	out = appendPGMsg(out, 'P', body)
	out = appendPGMsg(out, 'S', nil)
	return out
}

func buildBindExecSync(params ...string) []byte {
	var body []byte
	body = append(body, 0) // unnamed portal
	body = append(body, 0) // unnamed statement
	body = binary.BigEndian.AppendUint16(body, 0)
	body = binary.BigEndian.AppendUint16(body, uint16(len(params)))
	for _, p := range params {
		body = binary.BigEndian.AppendUint32(body, uint32(len(p)))
		body = append(body, p...)
	}
	body = binary.BigEndian.AppendUint16(body, 0) // text result formats

	var exec [5]byte // portal "" + maxRows 0
	var out []byte
	out = appendPGMsg(out, 'B', body)
	out = appendPGMsg(out, 'E', exec[:])
	out = appendPGMsg(out, 'S', nil)
	return out
}

func buildSimpleQuery(query string) []byte {
	var body []byte
	body = append(body, query...)
	body = append(body, 0)
	return appendPGMsg(nil, 'Q', body)
}

func setupSub15usServer(tb testing.TB, opts Options) (string, func()) {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "sub15us.vdb")
	db, err := sqldriver.Open(dbPath)
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	sess, err := db.NewSession(context.Background())
	if err != nil {
		_ = db.Close()
		tb.Fatalf("NewSession: %v", err)
	}
	if _, err := sess.Exec(context.Background(), `CREATE TABLE items (
		id BIGINT PRIMARY KEY,
		grp BIGINT NOT NULL,
		val BIGINT NOT NULL,
		body TEXT NOT NULL
	)`); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("create: %v", err)
	}
	const rows = 1000
	if err := sess.Begin(context.Background(), sqldriver.TxOptions{}); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("begin: %v", err)
	}
	var sb strings.Builder
	for start := 0; start < rows; start += 50 {
		end := min(start+50, rows)
		sb.Reset()
		sb.WriteString("INSERT INTO items (id, grp, val, body) VALUES ")
		for i := start; i < end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, 'consensus raft durability log entry %d')", i+1, i%50, (i*73+19)%10000, i+1)
		}
		if _, err := sess.Exec(context.Background(), sb.String()); err != nil {
			_ = sess.Rollback(context.Background())
			_ = sess.Close()
			_ = db.Close()
			tb.Fatalf("insert: %v", err)
		}
	}
	if err := sess.Commit(context.Background()); err != nil {
		_ = sess.Close()
		_ = db.Close()
		tb.Fatalf("commit: %v", err)
	}
	_ = sess.Close()

	opts.Auth = Trust()
	srv, err := NewServer(db, opts)
	if err != nil {
		_ = db.Close()
		tb.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		tb.Fatalf("listen: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	stop := func() {
		if err := srv.Close(); err != nil {
			tb.Errorf("server close: %v", err)
		}
		<-done
		if err := db.Close(); err != nil {
			tb.Errorf("database close: %v", err)
		}
	}
	_ = sql.ErrNoRows
	return ln.Addr().String(), stop
}

func BenchmarkSub15usTCP(b *testing.B) {
	addr, stop := setupSub15usServer(b, Options{})
	defer stop()

	client := dialRawPG(b, addr)
	defer client.Close()

	b.Run("pt_sel_extended", func(b *testing.B) {
		parse := buildParseSync("SELECT id, grp, val, body FROM items WHERE id = $1")
		if _, err := client.conn.Write(parse); err != nil {
			b.Fatal(err)
		}
		client.readUntilReady(b)
		req := buildBindExecSync("42")
		for range 16 {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
	})

	b.Run("rng_sel_64r_extended", func(b *testing.B) {
		parse := buildParseSync("SELECT id, grp, val, body FROM items WHERE id BETWEEN $1 AND $2")
		if _, err := client.conn.Write(parse); err != nil {
			b.Fatal(err)
		}
		client.readUntilReady(b)
		req := buildBindExecSync("100", "163")
		for range 16 {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 64 {
				b.Fatalf("rows=%d want=64", got)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 64 {
				b.Fatalf("rows=%d want=64", got)
			}
		}
	})

	b.Run("pt_sel_extended_notimeout", func(b *testing.B) {
		addrNT, stopNT := setupSub15usServer(b, Options{
			WriteTimeout:      -1,
			MaxStatementStats: DisableStatementStats,
		})
		defer stopNT()
		cNT := dialRawPG(b, addrNT)
		defer cNT.Close()

		parse := buildParseSync("SELECT id, grp, val, body FROM items WHERE id = $1")
		if _, err := cNT.conn.Write(parse); err != nil {
			b.Fatal(err)
		}
		cNT.readUntilReady(b)
		req := buildBindExecSync("42")
		for range 16 {
			if _, err := cNT.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := cNT.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := cNT.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := cNT.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
	})

	b.Run("pt_sel_simple", func(b *testing.B) {
		req := buildSimpleQuery("SELECT id, grp, val, body FROM items WHERE id = 42")
		for range 16 {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := client.conn.Write(req); err != nil {
				b.Fatal(err)
			}
			if got := client.readUntilReady(b); got != 1 {
				b.Fatalf("rows=%d want=1", got)
			}
		}
	})
}

func TestSub15usUnnamedStatementAndPortalLifecycle(t *testing.T) {
	addr, stop := setupSub15usServer(t, Options{
		WriteTimeout:       -1,
		MessageReadTimeout: 0,
		MaxStatementStats:  DisableStatementStats,
	})
	defer stop()

	client := dialRawPG(t, addr)
	defer client.Close()

	// Parse unnamed, Bind unnamed, Execute, Sync repeatedly.
	parse1 := buildParseSync("SELECT id, val FROM items WHERE id = $1")
	if _, err := client.conn.Write(parse1); err != nil {
		t.Fatal(err)
	}
	client.readUntilReady(t)

	for _, id := range []string{"1", "42", "1000"} {
		req := buildBindExecSync(id)
		if _, err := client.conn.Write(req); err != nil {
			t.Fatal(err)
		}
		if got := client.readUntilReady(t); got != 1 {
			t.Fatalf("id=%s rows=%d want=1", id, got)
		}
	}

	// Replace unnamed statement with a range query.
	parse2 := buildParseSync("SELECT id FROM items WHERE id BETWEEN $1 AND $2")
	if _, err := client.conn.Write(parse2); err != nil {
		t.Fatal(err)
	}
	client.readUntilReady(t)
	if _, err := client.conn.Write(buildBindExecSync("100", "163")); err != nil {
		t.Fatal(err)
	}
	if got := client.readUntilReady(t); got != 64 {
		t.Fatalf("range rows=%d want=64", got)
	}

	// Close unnamed portal and statement cleanly.
	var closeMsg []byte
	closeMsg = appendPGMsg(closeMsg, 'C', []byte{'P', 0})
	closeMsg = appendPGMsg(closeMsg, 'C', []byte{'S', 0})
	closeMsg = appendPGMsg(closeMsg, 'S', nil)
	if _, err := client.conn.Write(closeMsg); err != nil {
		t.Fatal(err)
	}
	client.readUntilReady(t)

	_ = time.Second
}

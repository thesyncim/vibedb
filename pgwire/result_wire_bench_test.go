package pgwire

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// replayConn feeds a server session prepared request bytes and counts, or
// keeps, what it answers, so a measurement holds the server's work only.
type replayConn struct {
	requests chan []byte
	pending  []byte
	ready    chan struct{}
	sent     int64
	writes   int64
	keep     bool
	reply    []byte
}

func newReplayConn() *replayConn {
	return &replayConn{requests: make(chan []byte), ready: make(chan struct{})}
}

func (c *replayConn) Read(b []byte) (int, error) {
	if len(c.pending) == 0 {
		request, ok := <-c.requests
		if !ok {
			return 0, io.EOF
		}
		c.pending = request
	}
	n := copy(b, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

func (c *replayConn) Write(b []byte) (int, error) {
	c.sent += int64(len(b))
	c.writes++
	if c.keep {
		c.reply = append(c.reply, b...)
	}
	// ReadyForQuery ends every reply and is flushed with it.
	if n := len(b); n >= 6 && b[n-6] == msgReadyForQuery && binary.BigEndian.Uint32(b[n-5:]) == 5 {
		c.ready <- struct{}{}
	}
	return len(b), nil
}

func (c *replayConn) roundTrip(request []byte) {
	c.requests <- request
	<-c.ready
}

func (c *replayConn) Close() error                     { return nil }
func (c *replayConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *replayConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *replayConn) SetDeadline(time.Time) error      { return nil }
func (c *replayConn) SetReadDeadline(time.Time) error  { return nil }
func (c *replayConn) SetWriteDeadline(time.Time) error { return nil }

func frontendMsg(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(body)+4))
	return append(dst, body...)
}

// resultShapes are the tables a result is measured on; row fills in one row's
// VALUES tuple after its id.
var resultShapes = []struct {
	name    string
	columns string
	row     func(i int) string
}{
	{"ints", "a BIGINT, b INTEGER, c BIGINT", func(i int) string {
		return fmt.Sprintf("%d, %d, %d", i*7919, i%1000, int64(i)*1_000_003_333)
	}},
	{"mixed", "customer INTEGER, status TEXT, total NUMERIC(12,2), paid BOOLEAN, created TIMESTAMP", func(i int) string {
		return fmt.Sprintf("%d, '%s', %d.%02d, %t, '2026-03-%02d %02d:%02d:%02d'",
			i%977, []string{"open", "shipped", "returned"}[i%3], i*13, i%100, i%4 != 0, i%28+1, i%24, i%60, i%59)
	}},
	{"text", "name TEXT, email TEXT", func(i int) string {
		return fmt.Sprintf("'user number %d', 'user-%06d@example.com'", i, i)
	}},
	{"timestamps", "t TIMESTAMP, z TIMESTAMPTZ", func(i int) string {
		return fmt.Sprintf("'2026-03-%02d %02d:%02d:%02d.%06d', '2026-03-%02dT%02d:%02d:%02dZ'",
			i%28+1, i%24, i%60, i%59, i*37%1_000_000, i%28+1, i%24, i%60, i%59)
	}},
	{"numeric", "p NUMERIC, q NUMERIC(12,4)", func(i int) string {
		return fmt.Sprintf("%d.%03d, -%d.%04d", i*131, i%1000, i, i%10000)
	}},
	{"jsonb", "doc JSONB", func(i int) string {
		return fmt.Sprintf(`'{"a": %d, "tags": ["x", "y"], "name": "item %d"}'`, i, i)
	}},
}

// resultEngines names what answers the query: a memory or file session, or
// "delivery", a finished result that costs nothing to run, which leaves the
// work every engine shares.
var resultEngines = []string{"delivery", "memory", "file"}

// deliveryBackend runs each statement once and answers later executions from
// the rows it still holds.
type deliveryBackend struct{ Backend }

type deliverySession struct{ BackendSession }

type deliveryStatement struct {
	BackendStatement
	cursor sqldriver.Cursor
	ran    bool
}

func (b deliveryBackend) NewSession(ctx context.Context, identity SessionIdentity) (BackendSession, error) {
	session, err := b.Backend.NewSession(ctx, identity)
	return deliverySession{session}, err
}

func (s deliverySession) Prepare(ctx context.Context, sql string) (BackendStatement, error) {
	statement, err := s.BackendSession.Prepare(ctx, sql)
	if err != nil || !strings.HasPrefix(sql, "SELECT") {
		return statement, err
	}
	return &deliveryStatement{BackendStatement: statement}, nil
}

func (s *deliveryStatement) QueryInto(ctx context.Context, args []any, rows *BackendRows) error {
	if !s.ran {
		if err := s.BackendStatement.(*embeddedStatement).Prepared.QueryInto(ctx, args, &s.cursor); err != nil {
			return err
		}
		s.ran = true
	}
	return rows.SetMaterialized(s.cursor.Snapshot(), nil)
}

func (s *deliveryStatement) Close() error {
	_ = s.cursor.Close()
	return s.BackendStatement.Close()
}

func openResultServer(tb testing.TB, engine string) *Server {
	tb.Helper()
	opts := Options{Auth: Trust(), DefaultTypedResults: true}
	var srv *Server
	var err error
	if engine == "memory" {
		session := sqldriver.NewMemorySession()
		srv, err = NewServerWithBackend(NewSessionBackend(
			func(context.Context, SessionIdentity) (*sqldriver.Session, error) { return session, nil }), opts)
	} else {
		db, openErr := sqldriver.Open(filepath.Join(tb.TempDir(), "catalog.vdb"))
		if openErr != nil {
			tb.Fatal(openErr)
		}
		tb.Cleanup(func() { _ = db.Close() })
		backend := Backend(embeddedBackend{database: db})
		if engine == "delivery" {
			backend = deliveryBackend{backend}
		}
		srv, err = NewServerWithBackend(backend, opts)
	}
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = srv.Close() })
	return srv
}

// openResultConn starts a session over a replayConn.
func openResultConn(tb testing.TB, srv *Server) *replayConn {
	tb.Helper()
	conn := newReplayConn()
	done := make(chan struct{})
	go func() { defer close(done); srv.ServeConn(conn) }()
	tb.Cleanup(func() { close(conn.requests); <-done })
	startup := binary.BigEndian.AppendUint32(make([]byte, 4), 196608)
	startup = append(startup, "user\x00bob\x00\x00"...)
	binary.BigEndian.PutUint32(startup, uint32(len(startup)))
	conn.roundTrip(startup)
	return conn
}

func (c *replayConn) mustRun(tb testing.TB, sql string) {
	tb.Helper()
	c.keep, c.reply = true, c.reply[:0]
	c.roundTrip(frontendMsg(nil, 'Q', append([]byte(sql), 0)))
	c.keep = false
	if len(c.reply) == 0 || c.reply[0] == msgErrorResponse {
		tb.Fatalf("%.80s: %q", sql, c.reply)
	}
}

func fillResultTable(tb testing.TB, conn *replayConn, columns string, rows int, row func(int) string) {
	tb.Helper()
	conn.mustRun(tb, "CREATE TABLE r (id BIGINT PRIMARY KEY, "+columns+")")
	for at := 0; at < rows; {
		var sql strings.Builder
		sql.WriteString("INSERT INTO r VALUES ")
		for n := 0; n < 256 && at < rows; n++ {
			if n > 0 {
				sql.WriteByte(',')
			}
			fmt.Fprintf(&sql, "(%d, %s)", at, row(at))
			at++
		}
		conn.mustRun(tb, sql.String())
	}
}

// resultRequest prepares sql on conn and returns the bytes of one execution.
func resultRequest(tb testing.TB, conn *replayConn, sql string, format int16) []byte {
	tb.Helper()
	parse := frontendMsg(nil, msgParse, parseMsg("", sql))
	conn.roundTrip(frontendMsg(parse, msgSync, nil))
	request := frontendMsg(nil, msgBind, bindMsg("", "", nil, nil, []int16{format}))
	request = frontendMsg(request, msgExecute, executeMsg("", 0))
	return frontendMsg(request, msgSync, nil)
}

// retiredInstructions counts the process's instructions where a build
// provides it.
var retiredInstructions func() uint64

// BenchmarkResultWire measures one prepared SELECT * from Bind to
// ReadyForQuery, per row.
func BenchmarkResultWire(b *testing.B) {
	for _, engine := range resultEngines {
		for _, shape := range resultShapes {
			for _, rows := range []int{1, 32, 4096} {
				for _, format := range []int16{formatText, formatBinary} {
					name := fmt.Sprintf("%s/%s/%d/%s", engine, shape.name, rows, []string{"text", "binary"}[format])
					b.Run(name, func(b *testing.B) {
						conn := openResultConn(b, openResultServer(b, engine))
						fillResultTable(b, conn, shape.columns, rows, shape.row)
						request := resultRequest(b, conn, "SELECT * FROM r", format)
						for range 3 {
							conn.roundTrip(request)
						}
						runtime.GC()
						sent := conn.sent
						b.ReportAllocs()
						b.ResetTimer()
						var start uint64
						if retiredInstructions != nil {
							start = retiredInstructions()
						}
						for range b.N {
							conn.roundTrip(request)
						}
						b.StopTimer()
						total := float64(b.N) * float64(rows)
						if retiredInstructions != nil {
							b.ReportMetric(float64(retiredInstructions()-start)/total, "instr/row")
						}
						b.ReportMetric(float64(b.Elapsed().Nanoseconds())/total, "ns/row")
						b.ReportMetric(float64(conn.sent-sent)/total, "wireB/row")
					})
				}
			}
		}
	}
}

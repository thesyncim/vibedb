package pgwire

import (
	"bytes"
	"context"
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

type benchMemConn struct {
	r bytes.Reader
}

func (c *benchMemConn) Read(p []byte) (int, error)         { return c.r.Read(p) }
func (c *benchMemConn) Write(p []byte) (int, error)        { return len(p), nil }
func (c *benchMemConn) Close() error                       { return nil }
func (c *benchMemConn) LocalAddr() net.Addr                { return nil }
func (c *benchMemConn) RemoteAddr() net.Addr               { return nil }
func (c *benchMemConn) SetDeadline(time.Time) error        { return nil }
func (c *benchMemConn) SetReadDeadline(time.Time) error    { return nil }
func (c *benchMemConn) SetWriteDeadline(time.Time) error   { return nil }

func encodeBenchCopyInWire(payload []byte) []byte {
	// Frame CopyData ('d') + CopyDone ('c').
	out := make([]byte, 0, 5+len(payload)+5)
	out = append(out, msgCopyData)
	out = binary.BigEndian.AppendUint32(out, uint32(4+len(payload)))
	out = append(out, payload...)
	out = append(out, msgCopyDone)
	out = binary.BigEndian.AppendUint32(out, 4)
	return out
}

func BenchmarkParse50Tables(b *testing.B) {
	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "parse50.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	setupSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	execDDL := func(sql string) {
		stmt, prepErr := setupSess.Prepare(ctx, sql)
		if prepErr != nil {
			b.Fatalf("prepare %q: %v", sql, prepErr)
		}
		if _, execErr := stmt.Exec(ctx, nil); execErr != nil {
			_ = stmt.Close()
			b.Fatalf("exec %q: %v", sql, execErr)
		}
		_ = stmt.Close()
	}
	for i := 0; i < 50; i++ {
		execDDL(fmt.Sprintf(
			`CREATE TABLE tbl_%02d (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT, dept TEXT, score DOUBLE PRECISION, qty INTEGER, active BOOLEAN, note TEXT)`,
			i,
		))
		execDDL(fmt.Sprintf(`CREATE INDEX tbl_%02d_email_idx ON tbl_%02d (email)`, i, i))
		execDDL(fmt.Sprintf(`CREATE INDEX tbl_%02d_dept_idx ON tbl_%02d (dept)`, i, i))
	}
	_ = setupSess.Close()

	srv, err := NewServer(db, Options{Auth: Trust(), Database: "bench"})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	for _, typed := range []bool{false, true} {
		name := "default"
		if typed {
			name = "typed_results=on"
		}
		b.Run(name, func(b *testing.B) {
			sqlSess, err := srv.backend.NewSession(ctx, SessionIdentity{User: "tester", Database: "bench"})
			if err != nil {
				b.Fatal(err)
			}
			defer sqlSess.Close()

			s := &session{
				server:       srv,
				sql:          sqlSess,
				w:            newWriter(io.Discard, 64<<10),
				statements:   make(map[string]*prepared),
				portals:      make(map[string]*portal),
				user:         "tester",
				database:     "bench",
				typedResults: typed,
			}
			defer func() {
				s.clearSimpleCache()
				if s.rowDescParser != nil {
					s.rowDescParser.Release()
				}
			}()

			const q = `SELECT id, name, email, dept, score, qty, active, note FROM tbl_25 WHERE id = $1`
			// Warm one prepare so catalog cache (when present) is primed.
			warm, err := s.prepare("", q, nil)
			if err != nil {
				b.Fatal(err)
			}
			warm.release()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p, err := s.prepare("", q, nil)
				if err != nil {
					b.Fatal(err)
				}
				p.release()
			}
		})
	}
}

func BenchmarkCopyFromStdin500Rows(b *testing.B) {
	var payload strings.Builder
	for i := 0; i < 500; i++ {
		fmt.Fprintf(&payload, "row-%05d\titem-name-%05d\t%d\tt\n", i, i, i*3)
	}
	wire := encodeBenchCopyInWire([]byte(payload.String()))

	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "copyin500.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	ctx := context.Background()
	sqlSess, err := srv.backend.NewSession(ctx, SessionIdentity{User: "postgres", Database: "test"})
	if err != nil {
		b.Fatal(err)
	}
	defer sqlSess.Close()

	createStmt, err := sqlSess.Prepare(ctx, `CREATE TABLE copy_bench (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := createStmt.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	_ = createStmt.Close()

	cmd, err := parseCopyCommand(`COPY copy_bench (id, name, qty, active) FROM STDIN`)
	if err != nil {
		b.Fatal(err)
	}

	conn := &benchMemConn{}
	s := &session{
		server:        srv,
		sql:           sqlSess,
		conn:          conn,
		r:             newReader(conn, 64<<10),
		w:             newWriter(io.Discard, 64<<10),
		statements:    make(map[string]*prepared),
		portals:       make(map[string]*portal),
		user:          "postgres",
		database:      "test",
		copyChunkRows: 64,
	}

	b.ReportAllocs()
	b.SetBytes(int64(payload.Len()))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		dropStmt, err := sqlSess.Prepare(ctx, `DROP TABLE copy_bench`)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := dropStmt.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		_ = dropStmt.Close()
		recreateStmt, err := sqlSess.Prepare(ctx, `CREATE TABLE copy_bench (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := recreateStmt.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		_ = recreateStmt.Close()
		conn.r.Reset(wire)
		s.r.br.Reset(conn)
		b.StartTimer()

		if err := s.executeCopyFromStdin(cmd); err != nil {
			b.Fatal(err)
		}
		if err := s.w.flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCopyToStdout5000Rows(b *testing.B) {
	const totalRows = 5000
	db, err := sqldriver.Open(filepath.Join(b.TempDir(), "copyout5000.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	setupSess, err := db.NewSession(ctx)
	if err != nil {
		b.Fatal(err)
	}
	createStmt, err := setupSess.Prepare(ctx, `CREATE TABLE copy_out_bench (id TEXT PRIMARY KEY, name TEXT, qty INTEGER, active BOOLEAN)`)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := createStmt.Exec(ctx, nil); err != nil {
		b.Fatal(err)
	}
	_ = createStmt.Close()

	// Seed 5000 rows in batches of 64.
	var sb strings.Builder
	for start := 0; start < totalRows; start += 64 {
		sb.Reset()
		sb.WriteString(`INSERT INTO copy_out_bench (id, name, qty, active) VALUES `)
		limit := min(64, totalRows-start)
		for j := 0; j < limit; j++ {
			if j > 0 {
				sb.WriteByte(',')
			}
			id := start + j
			fmt.Fprintf(&sb, "('r-%05d', 'name-%05d', %d, true)", id, id, id)
		}
		ins, err := setupSess.Prepare(ctx, sb.String())
		if err != nil {
			b.Fatal(err)
		}
		if _, err := ins.Exec(ctx, nil); err != nil {
			b.Fatal(err)
		}
		_ = ins.Close()
	}
	_ = setupSess.Close()

	srv, err := NewServer(db, Options{Database: "test", Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.Close()

	sqlSess, err := srv.backend.NewSession(ctx, SessionIdentity{User: "postgres", Database: "test"})
	if err != nil {
		b.Fatal(err)
	}
	defer sqlSess.Close()

	s := &session{
		server:     srv,
		sql:        sqlSess,
		w:          newWriter(io.Discard, 64<<10),
		statements: make(map[string]*prepared),
		portals:    make(map[string]*portal),
		user:       "postgres",
		database:   "test",
	}
	cmd, err := parseCopyCommand(`COPY (SELECT id, name, qty, active FROM copy_out_bench) TO STDOUT`)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.executeCopyToStdout(cmd); err != nil {
			b.Fatal(err)
		}
		if err := s.w.flush(); err != nil {
			b.Fatal(err)
		}
	}
}

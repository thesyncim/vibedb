package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// Exercise the entire buffered worker turn with a synchronous backend. Only
// wire framing, dispatch and reply generation are charged to the measurement.
type wireInsertProbe struct {
	BackendStatement
	declineBatch bool
	calls        int
	invalid      bool
	unclipped    bool
}

func (*wireInsertProbe) Kind() sqlast.Kind { return sqlast.KindInsert }
func (*wireInsertProbe) ReturnsRows() bool { return false }
func (p *wireInsertProbe) ExecDirectPGv3InsertBatch(_ context.Context, rows []sqldriver.DirectInsertRow, params int, affected []int64, errs []error) bool {
	p.calls++
	for i := range rows {
		args := &rows[i].Args
		if len(args[1].TextVal) != cap(args[1].TextVal) {
			p.unclipped = true
		}
		if params != 2 || args[0].IsText || args[0].IntVal != 4096 || !args[1].IsText || string(args[1].TextVal) != "abc" {
			p.invalid = true
		}
		affected[i], errs[i] = 1, nil
	}
	if p.declineBatch && len(rows) > 1 {
		// Backends can coerce parameter slots before declining a batch.
		rows[0] = sqldriver.DirectInsertRow{}
		return false
	}
	return true
}

func binaryWriteFixture() (*session, *x5CountingConn, *wireInsertProbe, []byte) {
	conn := &x5CountingConn{}
	s := (*Server)(nil).newSession(conn)
	probe := &wireInsertProbe{}
	s.binaryStmts = []*prepared{{runtime: probe, wireParams: 2}}
	frame := []byte{binOpExecTypedInsert, 0, 0, 2, 0, 0, 0, 0, binTypedArgInt64}
	frame = binary.BigEndian.AppendUint64(frame, 4096)
	frame = append(frame, binTypedArgText, 0, 3, 'a', 'b', 'c')
	return s, conn, probe, frame
}

var errWriteProbe = errors.New("test insert failed")

func binaryWriteCases() []struct {
	name string
	run  func() bool
} {
	s, c, p, frame := binaryWriteFixture()
	return []struct {
		name string
		run  func() bool
	}{
		{"TypedInsert", func() bool {
			c.in.Reset(frame)
			return s.runOneBinaryTurn() && !p.invalid && p.calls > 0
		}},
		{"MixedCounts", func() bool {
			s.fusedFlusher.dmlAffected[0], s.fusedFlusher.dmlAffected[1] = 0, 2
			return s.writeBinaryWrites(2)
		}},
		{"MixedError", func() bool {
			s.fusedFlusher.dmlErrs[1] = errWriteProbe
			return s.writeBinaryWrites(2)
		}},
	}
}

func BenchmarkBinaryWriteTurn(b *testing.B) {
	for _, tc := range binaryWriteCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if !tc.run() {
					b.Fatal("invalid write")
				}
			}
		})
	}
}

func TestBinaryWriteTurnZeroAlloc(t *testing.T) {
	// AllocsPerRun counts the whole process. Run the exact check away from
	// background work left by other server tests, without retries or rounding.
	const isolated = "VIBEDB_ISOLATED_BINARY_WRITE"
	if os.Getenv(isolated) != "1" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(exe, "-test.run=^TestBinaryWriteTurnZeroAlloc$", "-test.cpu=1")
		cmd.Env = append(os.Environ(), isolated+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("binary write allocation check: %v\n%s", err, out)
		}
		return
	}
	for _, tc := range binaryWriteCases() {
		t.Run(tc.name, func(t *testing.T) {
			if n := testing.AllocsPerRun(1, func() {
				for range 64 {
					if !tc.run() {
						t.Fatal("invalid write")
					}
				}
			}); n != 0 {
				t.Fatalf("got %g allocations in 64 turns", n)
			}
		})
	}
}

func checkInsertReleased(t *testing.T, s *session) {
	t.Helper()
	for i := range s.fusedFlusher.insRows {
		for j, arg := range s.fusedFlusher.insRows[i].Args {
			if arg.TextVal != nil {
				t.Fatalf("row %d arg %d retains input", i, j)
			}
		}
	}
}

func TestBinaryInsertReleasesPartialInput(t *testing.T) {
	s, c, p, frame := binaryWriteFixture()
	partial := []byte{binOpExecTypedInsert, 0, 0, 2, 0, 0, 0, 0, binTypedArgText, 0, 1, 'x', binTypedArgInt64, 1}
	c.in.Reset(append(append([]byte(nil), frame...), partial...))
	if !s.runOneBinaryTurn() || p.calls != 1 || p.invalid || p.unclipped {
		t.Fatal("complete first row not executed")
	}
	checkInsertReleased(t, s)
	if s.runOneBinaryTurn() || p.calls != 1 {
		t.Fatal("partial row executed")
	}
	checkInsertReleased(t, s)
}

func TestBinaryReplyReuse(t *testing.T) {
	s, c, _, _ := binaryWriteFixture()
	var out bytes.Buffer
	c.out = &out
	for _, length := range []int{0, 1, 139, 140, 144, 290, 4096, 4097} {
		out.Reset()
		msg := strings.Repeat("x", length)
		if err := s.writeBinaryError(binStatusError, msg); err != nil {
			t.Fatal(err)
		}
		n := min(length, 4096)
		encoded := out.Bytes()
		if len(encoded) != n+5 || encoded[0] != binStatusError || int(binary.BigEndian.Uint32(encoded[1:5])) != n || string(encoded[5:]) != msg[:n] {
			t.Fatalf("bad error frame length %d", length)
		}
	}
	out.Reset()
	for i := range pipeDMLMaxBatch {
		s.fusedFlusher.dmlAffected[i] = int64(i)
	}
	if !s.writeBinaryWrites(pipeDMLMaxBatch) {
		t.Fatal("write failed")
	}
	for i := range pipeDMLMaxBatch {
		b := out.Next(binReplyHdrLen)
		if len(b) != binReplyHdrLen || b[0] != binStatusOK || int(binary.BigEndian.Uint32(b[1:5])) != i || binary.BigEndian.Uint32(b[5:9]) != 0 {
			t.Fatalf("stale reply %d: %x", i, b)
		}
	}
}

type wireFallbackProbe struct {
	BackendStatement
	cursor     query.Cursor
	release    func() error
	selectRows bool
	calls      int
}

func (p *wireFallbackProbe) Kind() sqlast.Kind {
	if p.selectRows {
		return sqlast.KindSelect
	}
	return sqlast.KindInsert
}
func (p *wireFallbackProbe) ReturnsRows() bool { return p.selectRows }
func (p *wireFallbackProbe) check(args []any) error {
	p.calls++
	if len(args) != 3 {
		return errWriteProbe
	}
	for i, n := range [3]int64{8809, 4096, 8809} {
		if v, ok := args[i].(*int64); !ok || *v != n {
			return errWriteProbe
		}
	}
	return nil
}
func (p *wireFallbackProbe) Exec(_ context.Context, args []any) (sqldriver.Result, error) {
	return sqldriver.Result{RowsAffected: 1}, p.check(args)
}
func (p *wireFallbackProbe) QueryInto(_ context.Context, args []any, rows *BackendRows) error {
	if err := p.check(args); err != nil {
		return err
	}
	return rows.SetMaterialized(p.cursor, p.release)
}

func TestBinaryFallbackZeroAlloc(t *testing.T) {
	s, c, _, _ := binaryWriteFixture()
	var out bytes.Buffer
	c.out = &out
	closed := 0
	p := &wireFallbackProbe{
		cursor:  query.NewTextCursor("field", "result"),
		release: func() error { closed++; return nil },
	}
	stmt := &prepared{runtime: p, paramOrder: []int{2, 1, 2}, wireParams: 2, cols: []column{{name: "field", typ: typeText}}}
	for _, isQuery := range []bool{false, true} {
		p.selectRows = isQuery
		if count := testing.AllocsPerRun(1, func() {
			for range 64 {
				out.Reset()
				if !s.execBinaryWorker(stmt, binFlagBinaryResult, [2]int64{4096, 8809}, 2) || out.Len() < binReplyHdrLen || out.Bytes()[0] != binStatusOK || binary.BigEndian.Uint32(out.Bytes()[1:5]) != 1 {
					t.Fatalf("invalid result %x", out.Bytes())
				}
				if (out.Len() > binReplyHdrLen) != isQuery || s.sparePortal == nil || s.sparePortal.runtime.open || s.rows.schema != nil || len(s.rows.cols) > 0 && s.rows.cols[0].cells != nil {
					t.Fatal("cursor or argument slots leaked")
				}
			}
		}); count != 0 {
			t.Fatalf("query=%v: %g allocations", isQuery, count)
		}
	}
	if closed != 128 || p.calls != 256 {
		t.Fatalf("closed %d called %d", closed, p.calls)
	}
	p.release = func() error { return errWriteProbe }
	out.Reset()
	if !s.execBinaryWorker(stmt, binFlagBinaryResult, [2]int64{4096, 8809}, 2) || out.Bytes()[0] != binStatusError {
		t.Fatal("cursor close failure lost")
	}
}

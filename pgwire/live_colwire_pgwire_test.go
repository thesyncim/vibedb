package pgwire

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// fakeColwireBackend serves pre-encoded colwire batches through a real
// pgwire.Server session using either SetMaterialized (baseline),
// SetColwireBatch (single direct batch), or SetColwireStream (multi-batch direct).
type fakeColwireBackend struct {
	mode   string // "materialized", "batch", "stream"
	name   string
	cols   []column
	wire   []byte
	chunks [][]byte
}

func (b *fakeColwireBackend) NewSession(context.Context, SessionIdentity) (BackendSession, error) {
	return &fakeColwireSession{b: b}, nil
}

type fakeColwireSession struct {
	b *fakeColwireBackend
}

func (s *fakeColwireSession) State() sqldriver.SessionState         { return sqldriver.SessionIdle }
func (s *fakeColwireSession) MarkFailed()                           {}
func (s *fakeColwireSession) SetCancelFlag(*query.CancelFlag) error { return nil }
func (s *fakeColwireSession) SetResultLimits(int, int64) error      { return nil }
func (s *fakeColwireSession) SetIntermediateLimit(int64) error      { return nil }
func (s *fakeColwireSession) Begin(context.Context, sqldriver.TxOptions) error {
	return nil
}
func (s *fakeColwireSession) Commit(context.Context) error   { return nil }
func (s *fakeColwireSession) Rollback(context.Context) error { return nil }
func (s *fakeColwireSession) Savepoint(context.Context, string) error {
	return nil
}
func (s *fakeColwireSession) ReleaseSavepoint(context.Context, string) error {
	return nil
}
func (s *fakeColwireSession) RollbackTo(context.Context, string) error {
	return nil
}
func (s *fakeColwireSession) Tables(context.Context) ([]sqldriver.TableInfo, error) {
	return nil, nil
}
func (s *fakeColwireSession) Close() error { return nil }
func (s *fakeColwireSession) Prepare(context.Context, string) (BackendStatement, error) {
	return &fakeColwireStmt{b: s.b}, nil
}

type fakeColwireStmt struct {
	b   *fakeColwireBackend
	dec colwire.Decoder
}

func (st *fakeColwireStmt) Kind() sqlast.Kind                 { return sqlast.KindSelect }
func (st *fakeColwireStmt) ReturnsRows() bool                 { return true }
func (st *fakeColwireStmt) NumParams() int                    { return 0 }
func (st *fakeColwireStmt) ParamKind(int) sqldriver.ParamKind { return sqldriver.ParamScalar }
func (st *fakeColwireStmt) ParamPosition(int) int             { return 0 }
func (st *fakeColwireStmt) Columns() []string {
	out := make([]string, len(st.b.cols))
	for i, c := range st.b.cols {
		out[i] = c.name
	}
	return out
}
func (st *fakeColwireStmt) AppendSchema(dst []query.OutputColumn) []query.OutputColumn {
	for _, c := range st.b.cols {
		rep := query.OutputJSON
		switch c.typ.oid {
		case oidInt8:
			rep = query.OutputSQLInt8
		case oidInt4:
			rep = query.OutputSQLInt4
		case oidInt2:
			rep = query.OutputSQLInt2
		case oidFloat8:
			rep = query.OutputSQLFloat8
		case oidBool:
			rep = query.OutputSQLBool
		case oidText:
			rep = query.OutputSQLText
		case oidVarchar:
			rep = query.OutputSQLVarchar
		case oidName:
			rep = query.OutputSQLName
		case oidBPChar:
			rep = query.OutputSQLBPChar
		case oidNumeric:
			rep = query.OutputSQLNumeric
		case oidDate:
			rep = query.OutputSQLDate
		case oidTimestamp:
			rep = query.OutputSQLTimestamp
		case oidTimestamptz:
			rep = query.OutputSQLTimestampTZ
		}
		dst = append(dst, query.OutputColumn{Representation: rep})
	}
	return dst
}
func (st *fakeColwireStmt) Exec(context.Context, []any) (sqldriver.Result, error) {
	return sqldriver.Result{}, nil
}
func (st *fakeColwireStmt) QueryInto(_ context.Context, _ []any, rows *BackendRows) error {
	switch st.b.mode {
	case "batch":
		if _, err := st.dec.Decode(st.b.wire); err != nil {
			return err
		}
		return rows.SetColwireBatch(&st.dec, nil)
	case "stream":
		return rows.SetColwireStream(&fakeColwireStream{chunks: st.b.chunks, dec: &st.dec})
	default:
		if _, err := st.dec.Decode(st.b.wire); err != nil {
			return err
		}
		res := query.Result{
			RowCount: st.dec.Rows(),
			Columns:  make([]query.ResultColumn, len(st.b.cols)),
		}
		for i, c := range st.b.cols {
			cells, err := st.dec.Column(i)
			if err != nil {
				return err
			}
			res.Columns[i] = query.ResultColumn{Header: c.name, Cells: cells}
		}
		cur, err := query.NewResultCursor(&res)
		if err != nil {
			return err
		}
		return rows.SetMaterialized(cur, nil)
	}
}
func (st *fakeColwireStmt) Close() error { return nil }

type fakeColwireStream struct {
	chunks [][]byte
	idx    int
	dec    *colwire.Decoder
}

func (s *fakeColwireStream) NextColwireBatch() (*colwire.Decoder, bool, error) {
	if s.idx >= len(s.chunks) {
		return nil, false, nil
	}
	chunk := s.chunks[s.idx]
	s.idx++
	if _, err := s.dec.Decode(chunk); err != nil {
		return nil, false, err
	}
	return s.dec, true, nil
}
func (s *fakeColwireStream) Close() error { return nil }

// runLivePGWireQuery executes one prepared SELECT over a live pgwire.Server
// session with the specified result format codes and returns raw DataRow frames.
func runLivePGWireQuery(t testing.TB, mode string, cols []column, formats []int16, wire []byte, chunks [][]byte, maxRows int32) []byte {
	t.Helper()
	// Use a direct in-memory session loop so exact column OIDs (incl. UUID/JSONB)
	// match the fixture schema without needing a catalog table.
	srv := &Server{opts: Options{MessageReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}}
	var outBuf bytes.Buffer
	var req []byte
	req = appendLiveCWPGFramed(req, msgBind, buildLiveCWPGBindBody("", "s1", nil, nil, formats))
	if maxRows > 0 {
		// Drain all pages of the suspended portal.
		for range 100 {
			req = appendLiveCWPGFramed(req, msgExecute, buildLiveCWPGExecuteBody("", maxRows))
		}
	} else {
		req = appendLiveCWPGFramed(req, msgExecute, buildLiveCWPGExecuteBody("", 0))
	}
	req = appendLiveCWPGFramed(req, msgSync, nil)
	req = appendLiveCWPGFramed(req, msgTerminate, nil)

	conn := &captureConn{r: bytes.NewReader(req), w: &outBuf}
	s := newSession(srv, conn)
	stmt := &prepared{
		name:    "s1",
		sql:     "SELECT 1",
		kind:    kindSelect,
		cols:    cols,
		runtime: &fakeColwireStmt{b: &fakeColwireBackend{mode: mode, cols: cols, wire: wire, chunks: chunks}},
	}
	s.statements["s1"] = stmt
	if err := s.loop(); err != nil {
		t.Fatalf("mode=%s loop: %v", mode, err)
	}
	return extractDataRows(t, outBuf.Bytes())
}

type captureConn struct {
	net.Conn
	r *bytes.Reader
	w *bytes.Buffer
}

func (c *captureConn) Read(p []byte) (int, error)       { return c.r.Read(p) }
func (c *captureConn) Write(p []byte) (int, error)      { return c.w.Write(p) }
func (c *captureConn) Close() error                     { return nil }
func (c *captureConn) LocalAddr() net.Addr              { return dummyPipeAddr("l") }
func (c *captureConn) RemoteAddr() net.Addr             { return dummyPipeAddr("r") }
func (c *captureConn) SetDeadline(time.Time) error      { return nil }
func (c *captureConn) SetReadDeadline(time.Time) error  { return nil }
func (c *captureConn) SetWriteDeadline(time.Time) error { return nil }

type dummyPipeAddr string

func (a dummyPipeAddr) Network() string { return "tcp" }
func (a dummyPipeAddr) String() string  { return string(a) }

func appendLiveCWPGFramed(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag)
	dst = binary.BigEndian.AppendUint32(dst, uint32(4+len(body)))
	return append(dst, body...)
}

func buildLiveCWPGBindBody(portal, stmt string, paramFmt []int16, params [][]byte, resFmt []int16) []byte {
	var b []byte
	b = append(append(b, portal...), 0)
	b = append(append(b, stmt...), 0)
	b = binary.BigEndian.AppendUint16(b, uint16(len(paramFmt)))
	for _, f := range paramFmt {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(params)))
	for _, p := range params {
		if p == nil {
			b = binary.BigEndian.AppendUint32(b, 0xffffffff)
			continue
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
		b = append(b, p...)
	}
	b = binary.BigEndian.AppendUint16(b, uint16(len(resFmt)))
	for _, f := range resFmt {
		b = binary.BigEndian.AppendUint16(b, uint16(f))
	}
	return b
}

func buildLiveCWPGExecuteBody(portal string, maxRows int32) []byte {
	var b []byte
	b = append(append(b, portal...), 0)
	return binary.BigEndian.AppendUint32(b, uint32(maxRows))
}

func extractDataRows(t testing.TB, wire []byte) []byte {
	t.Helper()
	var rows []byte
	for len(wire) > 0 {
		if len(wire) < 5 {
			t.Fatalf("truncated backend message: %x", wire)
		}
		tag := wire[0]
		ln := int(binary.BigEndian.Uint32(wire[1:5]))
		if 1+ln > len(wire) {
			t.Fatalf("truncated body for tag %q", tag)
		}
		if tag == msgErrorResponse {
			t.Fatalf("unexpected ErrorResponse: %q", wire[:1+ln])
		}
		if tag == msgDataRow {
			rows = append(rows, wire[:1+ln]...)
		}
		wire = wire[1+ln:]
	}
	return rows
}

func TestLiveColwirePGWireParity(t *testing.T) {
	for _, rows := range []int{1, 32, 257} {
		for _, fx := range buildPGDirectFixtures(t, rows) {
			t.Run(fmt.Sprintf("%s/rows=%d", fx.name, rows), func(t *testing.T) {
				want := runLivePGWireQuery(t, "materialized", fx.cols, fx.formats, fx.wire, nil, 0)
				gotBatch := runLivePGWireQuery(t, "batch", fx.cols, fx.formats, fx.wire, nil, 0)
				if !bytes.Equal(gotBatch, want) {
					t.Fatalf("batch mismatch:\n got (%d B)\nwant (%d B)", len(gotBatch), len(want))
				}
				gotStream := runLivePGWireQuery(t, "stream", fx.cols, fx.formats, nil, [][]byte{fx.wire, fx.wire}, 0)
				wantStream := append(append([]byte(nil), want...), want...)
				if !bytes.Equal(gotStream, wantStream) {
					t.Fatalf("stream mismatch:\n got (%d B)\nwant (%d B)", len(gotStream), len(wantStream))
				}
			})
		}
	}

	// Portal suspension across stateful multi-shape JSON (maxRows=7 over 35 rows).
	t.Run("portal_suspension_multi_json", func(t *testing.T) {
		cols := []column{{name: "doc", typ: typeJSONB}}
		formats := []int16{formatBinary}
		wire := buildMultiShapeJSONWire(t, 35)
		want := runLivePGWireQuery(t, "materialized", cols, formats, wire, nil, 7)
		got := runLivePGWireQuery(t, "batch", cols, formats, wire, nil, 7)
		if !bytes.Equal(got, want) {
			t.Fatalf("suspended portal mismatch:\n got (%d B)\nwant (%d B)", len(got), len(want))
		}
	})

	// Large batch exceeding retainedBuffer so sendRuntimeRows triggers multi-flush
	// and verifyPlannedRange before the first TCP send.
	t.Run("large_batch_multi_flush_and_verify", func(t *testing.T) {
		cols := []column{
			{name: "i2", typ: typeInt2},
			{name: "i4", typ: typeInt4},
			{name: "i8", typ: typeInt8},
			{name: "b", typ: typeBool},
			{name: "f8", typ: typeFloat8},
			{name: "u", typ: typeUUID},
			{name: "d", typ: typeDate},
			{name: "ts", typ: typeTimestamp},
			{name: "tsz", typ: typeTimestamptz},
			{name: "txt", typ: typeText},
			{name: "vc", typ: typeVarchar},
			{name: "nm", typ: typeName},
			{name: "bp", typ: typeBPChar},
			{name: "jb", typ: typeJSONB},
		}
		formats := []int16{formatBinary}
		wire := buildAllTypesWire(t, 2048)
		want := runLivePGWireQuery(t, "materialized", cols, formats, wire, nil, 0)
		got := runLivePGWireQuery(t, "batch", cols, formats, wire, nil, 0)
		if !bytes.Equal(got, want) {
			t.Fatalf("large batch mismatch:\n got (%d B)\nwant (%d B)", len(got), len(want))
		}
	})

	// Mid-batch exponent fallback through live BackendRows.
	t.Run("mid_batch_exponent_fallback_live", func(t *testing.T) {
		cols := []column{{name: "id", typ: typeInt8}, {name: "n", typ: typeNumeric}}
		formats := []int16{formatText, formatText}
		wire := encodeFixtureBatch(t, cols, 12, func(enc *colwire.Encoder, r int) {
			enc.AppendCell(0, query.Int64Cell(int64(r)))
			if r == 5 {
				enc.AppendSpelling(1, []byte(`1.25e3`))
			} else {
				enc.AppendSpelling(1, []byte(`42.50`))
			}
		})
		want := runLivePGWireQuery(t, "materialized", cols, formats, wire, nil, 0)
		got := runLivePGWireQuery(t, "batch", cols, formats, wire, nil, 0)
		if !bytes.Equal(got, want) {
			t.Fatalf("mid-batch live fallback mismatch:\n got: %q\nwant: %q", got, want)
		}
	})
}

func TestLiveColwirePGWireZeroAllocs(t *testing.T) {
	var dec colwire.Decoder
	var enc rowEncoder
	var rows BackendRows
	dst := make([]byte, 0, 256<<10)

	for _, fx := range buildPGDirectFixtures(t, 128) {
		t.Run(fx.name, func(t *testing.T) {
			if _, err := dec.Decode(fx.wire); err != nil {
				t.Fatal(err)
			}
			run := func() {
				enc.reset(fx.cols, fx.formats)
				if err := rows.SetColwireBatch(&dec, nil); err != nil {
					panic(err)
				}
				for !enc.last {
					n, err := rows.nextRun(128, &enc)
					if err != nil {
						panic(err)
					}
					if n == 0 {
						break
					}
					dst, _, err = enc.appendRows(dst[:0], 0, n, 256<<10)
					if err != nil {
						panic(err)
					}
				}
				if err := rows.Close(); err != nil {
					panic(err)
				}
				enc.release()
			}
			run()
			if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
				t.Fatalf("%s live BackendRows+rowEncoder colwire allocs = %v, want 0", fx.name, allocs)
			}
		})
	}
}

func BenchmarkLiveColwirePGWire(b *testing.B) {
	for _, rows := range []int{1, 32, 1024, 4096} {
		for _, fx := range buildPGDirectFixtures(b, rows) {
			switch fx.name {
			case "int", "int_binary", "mixed", "all_types_text", "all_types_binary",
				"json_shapes", "jsonb_binary_shapes", "multi_json_text", "multi_jsonb_binary",
				"escaped_text", "timestamp_binary":
			default:
				continue
			}
			for _, mode := range []string{"materialized", "batch"} {
				label := "before"
				if mode == "batch" {
					label = "after"
				}
				b.Run(fmt.Sprintf("%s/rows=%d/%s", fx.name, rows, label), func(b *testing.B) {
					var dec colwire.Decoder
					var enc rowEncoder
					var br BackendRows
					dst := make([]byte, 0, 2<<20)
					var wireBytes int

					runOnce := func() {
						if _, err := dec.Decode(fx.wire); err != nil {
							b.Fatal(err)
						}
						enc.reset(fx.cols, fx.formats)
						if mode == "batch" {
							if err := br.SetColwireBatch(&dec, nil); err != nil {
								b.Fatal(err)
							}
						} else {
							res := query.Result{
								RowCount: dec.Rows(),
								Columns:  make([]query.ResultColumn, len(fx.cols)),
							}
							for i, c := range fx.cols {
								cells, err := dec.Column(i)
								if err != nil {
									b.Fatal(err)
								}
								res.Columns[i] = query.ResultColumn{Header: c.name, Cells: cells}
							}
							cur, err := query.NewResultCursor(&res)
							if err != nil {
								b.Fatal(err)
							}
							if err := br.SetMaterialized(cur, nil); err != nil {
								b.Fatal(err)
							}
						}
						dst = dst[:0]
						for !enc.last {
							n, err := br.nextRun(1<<20, &enc)
							if err != nil {
								b.Fatal(err)
							}
							if n == 0 {
								break
							}
							for at := 0; at < n; {
								var err error
								dst, at, err = enc.appendRows(dst, at, n, 2<<20)
								if err != nil {
									b.Fatal(err)
								}
							}
						}
						wireBytes = len(dst)
						if err := br.Close(); err != nil {
							b.Fatal(err)
						}
						enc.release()
					}
					runOnce()
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						runOnce()
					}
					b.StopTimer()
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
					b.ReportMetric(float64(wireBytes)/float64(rows), "wireB/row")
				})
			}
		}
	}
}

// Keep unused imports referenced if build tags vary.
var _ = io.EOF

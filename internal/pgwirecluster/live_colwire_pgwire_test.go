package pgwirecluster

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
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// fakeColwireBackend serves pre-encoded colwire batches through a real
// pgwire.Server session using either SetMaterialized (baseline),
// ColwireSource.ResetBatch (single direct batch), or ColwireSource.ResetStream
// (multi-batch direct).
type fakeColwireBackend struct {
	mode   string // "materialized", "batch", "stream"
	cols   []column
	wire   []byte
	chunks [][]byte
}

func (b *fakeColwireBackend) NewSession(context.Context, pgwire.SessionIdentity) (pgwire.BackendSession, error) {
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
func (s *fakeColwireSession) Prepare(context.Context, string) (pgwire.BackendStatement, error) {
	return &fakeColwireStmt{b: s.b}, nil
}

type fakeColwireStmt struct {
	b   *fakeColwireBackend
	dec colwire.Decoder
	src ColwireSource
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
func (st *fakeColwireStmt) QueryInto(_ context.Context, _ []any, rows *pgwire.BackendRows) error {
	switch st.b.mode {
	case "batch":
		if _, err := st.dec.Decode(st.b.wire); err != nil {
			return err
		}
		if err := st.src.ResetBatch(&st.dec, nil); err != nil {
			return err
		}
		return rows.SetDirectSource(&st.src)
	case "stream":
		if err := st.src.ResetStream(&fakeColwireStream{chunks: st.b.chunks, dec: &st.dec}); err != nil {
			return err
		}
		return rows.SetDirectSource(&st.src)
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

func hasDirectOnlyOID(cols []column) bool {
	for _, c := range cols {
		if c.typ.oid == oidUUID || c.typ.oid == oidJSONB {
			return true
		}
	}
	return false
}

// runDirectSourceQuery runs ColwireSource directly against the exact column
// OIDs (used for UUID/JSONB fixtures where BackendStatement.AppendSchema has no
// distinct OutputRepresentation without a catalog table).
func runDirectSourceQuery(t testing.TB, mode string, cols []column, formats []int16, wire []byte, chunks [][]byte, maxRows int32) []byte {
	t.Helper()
	dcols := directCols(cols)
	var dec colwire.Decoder
	var src ColwireSource
	var enc pgwire.CellRowEncoder
	var dst []byte
	limit := int(maxRows)
	if limit <= 0 {
		limit = 1 << 20
	}
	switch mode {
	case "batch":
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		if err := src.ResetBatch(&dec, nil); err != nil {
			t.Fatal(err)
		}
	case "stream":
		if err := src.ResetStream(&fakeColwireStream{chunks: chunks, dec: &dec}); err != nil {
			t.Fatal(err)
		}
	default:
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		enc.Reset(dcols, formats)
		for i := range cols {
			cells, err := dec.Column(i)
			if err != nil {
				t.Fatal(err)
			}
			enc.SetColumn(i, cells)
		}
		rows := dec.Rows()
		for r := range rows {
			var err error
			if dst, err = enc.AppendRow(dst, r); err != nil {
				t.Fatal(err)
			}
		}
		enc.Release()
		return dst
	}
	defer src.Close()
	for {
		w, from, n, last, err := src.NextBatch(limit, dcols, formats)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		largest := 0
		for at := from; at < from+n; {
			var next int
			dst, next, largest, err = w.AppendRange(dst, at, from+n, len(dst)+(2<<20), largest)
			if err != nil {
				t.Fatal(err)
			}
			at = next
		}
		if maxRows > 0 {
			w.Release()
		}
		if last {
			break
		}
	}
	return dst
}

// runLivePGWireQuery executes one prepared SELECT over a live pgwire.Server
// session with the specified result format codes and returns raw DataRow frames.
func runLivePGWireQuery(t testing.TB, mode string, cols []column, formats []int16, wire []byte, chunks [][]byte, maxRows int32) []byte {
	t.Helper()
	if hasDirectOnlyOID(cols) {
		return runDirectSourceQuery(t, mode, cols, formats, wire, chunks, maxRows)
	}
	srv, err := pgwire.NewServerWithBackend(&fakeColwireBackend{
		mode:   mode,
		cols:   cols,
		wire:   wire,
		chunks: chunks,
	}, pgwire.Options{
		Auth:               pgwire.Trust(),
		MessageReadTimeout: 5 * time.Second,
		WriteTimeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServerWithBackend: %v", err)
	}
	clientConn, serverConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(serverConn)
	}()

	var req []byte
	// StartupMessage (protocol 3.0)
	var startup []byte
	startup = binary.BigEndian.AppendUint32(startup, 196608)
	startup = append(startup, "user\x00test\x00database\x00test\x00\x00"...)
	req = binary.BigEndian.AppendUint32(req, uint32(4+len(startup)))
	req = append(req, startup...)
	// Parse
	var parse []byte
	parse = append(parse, "s1\x00SELECT * FROM cw_fixture\x00"...)
	parse = binary.BigEndian.AppendUint16(parse, 0)
	req = appendLiveCWPGFramed(req, 'P', parse)
	// Bind
	req = appendLiveCWPGFramed(req, 'B', buildLiveCWPGBindBody("", "s1", nil, nil, formats))
	if maxRows > 0 {
		for range 100 {
			req = appendLiveCWPGFramed(req, 'E', buildLiveCWPGExecuteBody("", maxRows))
		}
	} else {
		req = appendLiveCWPGFramed(req, 'E', buildLiveCWPGExecuteBody("", 0))
	}
	req = appendLiveCWPGFramed(req, 'S', nil)
	req = appendLiveCWPGFramed(req, 'X', nil)

	writeDone := make(chan error, 1)
	go func() {
		_, werr := clientConn.Write(req)
		writeDone <- werr
	}()
	raw, rerr := io.ReadAll(clientConn)
	_ = clientConn.Close()
	<-done
	if werr := <-writeDone; werr != nil && werr != io.ErrClosedPipe {
		t.Fatalf("mode=%s write: %v", mode, werr)
	}
	if rerr != nil {
		t.Fatalf("mode=%s read: %v", mode, rerr)
	}
	return extractDataRows(t, raw)
}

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
		if tag == 'E' {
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
	var src ColwireSource
	var rows pgwire.BackendRows
	dst := make([]byte, 0, 256<<10)

	for _, fx := range buildPGDirectFixtures(t, 128) {
		t.Run(fx.name, func(t *testing.T) {
			if _, err := dec.Decode(fx.wire); err != nil {
				t.Fatal(err)
			}
			dcols := directCols(fx.cols)
			run := func() {
				if err := src.ResetBatch(&dec, nil); err != nil {
					panic(err)
				}
				if err := rows.SetDirectSource(&src); err != nil {
					panic(err)
				}
				largest := 0
				for {
					w, from, n, last, err := src.NextBatch(128, dcols, fx.formats)
					if err != nil {
						panic(err)
					}
					if n == 0 {
						break
					}
					dst, _, largest, err = w.AppendRange(dst[:0], from, from+n, 256<<10, largest)
					if err != nil {
						panic(err)
					}
					if last {
						break
					}
				}
				if err := rows.Close(); err != nil {
					panic(err)
				}
			}
			run()
			if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
				t.Fatalf("%s live BackendRows+ColwireSource allocs = %v, want 0", fx.name, allocs)
			}
		})
	}
}

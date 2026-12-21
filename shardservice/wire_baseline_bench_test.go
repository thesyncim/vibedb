package shardservice

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// The wire baseline benchmarks were written against the row-major JSON cell
// grammar (wire v1); their numbers for that grammar are recorded in
// docs/design/cluster-wire-inventory.md. They now run over the columnar v2
// frames but keep the legacy consumer shape: every decode goes through
// ShardResponse.JSONRows and the gateway's per-cell query.ParseJSONCell, so
// they measure the long-tail JSON bridge. BenchmarkWireColwire measures the
// typed paths on the same datasets.
//
//	encode           encodeSQLReadCursorInto over a query.Cursor (RF3 SQL read)
//	encode_rowbatch  streamCursorBatches' cell loop + FrameEncoder.EncodeResponse
//	decode_frame     DecodeReplicatedSQLResponseInto with a reused workspace
//	decode_parse     the gateway's per-cell query.ParseJSONCell into a
//	                 column-major query.Result
//	decode           decode_frame + JSONRows + decode_parse
//	decode_rowbatch  decodeResponseBodyInto over the row-batch frames + parse
//	roundtrip        encode + decode
//
// Each reports B/row (frame bytes per row) and ns/row.

const wireBaselineRows = 4096

type wireBaselineDataset struct {
	name  string
	names []string
	// text holds each column's JSON text per row; nil means SQL NULL.
	text [][][]byte
}

func wireBaselineDatasets() []wireBaselineDataset {
	rng := rand.New(rand.NewPCG(1, 2))
	words := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf",
		"hotel", "india", "juliet", "kilo", "lima", "mike", "november", "oscar"}
	sentence := func(min, max int) string {
		var b []byte
		n := min + rng.IntN(max-min+1)
		for len(b) < n {
			if len(b) != 0 {
				b = append(b, ' ')
			}
			b = append(b, words[rng.IntN(len(words))]...)
		}
		return string(b)
	}
	quote := func(s string) []byte { return strconv.AppendQuote(nil, s) }
	num := func(n int64) []byte { return strconv.AppendInt(nil, n, 10) }
	money := func() []byte {
		return strconv.AppendFloat(nil, float64(rng.IntN(100000))/100+0.99, 'f', -1, 64)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ts := func(i int) []byte {
		return quote(base.Add(time.Duration(i)*37*time.Second + time.Duration(rng.IntN(1000))*time.Millisecond).
			Format("2006-01-02T15:04:05.000Z"))
	}
	doc := func(i int) []byte {
		return fmt.Appendf(nil, `{"sku":"SKU-%06d","qty":%d,"price":%.2f,"tags":["%s","%s"],"active":%t,"title":%q}`,
			rng.IntN(1000000), rng.IntN(50), float64(rng.IntN(10000))/100,
			words[rng.IntN(len(words))], words[rng.IntN(len(words))], rng.IntN(2) == 0, sentence(8, 16))
	}
	statuses := []string{"pending", "paid", "shipped", "delivered", "cancelled"}

	build := func(name string, names []string, row func(i int) [][]byte) wireBaselineDataset {
		d := wireBaselineDataset{name: name, names: names, text: make([][][]byte, wireBaselineRows)}
		for i := range d.text {
			d.text[i] = row(i)
		}
		return d
	}
	return []wireBaselineDataset{
		build("ids_ints", []string{"id", "bucket", "maybe"}, func(i int) [][]byte {
			var maybe []byte
			if rng.IntN(10) != 0 {
				maybe = num(rng.Int64N(1 << 40))
			}
			return [][]byte{num(int64(1000000 + i)), num(int64(rng.IntN(100))), maybe}
		}),
		build("orders", []string{"id", "customer_id", "status", "amount", "created_at", "note"}, func(i int) [][]byte {
			var note []byte
			if rng.IntN(5) != 0 {
				note = quote(sentence(10, 40))
			}
			return [][]byte{num(int64(1 + i)), num(int64(1 + rng.IntN(5000))),
				quote(statuses[rng.IntN(len(statuses))]), money(), ts(i), note}
		}),
		build("docs", []string{"id", "doc"}, func(i int) [][]byte {
			return [][]byte{num(int64(1 + i)), doc(i)}
		}),
		build("wide_mixed", []string{"id", "a_int", "b_float", "c_bool", "d_str", "e_json",
			"f_int_null", "g_str_null", "h_float", "i_bool_null", "j_ts", "k_small"}, func(i int) [][]byte {
			nullable := func(v []byte) []byte {
				if rng.IntN(4) == 0 {
					return nil
				}
				return v
			}
			return [][]byte{
				num(int64(1 + i)),
				num(rng.Int64N(1 << 32)),
				strconv.AppendFloat(nil, rng.Float64()*1000, 'g', -1, 64),
				strconv.AppendBool(nil, rng.IntN(2) == 0),
				quote(sentence(5, 20)),
				fmt.Appendf(nil, `{"k":%d,"v":%q}`, rng.IntN(100), words[rng.IntN(len(words))]),
				nullable(num(rng.Int64N(1000000))),
				nullable(quote(words[rng.IntN(len(words))])),
				money(),
				nullable(strconv.AppendBool(nil, rng.IntN(2) == 0)),
				ts(i),
				num(int64(rng.IntN(10))),
			}
		}),
	}
}

// result parses every cell with query.ParseJSONCell so the cursor yields cells
// shaped like engine output (typed kind plus borrowed exact JSON payload).
func (d wireBaselineDataset) result(tb testing.TB) *query.Result {
	res := &query.Result{Columns: make([]query.ResultColumn, len(d.names)), RowCount: len(d.text)}
	for c, name := range d.names {
		cells := make([]query.Cell, len(d.text))
		for r, row := range d.text {
			if row[c] == nil {
				cells[r] = query.NullCell()
				continue
			}
			cell, err := query.ParseJSONCell(row[c])
			if err != nil {
				tb.Fatalf("%s row %d col %s: %v", d.name, r, name, err)
			}
			cells[r] = cell
		}
		res.Columns[c] = query.ResultColumn{Header: name, Cells: cells}
	}
	return res
}

// gatewayParse mirrors materializeGatewayResult's socket-reply loop: every
// non-null wire cell is re-parsed into a column-major query.Result whose
// column slices are reused across calls.
func gatewayParse(dst *query.Result, columns []Column, rows [][]Cell) error {
	cols := len(columns)
	if cap(dst.Columns) < cols {
		dst.Columns = make([]query.ResultColumn, cols)
	}
	dst.Columns = dst.Columns[:cols]
	for c := range dst.Columns {
		cells := dst.Columns[c].Cells
		if cap(cells) < len(rows) {
			cells = make([]query.Cell, len(rows))
		}
		cells = cells[:len(rows)]
		clear(cells)
		dst.Columns[c] = query.ResultColumn{Header: columns[c].Name, Cells: cells}
	}
	dst.RowCount = len(rows)
	for r, row := range rows {
		for c, cell := range row {
			if cell.Null {
				dst.Columns[c].Cells[r] = query.NullCell()
				continue
			}
			value, err := query.ParseJSONCell(cell.Bytes)
			if err != nil {
				return err
			}
			dst.Columns[c].Cells[r] = value
		}
	}
	return nil
}

// rowBatchEncoder reproduces streamCursorBatches' per-row sizing and arena
// packing over a query.Cursor (streamCursorBatches itself needs a live
// sqldriver.Cursor) and frames each batch with the real FrameEncoder.
type rowBatchEncoder struct {
	enc    FrameEncoder
	out    bytes.Buffer
	frames [][]byte
	rows   [][]Cell
	cells  []Cell
	arena  []byte
}

func (e *rowBatchEncoder) encode(cur *query.Cursor, cols []Column, limits RowBatchRequest) error {
	ncols := len(cols)
	e.out.Reset()
	e.frames = e.frames[:0]
	if cap(e.arena) < int(limits.BatchBytes) {
		e.arena = make([]byte, 0, int(limits.BatchBytes))
	}
	e.cells, e.arena = e.cells[:0], e.arena[:0]
	rowDataBytes := 0
	sequence := uint32(0)
	flush := func(final bool) error {
		e.rows = e.rows[:0]
		for start := 0; start < len(e.cells); start += ncols {
			e.rows = append(e.rows, e.cells[start:start+ncols:start+ncols])
		}
		batchCols := []Column(nil)
		if sequence == 0 {
			batchCols = cols
		}
		resp := ShardResponse{Kind: ResponseRowBatch, Columns: batchCols, Rows: e.rows,
			RowBatch: RowBatchReply{Sequence: sequence, ColumnCount: uint32(ncols), Final: final}}
		start := e.out.Len()
		if err := e.enc.EncodeResponse(&e.out, &resp); err != nil {
			return err
		}
		e.frames = append(e.frames, e.out.Bytes()[start:])
		sequence++
		e.cells, e.arena, rowDataBytes = e.cells[:0], e.arena[:0], 0
		return nil
	}
	for cur.Next() {
		pendingBytes := 0
		for i := 0; i < ncols; i++ {
			cell := cur.Cell(i)
			if cell.IsNull() {
				pendingBytes++
				continue
			}
			if payload := cell.Payload(); payload != nil {
				pendingBytes += 1 + 4 + len(payload)
				continue
			}
			var scratch [32]byte
			pendingBytes += 1 + 4 + len(cell.AppendJSON(scratch[:0]))
		}
		if len(e.cells) != 0 && (len(e.cells)/ncols >= int(limits.BatchRows) ||
			len(e.cells)+ncols > int(MaxRowBatchCells) ||
			rowDataBytes+pendingBytes > int(limits.BatchBytes)) {
			if err := flush(false); err != nil {
				return err
			}
		}
		for i := 0; i < ncols; i++ {
			cell := cur.Cell(i)
			if cell.IsNull() {
				e.cells = append(e.cells, Cell{Null: true})
				continue
			}
			start := len(e.arena)
			e.arena = cell.AppendJSON(e.arena)
			e.cells = append(e.cells, Cell{Bytes: e.arena[start:len(e.arena):len(e.arena)]})
		}
		rowDataBytes += pendingBytes
	}
	return flush(true)
}

func reportPerRow(b *testing.B, frameBytes int) {
	b.ReportMetric(float64(frameBytes)/wireBaselineRows, "B/row")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/wireBaselineRows, "ns/row")
}

func BenchmarkWireBaseline(b *testing.B) {
	// The gateway's distributed row-batch request (gateway/executor.go).
	batchLimits := RowBatchRequest{BatchRows: 4 << 10, BatchBytes: 256 << 10}
	for _, ds := range wireBaselineDatasets() {
		res := ds.result(b)
		cols := make([]Column, len(ds.names))
		for i, name := range ds.names {
			cols[i] = Column{Name: name, TypeOID: pgOIDJSON}
		}
		encodeOnce := func(dst []byte) []byte {
			cur, err := query.NewResultCursor(res)
			if err != nil {
				b.Fatal(err)
			}
			frame, err := encodeSQLReadCursorInto(dst, cur, ds.names, MaxReplicatedSQLResultBytes, nil)
			if err != nil {
				b.Fatal(err)
			}
			return frame
		}
		frame := encodeOnce(nil)
		frameBytes := len(frame)

		var rbe rowBatchEncoder
		encodeBatches := func() {
			cur, err := query.NewResultCursor(res)
			if err != nil {
				b.Fatal(err)
			}
			if err := rbe.encode(&cur, cols, batchLimits); err != nil {
				b.Fatal(err)
			}
		}
		encodeBatches()
		batchFrames := make([][]byte, len(rbe.frames))
		for i, f := range rbe.frames {
			batchFrames[i] = bytes.Clone(f)
		}
		batchBytes := rbe.out.Len()

		var ws ResponseDecodeWorkspace
		var parsed query.Result
		decodeFrame := func(frame []byte) *ShardResponse {
			resp, err := DecodeReplicatedSQLResponseInto(frame, &ws)
			if err != nil {
				b.Fatal(err)
			}
			if len(resp.JSONRows()) != wireBaselineRows {
				b.Fatalf("decoded %d rows", len(resp.JSONRows()))
			}
			return resp
		}
		// Sanity: decode+parse reproduces the source cells' JSON.
		{
			resp := decodeFrame(frame)
			if err := gatewayParse(&parsed, resp.Columns, resp.JSONRows()); err != nil {
				b.Fatal(err)
			}
			for c := range res.Columns {
				for r := range res.RowCount {
					want, got := res.Columns[c].Cells[r], parsed.Columns[c].Cells[r]
					if want.IsNull() != got.IsNull() || !bytes.Equal(want.Payload(), got.Payload()) {
						b.Fatalf("%s: cell (%d,%d) mismatch", ds.name, r, c)
					}
				}
			}
		}

		b.Run(ds.name+"/encode", func(b *testing.B) {
			dst := make([]byte, 0, frameBytes)
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				dst = encodeOnce(dst)
			}
			reportPerRow(b, frameBytes)
		})
		b.Run(ds.name+"/encode_rowbatch", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(batchBytes))
			for b.Loop() {
				encodeBatches()
			}
			b.ReportMetric(float64(len(batchFrames)), "frames")
			reportPerRow(b, batchBytes)
		})
		b.Run(ds.name+"/decode_frame", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				decodeFrame(frame)
			}
			reportPerRow(b, frameBytes)
		})
		resp := decodeFrame(frame)
		wireColumns := append([]Column(nil), resp.Columns...)
		wireRows := append([][]Cell(nil), resp.JSONRows()...)
		b.Run(ds.name+"/decode_parse", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				if err := gatewayParse(&parsed, wireColumns, wireRows); err != nil {
					b.Fatal(err)
				}
			}
			reportPerRow(b, frameBytes)
		})
		b.Run(ds.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				resp := decodeFrame(frame)
				if err := gatewayParse(&parsed, resp.Columns, resp.JSONRows()); err != nil {
					b.Fatal(err)
				}
			}
			reportPerRow(b, frameBytes)
		})
		b.Run(ds.name+"/decode_rowbatch", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(batchBytes))
			var columns []Column
			var rows [][]Cell
			for b.Loop() {
				rows = rows[:0]
				for _, f := range batchFrames {
					resp, err := decodeResponseBodyInto(f[5:], &ws)
					if err != nil {
						b.Fatal(err)
					}
					if resp.RowBatch.Sequence == 0 {
						columns = resp.Columns
					}
					rows = append(rows, resp.JSONRows()...)
				}
				if err := gatewayParse(&parsed, columns, rows); err != nil {
					b.Fatal(err)
				}
			}
			reportPerRow(b, batchBytes)
		})
		b.Run(ds.name+"/roundtrip", func(b *testing.B) {
			dst := make([]byte, 0, frameBytes)
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				dst = encodeOnce(dst)
				resp := decodeFrame(dst)
				if err := gatewayParse(&parsed, resp.Columns, resp.JSONRows()); err != nil {
					b.Fatal(err)
				}
			}
			reportPerRow(b, frameBytes)
		})
	}
}

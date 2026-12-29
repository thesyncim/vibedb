package gateway

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/pgwirecluster"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

func validTestMemberState(t testing.TB) shardservice.ReplicatedMemberState {
	t.Helper()
	route, _, states := testReplicatedRouteCommand(t)
	return states[route.Replicas[0].Address]
}

func buildRawPassthroughFrame(t testing.TB, rows int, multiBatch bool) ([]byte, []shardservice.Column) {
	t.Helper()
	cols := []shardservice.Column{
		{Name: "id", TypeOID: 20},
		{Name: "ok", TypeOID: 16},
		{Name: "status", TypeOID: 25},
		{Name: "doc", TypeOID: 114},
	}
	statuses := [][]byte{[]byte(`"ok"`), []byte(`"slow"`), []byte(`"error"`), []byte(`"queued"`)}
	batchSize := rows
	if multiBatch && rows > 4 {
		batchSize = rows / 2
	}
	allRows := colwire.NewRows(len(cols), rows)
	for r := range rows {
		var okCell query.Cell
		if r%2 == 0 {
			okCell, _ = query.ParseJSONCell([]byte("true"))
		} else {
			okCell, _ = query.ParseJSONCell([]byte("false"))
		}
		docCell, _ := query.ParseJSONCell(fmt.Appendf(nil, `{"id":%d,"status":%s}`, r, statuses[r%len(statuses)]))
		allRows.AppendRow(
			query.Int64Cell(int64(r)*17+1),
			okCell,
			query.QuotedStringCell(statuses[r%len(statuses)]),
			docCell,
		)
	}
	sw := colwire.NewStreamWriter(len(cols), colwire.StreamOptions{BatchRows: max(1, batchSize)})
	if err := sw.EncodeRows(&allRows); err != nil {
		t.Fatalf("encode rows: %v", err)
	}
	stream := sw.Finish()
	// Wrap in a shardservice ResponseRows frame.
	var wireResp shardservice.ShardResponse
	wireResp.Kind = shardservice.ResponseRows
	wireResp.Columns = cols
	var dec colwire.Decoder
	if _, err := dec.ReadRows(&wireResp.Rows, stream, colwire.DecodeLimits{
		Columns: len(cols), Rows: max(1, rows), Cells: max(1, rows*len(cols)), Bytes: 64 << 20,
	}); err != nil {
		t.Fatalf("read rows: %v", err)
	}
	var encFrame shardservice.FrameEncoder
	var buf bytes.Buffer
	if err := encFrame.EncodeResponse(&buf, &wireResp); err != nil {
		t.Fatalf("encode response: %v", err)
	}
	return buf.Bytes(), cols
}

func TestRawColwirePassthroughParityAndBufPoisonSafety(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  int
		multi bool
	}{
		{name: "single_1", rows: 1},
		{name: "single_32", rows: 32},
		{name: "single_1024", rows: 1024},
		{name: "multi_64", rows: 64, multi: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, _ := buildRawPassthroughFrame(t, tc.rows, tc.multi)
			// Copy frame so we can poison it immediately after decode (simulating bufpoison).
			pooled := append([]byte(nil), frame...)
			var raw shardservice.RawColwireTarget
			direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
			var ws shardservice.ResponseDecodeWorkspace
			state := validTestMemberState(t)
			rep := &shardservice.ReplicatedResponse{
				Kind:        shardservice.ReplicatedQueryResult,
				HasState:    true,
				ReadApplied: state.Applied,
				State:       state,
				Value:       pooled,
			}
			reply, err := semanticReplyFromWireTarget(rep, 0, nil, &ws, direct)
			if err != nil {
				t.Fatalf("semanticReplyFromWireTarget: %v", err)
			}
			if tc.rows < 32 {
				if raw.Populated {
					t.Fatalf("expected plain fewRows (%d) batch to stay on ReadRows fast path", tc.rows)
				}
				if reply.SQL.Rows.Len() != tc.rows {
					t.Fatalf("plain fewRows got %d rows, want %d", reply.SQL.Rows.Len(), tc.rows)
				}
				return
			}
			if !raw.Populated || raw.RowCount != tc.rows || raw.Columns != 4 {
				t.Fatalf("unexpected raw target: populated=%v rows=%d cols=%d", raw.Populated, raw.RowCount, raw.Columns)
			}
			if reply.SQL.Rows.Len() != 0 {
				t.Fatalf("expected zero materialized cells on raw passthrough, got %d rows", reply.SQL.Rows.Len())
			}
			// Poison the transport buffer immediately to verify zero aliasing!
			for i := range pooled {
				pooled[i] = 0xAA
			}

			// Decode baseline through normal ReadRows.
			var baseWS shardservice.ResponseDecodeWorkspace
			baseResp, err := shardservice.DecodeReplicatedSQLResponseInto(frame, &baseWS)
			if err != nil {
				t.Fatalf("baseline decode: %v", err)
			}

			// Verify every decoded batch matches baseline cell-for-cell.
			var dec colwire.Decoder
			dec.MaxRows = raw.Limits.Rows
			dec.MaxBytes = raw.Limits.Bytes
			rest := raw.Buf
			rowAt := 0
			for len(rest) > 0 {
				var err error
				rest, err = dec.Decode(rest)
				if err != nil {
					t.Fatalf("dec.Decode: %v", err)
				}
				for c := range 4 {
					gotCells, err := dec.Column(c)
					if err != nil {
						t.Fatalf("dec.Column(%d): %v", c, err)
					}
					wantCells := baseResp.Rows.Column(c)[rowAt : rowAt+dec.Rows()]
					for r := range dec.Rows() {
						if gotCells[r].String() != wantCells[r].String() {
							t.Fatalf("row %d col %d mismatch: got %q, want %q", rowAt+r, c, gotCells[r].String(), wantCells[r].String())
						}
					}
				}
				rowAt += dec.Rows()
			}
			if rowAt != tc.rows {
				t.Fatalf("decoded %d rows, want %d", rowAt, tc.rows)
			}
		})
	}

	// Verify malformed colwire CRC fails closed under RawColwire.
	t.Run("corrupt_crc_fails_closed", func(t *testing.T) {
		frame, _ := buildRawPassthroughFrame(t, 16, false)
		frame[len(frame)-1] ^= 0xFF
		var raw shardservice.RawColwireTarget
		var ws shardservice.ResponseDecodeWorkspace
		ws.RawColwire = true
		if _, err := shardservice.DecodeReplicatedSQLResponseInto(frame, &ws); err == nil {
			t.Fatal("expected error for corrupt colwire CRC under RawColwire")
		}
		_ = raw
	})
}

func TestRawColwirePassthroughZeroAllocs(t *testing.T) {
	frame, _ := buildRawPassthroughFrame(t, 128, false)
	var raw shardservice.RawColwireTarget
	direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
	var ws shardservice.ResponseDecodeWorkspace
	var dstReply shardservice.ReplicatedReply
	state := validTestMemberState(t)
	rep := &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		ReadApplied: state.Applied,
		State:       state,
		Value:       frame,
	}
	var dec colwire.Decoder
	var src pgwirecluster.ColwireSource
	var br pgwire.BackendRows
	run := func() {
		raw.Populated = false
		if _, err := semanticReplyFromWireTarget(rep, 0, &dstReply, &ws, direct); err != nil {
			panic(err)
		}
		dec.MaxRows = raw.Limits.Rows
		dec.MaxBytes = raw.Limits.Bytes
		rest, err := dec.Decode(raw.Buf)
		if err != nil || len(rest) != 0 {
			panic(err)
		}
		if err := src.ResetBatch(&dec, nil); err != nil {
			panic(err)
		}
		if err := br.SetDirectSource(&src); err != nil {
			panic(err)
		}
		if err := br.Close(); err != nil {
			panic(err)
		}
		dec.Release()
	}
	run()
	if allocs := testing.AllocsPerRun(100, run); allocs != 0 {
		t.Fatalf("warm raw colwire passthrough allocs = %v, want 0", allocs)
	}
}

func BenchmarkRawColwirePassthrough(b *testing.B) {
	for _, rows := range []int{1, 32, 1024, 4096} {
		frame, _ := buildRawPassthroughFrame(b, rows, false)
		b.Run(fmt.Sprintf("rows=%d/before_readrows", rows), func(b *testing.B) {
			var ws shardservice.ResponseDecodeWorkspace
			if _, err := shardservice.DecodeReplicatedSQLResponseInto(frame, &ws); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				resp, err := shardservice.DecodeReplicatedSQLResponseInto(frame, &ws)
				if err != nil || resp.Rows.Len() != rows {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(len(frame))/float64(rows), "wireB/row")
		})
		b.Run(fmt.Sprintf("rows=%d/after_raw_bypass", rows), func(b *testing.B) {
			var raw shardservice.RawColwireTarget
			direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
			var ws shardservice.ResponseDecodeWorkspace
			var dstReply shardservice.ReplicatedReply
			var dec colwire.Decoder
			state := validTestMemberState(b)
			rep := &shardservice.ReplicatedResponse{
				Kind:        shardservice.ReplicatedQueryResult,
				HasState:    true,
				ReadApplied: state.Applied,
				State:       state,
				Value:       frame,
			}
			run := func() {
				raw.Populated = false
				if _, err := semanticReplyFromWireTarget(rep, 0, &dstReply, &ws, direct); err != nil {
					b.Fatal(err)
				}
				if raw.Populated {
					dec.MaxRows = raw.Limits.Rows
					dec.MaxBytes = raw.Limits.Bytes
					if _, err := dec.Decode(raw.Buf); err != nil {
						b.Fatal(err)
					}
					dec.Release()
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				run()
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
			b.ReportMetric(float64(len(frame))/float64(rows), "wireB/row")
		})
	}
}

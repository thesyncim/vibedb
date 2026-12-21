package shardservice

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// BenchmarkWireColwire measures the columnar result wire on the same datasets
// as BenchmarkWireBaseline, through the real code paths:
//
//	encode           encodeSQLReadCursorInto over a query.Cursor (RF3 SQL read)
//	encode_rowbatch  streamCursorBatches + FrameEncoder.EncodeResponse
//	decode_frame     DecodeReplicatedSQLResponseInto with a reused workspace
//	decode_typed     the gateway's typed materialization of a decoded reply
//	                 (DirectSQLTarget.Materialize: one DecodeColumn per column
//	                 into the reused query.Result, var-width bytes owned)
//	decode           decode_frame + decode_typed
//	decode_rowbatch  decodeResponseBodyInto over the row-batch frames + typed
//	                 column decode of every batch
//	roundtrip        encode + decode
//
// Each reports B/row (frame bytes per row) and ns/row.
func BenchmarkWireColwire(b *testing.B) {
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
		frame := bytes.Clone(encodeOnce(nil))
		frameBytes := len(frame)

		var enc FrameEncoder
		var out bytes.Buffer
		var frames [][]byte
		encodeBatches := func() {
			out.Reset()
			frames = frames[:0]
			cur, err := query.NewResultCursor(res)
			if err != nil {
				b.Fatal(err)
			}
			err = streamCursorBatches(&cur, cols, batchLimits, func(resp *ShardResponse) error {
				start := out.Len()
				if err := enc.EncodeResponse(&out, resp); err != nil {
					return err
				}
				frames = append(frames, out.Bytes()[start:])
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
		encodeBatches()
		batchFrames := make([][]byte, len(frames))
		for i, f := range frames {
			batchFrames[i] = bytes.Clone(f)
		}
		batchBytes := out.Len()

		var ws ResponseDecodeWorkspace
		var materialized query.Result
		var arena []byte
		target := DirectSQLTarget{Result: &materialized, Arena: &arena}
		decodeFrame := func(frame []byte) *ShardResponse {
			resp, err := DecodeReplicatedSQLResponseInto(frame, &ws)
			if err != nil {
				b.Fatal(err)
			}
			if resp.RowCount() != wireBaselineRows {
				b.Fatalf("decoded %d rows", resp.RowCount())
			}
			return resp
		}
		materialize := func(resp *ShardResponse) {
			if err := target.Materialize(resp); err != nil {
				b.Fatal(err)
			}
		}
		// Sanity: the typed decode reproduces every source cell's JSON.
		{
			materialize(decodeFrame(frame))
			for c := range res.Columns {
				for r := range res.RowCount {
					want, got := res.Columns[c].Cells[r].AppendJSON(nil), materialized.Columns[c].Cells[r].AppendJSON(nil)
					if !bytes.Equal(want, got) {
						b.Fatalf("%s: cell (%d,%d) = %s, want %s", ds.name, r, c, got, want)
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
		b.Run(ds.name+"/decode_typed", func(b *testing.B) {
			resp := decodeFrame(frame)
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				materialize(resp)
			}
			reportPerRow(b, frameBytes)
		})
		b.Run(ds.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(frameBytes))
			for b.Loop() {
				materialize(decodeFrame(frame))
			}
			reportPerRow(b, frameBytes)
		})
		b.Run(ds.name+"/decode_rowbatch", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(batchBytes))
			var column []query.Cell
			for b.Loop() {
				for _, f := range batchFrames {
					resp, err := decodeResponseBodyInto(f[5:], &ws)
					if err != nil {
						b.Fatal(err)
					}
					for c := range resp.RowBatch.ColumnCount {
						if column, err = resp.TypedColumn(int(c), column); err != nil {
							b.Fatal(err)
						}
					}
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
				materialize(decodeFrame(dst))
			}
			reportPerRow(b, frameBytes)
		})
	}
}

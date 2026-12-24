package pgwire

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/wire"
)

func makePGClientFrame(rows, page int, withNulls bool) *wire.Frame {
	f := &wire.Frame{Rows: rows, Cols: make([]wire.Column, 8)}
	svcs := []string{"billing-api", "session-svc", "ingest-node", "query-coord"}
	regs := []string{"us-east-1", "eu-west-1", "ap-northeast-1"}
	methods := []string{"GET /v1/rows", "POST /v1/batch", "DELETE /v1/item"}
	codes := []string{"200", "201", "204", "500"}
	base := int64(1_760_000_000_000) + int64(page*rows*10)

	c0 := make([]int64, rows)
	c1 := make([]int64, rows)
	c2 := make([]float64, rows)
	c3 := make([]bool, rows)
	c4 := make([][]byte, rows)
	c5 := make([][]byte, rows)
	c6 := make([][]byte, rows)
	c7 := make([][]byte, rows)
	var v0 []bool
	if withNulls {
		v0 = make([]bool, rows)
	}
	for r := range rows {
		c0[r] = base + int64(r*10)
		c1[r] = int64(5 + (r*13)%90)
		c2[r] = 99.25 + float64(r%12)
		c3[r] = r%2 == 0
		c4[r] = []byte(svcs[r%len(svcs)])
		c5[r] = []byte(regs[(r+page)%len(regs)])
		c6[r] = []byte(methods[r%len(methods)])
		c7[r] = []byte(codes[(r/4)%len(codes)])
		if withNulls {
			v0[r] = r%9 != 0
		}
	}
	f.Cols[0] = wire.Column{Kind: wire.ColInt64, Ints: c0, Valid: v0}
	f.Cols[1] = wire.Column{Kind: wire.ColInt64, Ints: c1}
	f.Cols[2] = wire.Column{Kind: wire.ColFloat64, Floats: c2}
	f.Cols[3] = wire.Column{Kind: wire.ColBool, Bools: c3}
	f.Cols[4] = wire.Column{Kind: wire.ColBytes, Bytes: c4}
	f.Cols[5] = wire.Column{Kind: wire.ColBytes, Bytes: c5}
	f.Cols[6] = wire.Column{Kind: wire.ColBytes, Bytes: c6}
	f.Cols[7] = wire.Column{Kind: wire.ColBytes, Bytes: c7}
	return f
}

func TestRemoteStreamVWF1AndPGv3Modes(t *testing.T) {
	f := makePGClientFrame(512, 0, true)

	// 1. Direct VWF1 mode over loopback TCP.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	errCh := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer c.Close()
		rw := NewRemoteStreamWriter(c, RemoteStreamConfig{Mode: RemoteModeVWF1})
		errCh <- rw.WriteFrame(f)
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rr := NewRemoteStreamReader(conn, RemoteStreamConfig{Mode: RemoteModeVWF1})
	var got wire.Frame
	if err := rr.ReadFrameInto(&got); err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	if got.Rows != f.Rows || len(got.Cols) != len(f.Cols) {
		t.Fatalf("shape mismatch got=(%d,%d) want=(%d,%d)", got.Rows, len(got.Cols), f.Rows, len(f.Cols))
	}
	for r := range f.Rows {
		if got.Cols[0].Valid[r] != f.Cols[0].Valid[r] {
			t.Fatalf("row %d valid mismatch", r)
		}
		if f.Cols[0].Valid[r] && got.Cols[0].Ints[r] != f.Cols[0].Ints[r] {
			t.Fatalf("row %d int mismatch", r)
		}
		if math.Float64bits(got.Cols[2].Floats[r]) != math.Float64bits(f.Cols[2].Floats[r]) {
			t.Fatalf("row %d float mismatch", r)
		}
		if !bytes.Equal(got.Cols[4].Bytes[r], f.Cols[4].Bytes[r]) {
			t.Fatalf("row %d bytes mismatch", r)
		}
	}

	// 2. Transparent PG v3 edge transcode matches direct TranscodeToPGv3DataRowsInto.
	var directBuf, edgeBuf bytes.Buffer
	pgDirect := NewRemoteStreamWriter(&directBuf, RemoteStreamConfig{Mode: RemoteModePGv3})
	if err := pgDirect.WriteFrame(f); err != nil {
		t.Fatal(err)
	}
	var sc wire.FrameScratch
	rawVWF1, err := wire.EncodeFrameInto(nil, f, wire.EncodeOptions{}, &sc)
	if err != nil {
		t.Fatal(err)
	}
	pgEdge := NewRemoteStreamWriter(&edgeBuf, RemoteStreamConfig{Mode: RemoteModePGv3})
	if err := pgEdge.WriteVWF1AsPGv3(rawVWF1); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(directBuf.Bytes(), edgeBuf.Bytes()) {
		t.Fatalf("edge PG v3 transcode differs from direct: edge=%d direct=%d", edgeBuf.Len(), directBuf.Len())
	}
	parsedRows, err := wire.ParsePGv3DataRows(edgeBuf.Bytes(), 8, func(_ int, _ [][]byte, _ []bool) error { return nil })
	if err != nil || parsedRows != f.Rows {
		t.Fatalf("ParsePGv3DataRows got=%d err=%v want=%d", parsedRows, err, f.Rows)
	}

	// 3. MemLimitBytes fail-closed.
	limW := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModePGv3, MemLimitBytes: 64})
	if err := limW.WriteVWF1AsPGv3(rawVWF1); !errors.Is(err, ErrRemoteStreamLimit) {
		t.Fatalf("expected ErrRemoteStreamLimit, got %v", err)
	}
}

func TestRemoteStreamZeroAllocsWarm(t *testing.T) {
	f := makePGClientFrame(4096, 0, false)
	vwfCfg := RemoteStreamConfig{Mode: RemoteModeVWF1, EncodeOpts: wire.EncodeOptions{DisableShred: true}}
	vwfW := NewRemoteStreamWriter(io.Discard, vwfCfg)
	pgW := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModePGv3})
	buf := make([]byte, 0, 1<<20)
	var err error
	buf, err = vwfW.EncodeInto(buf[:0], f)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() {
		buf, err = vwfW.EncodeInto(buf[:0], f)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("VWF1 EncodeInto allocs=%.2f, want 0.00", a)
	}
	buf, err = pgW.EncodeInto(buf[:0], f)
	if err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() {
		buf, err = pgW.EncodeInto(buf[:0], f)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("PGv3 EncodeInto allocs=%.2f, want 0.00", a)
	}
}

func TestRemoteStreamVWS1TCPDesyncResetAndZeroAllocs(t *testing.T) {
	const pages = 5
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	errCh := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer c.Close()
		rw := NewRemoteStreamWriter(c, RemoteStreamConfig{Mode: RemoteModeVWS1})
		for p := range pages {
			if p == 3 {
				rw.ResetEpoch()
			}
			if err := rw.WriteFrame(makePGClientFrame(512, p, true)); err != nil {
				errCh <- err
				return
			}
			if p >= 2 && p != 3 && rw.LastDictDeltaBytes() != 0 {
				errCh <- errors.New("expected 0 B dict delta on warm VWS1 frame")
				return
			}
		}
		errCh <- nil
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rr := NewRemoteStreamReader(conn, RemoteStreamConfig{Mode: RemoteModeVWS1})
	var got wire.Frame
	for p := range pages {
		if err := rr.ReadFrameInto(&got); err != nil {
			t.Fatalf("VWS1 read page %d: %v", p, err)
		}
		want := makePGClientFrame(512, p, true)
		if got.Rows != want.Rows || len(got.Cols) != len(want.Cols) {
			t.Fatalf("shape mismatch page %d", p)
		}
		for r := range want.Rows {
			if got.Cols[0].Valid[r] != want.Cols[0].Valid[r] {
				t.Fatalf("page %d row %d valid mismatch", p, r)
			}
			if want.Cols[0].Valid[r] && got.Cols[0].Ints[r] != want.Cols[0].Ints[r] {
				t.Fatalf("page %d row %d int mismatch", p, r)
			}
			if !bytes.Equal(got.Cols[4].Bytes[r], want.Cols[4].Bytes[r]) {
				t.Fatalf("page %d row %d bytes mismatch", p, r)
			}
		}
	}
	if rr.EpochID() != 2 {
		t.Fatalf("expected epoch 2 after ResetEpoch, got %d", rr.EpochID())
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	// Transparent VWS1 -> PG v3 edge transcode parity.
	f0 := makePGClientFrame(256, 0, true)
	f1 := makePGClientFrame(256, 1, true)
	var directBuf, edgeBuf bytes.Buffer
	pgDirect := NewRemoteStreamWriter(&directBuf, RemoteStreamConfig{Mode: RemoteModePGv3})
	_ = pgDirect.WriteFrame(f0)
	_ = pgDirect.WriteFrame(f1)

	vwsW := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModeVWS1})
	raw0, err := vwsW.EncodeInto(nil, f0)
	if err != nil {
		t.Fatal(err)
	}
	raw1, err := vwsW.EncodeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	pgEdge := NewRemoteStreamWriter(&edgeBuf, RemoteStreamConfig{Mode: RemoteModePGv3})
	if err := pgEdge.WriteVWS1AsPGv3(raw0); err != nil {
		t.Fatalf("WriteVWS1AsPGv3(0): %v", err)
	}
	if err := pgEdge.WriteVWS1AsPGv3(raw1); err != nil {
		t.Fatalf("WriteVWS1AsPGv3(1): %v", err)
	}
	if !bytes.Equal(directBuf.Bytes(), edgeBuf.Bytes()) {
		t.Fatalf("VWS1->PGv3 edge transcode differs: edge=%d direct=%d", edgeBuf.Len(), directBuf.Len())
	}

	// Desync + ResetEpoch recovery + MemLimitBytes fail-closed.
	freshEdge := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModePGv3})
	if err := freshEdge.WriteVWS1AsPGv3(raw1); !errors.Is(err, ErrRemoteStreamDesync) {
		t.Fatalf("expected ErrRemoteStreamDesync, got %v", err)
	}
	vwsW.ResetEpoch()
	raw2, err := vwsW.EncodeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	if err := freshEdge.WriteVWS1AsPGv3(raw2); err != nil {
		t.Fatalf("ResetEpoch recovery failed: %v", err)
	}
	limEdge := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModePGv3, MemLimitBytes: 64})
	if err := limEdge.WriteVWS1AsPGv3(raw2); !errors.Is(err, ErrRemoteStreamLimit) {
		t.Fatalf("expected ErrRemoteStreamLimit, got %v", err)
	}

	// Warm 0.00 allocs/run on VWS1 encode + decode.
	fWarm := makePGClientFrame(4096, 0, false)
	wWarm := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModeVWS1})
	rWarm := NewRemoteStreamReader(nil, RemoteStreamConfig{Mode: RemoteModeVWS1})
	buf := make([]byte, 0, 1<<20)
	buf, err = wWarm.EncodeInto(buf[:0], fWarm)
	if err != nil {
		t.Fatal(err)
	}
	if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
		t.Fatal(err)
	}
	buf, err = wWarm.EncodeInto(buf[:0], fWarm)
	if err != nil {
		t.Fatal(err)
	}
	if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() {
		buf, err = wWarm.EncodeInto(buf[:0], fWarm)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("VWS1 EncodeInto allocs=%.2f, want 0.00", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("VWS1 DecodeEnvelopeInto allocs=%.2f, want 0.00", a)
	}
}

func BenchmarkRemoteStreamTCP100k(b *testing.B) {
	const totalRows = 100000
	const chunkRows = 4096
	var frames []*wire.Frame
	for off := 0; off < totalRows; off += chunkRows {
		frames = append(frames, makePGClientFrame(min(chunkRows, totalRows-off), off/chunkRows, false))
	}
	pgW := NewRemoteStreamWriter(io.Discard, RemoteStreamConfig{Mode: RemoteModePGv3})
	vwfCfg := RemoteStreamConfig{Mode: RemoteModeVWF1, EncodeOpts: wire.EncodeOptions{DisableShred: true}}
	vwfW := NewRemoteStreamWriter(io.Discard, vwfCfg)
	vwsCfg := RemoteStreamConfig{Mode: RemoteModeVWS1}
	vwsW := NewRemoteStreamWriter(io.Discard, vwsCfg)
	for _, f := range frames {
		_ = pgW.WriteFrame(f)
		_ = vwfW.WriteFrame(f)
		_ = vwsW.WriteFrame(f)
	}
	pgBytes := int64(pgW.Stats().WireBytes)
	vwfBytes := int64(vwfW.Stats().WireBytes)
	vwsBytes := int64(vwsW.Stats().WireBytes)
	b.Logf("100k x 8 rows: PGv3=%d B (%.2f B/r) | VWF1=%d B (%.2f B/r, %.2fx) | VWS1=%d B (%.2f B/r, %.2fx smaller)",
		pgBytes, float64(pgBytes)/totalRows,
		vwfBytes, float64(vwfBytes)/totalRows, float64(pgBytes)/float64(vwfBytes),
		vwsBytes, float64(vwsBytes)/totalRows, float64(pgBytes)/float64(vwsBytes))

	b.Run("vws1_stateful_tcp_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgBytes)
		for range b.N {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				rw := NewRemoteStreamWriter(c, vwsCfg)
				for _, f := range frames {
					_ = rw.WriteFrame(f)
				}
			}()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			rr := NewRemoteStreamReader(c, vwsCfg)
			var out wire.Frame
			for range frames {
				if err := rr.ReadFrameInto(&out); err != nil {
					b.Fatal(err)
				}
			}
			_ = c.Close()
			_ = ln.Close()
			<-done
		}
	})

	b.Run("vwf1_direct_tcp_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgBytes)
		for range b.N {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				rw := NewRemoteStreamWriter(c, vwfCfg)
				for _, f := range frames {
					_ = rw.WriteFrame(f)
				}
			}()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			rr := NewRemoteStreamReader(c, vwfCfg)
			var out wire.Frame
			for range frames {
				if err := rr.ReadFrameInto(&out); err != nil {
					b.Fatal(err)
				}
			}
			_ = c.Close()
			_ = ln.Close()
			<-done
		}
	})
	b.Run("pgv3_transcode_tcp_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgBytes)
		for range b.N {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				rw := NewRemoteStreamWriter(c, RemoteStreamConfig{Mode: RemoteModePGv3})
				for _, f := range frames {
					_ = rw.WriteFrame(f)
				}
			}()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, c)
			_ = c.Close()
			_ = ln.Close()
			<-done
		}
	})
}

func TestQueryVectoredStreamPGv3AndSnapshots(t *testing.T) {
	const rows = 512
	ints := make([]int64, rows)
	strs := make([][]byte, rows)
	nulls := make([]byte, (rows+7)/8)
	for r := range rows {
		ints[r] = int64(r * 7)
		strs[r] = []byte("region-us-east-1")
		if r%11 == 0 {
			nulls[r>>3] |= 1 << uint(r&7)
		}
	}

	// 1. Live standard PG v3 DataRow streaming via VectoredRowBatchEncoder.
	vs := NewQueryVectoredStreamer()
	vCols := []VectoredColumn{
		{Kind: VectoredInt64, Ints: ints},
		{Kind: VectoredDict, Codes: make([]uint32, rows), Dict: [][]byte{[]byte("alpha"), []byte("beta")}},
	}
	for r := range rows {
		vCols[1].Codes[r] = uint32(r & 1)
	}
	var pgWire bytes.Buffer
	if err := vs.StreamPGv3ToWriter(&pgWire, vCols, rows, nil); err != nil {
		t.Fatalf("StreamPGv3ToWriter: %v", err)
	}
	parsed, err := wire.ParsePGv3DataRows(pgWire.Bytes(), 2, func(_ int, _ [][]byte, _ []bool) error { return nil })
	if err != nil || parsed != rows {
		t.Fatalf("ParsePGv3DataRows got=%d err=%v want=%d", parsed, err, rows)
	}
	if a := testing.AllocsPerRun(20, func() {
		if err := vs.StreamPGv3(vCols, rows, nil, func(_ []byte) error { return nil }); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("StreamPGv3 warm allocs=%.2f, want 0.00", a)
	}

	// 2. XCR1 snapshot framing over loopback TCP + XCR1 -> PG v3 DataRow streaming.
	var xcrSc codec.XCR1Scratch
	rawXCR1, err := codec.EncodeXCR1Into(nil, []codec.XCR1Column{
		{Kind: codec.XCR1Int64, Ints: ints, Nulls: nulls},
		{Kind: codec.XCR1Bytes, Bytes: strs},
	}, &xcrSc)
	if err != nil {
		t.Fatalf("EncodeXCR1Into: %v", err)
	}
	// 3. FRL1 snapshot framing + FRL1 -> PG v3 DataRow streaming.
	var frlSc codec.FormulaScratch
	derived := make([]int64, rows)
	for r := range rows {
		derived[r] = ints[r]*3 + 10
	}
	rawFRL1, _, err := codec.EncodeFormulaInto(nil, []codec.FormulaColumn{
		{Kind: codec.FormulaInt64, Ints: ints},
		{Kind: codec.FormulaInt64, Ints: derived},
	}, &frlSc)
	if err != nil {
		t.Fatalf("EncodeFormulaInto: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	errCh := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer c.Close()
		rw := NewRemoteStreamWriter(c, RemoteStreamConfig{Mode: RemoteModeVWS1})
		if err := rw.WriteXCR1Frame(rawXCR1); err != nil {
			errCh <- err
			return
		}
		errCh <- rw.WriteFRL1Frame(rawFRL1)
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rr := NewRemoteStreamReader(conn, RemoteStreamConfig{Mode: RemoteModeVWS1})
	m0, p0, err := rr.ReadSnapshotFrameInto(nil)
	if err != nil || m0 != [4]byte{'X', 'C', 'R', '1'} || !bytes.Equal(p0, rawXCR1) {
		t.Fatalf("ReadSnapshotFrameInto XCR1 magic=%q err=%v", m0, err)
	}
	m1, p1, err := rr.ReadSnapshotFrameInto(nil)
	if err != nil || m1 != [4]byte{'F', 'R', 'L', '1'} || !bytes.Equal(p1, rawFRL1) {
		t.Fatalf("ReadSnapshotFrameInto FRL1 magic=%q err=%v", m1, err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	var xcrPG bytes.Buffer
	if err := vs.WriteXCR1AsPGv3(p0, nil, func(chunk []byte) error {
		_, err := xcrPG.Write(chunk)
		return err
	}); err != nil {
		t.Fatalf("WriteXCR1AsPGv3: %v", err)
	}
	parsed, err = wire.ParsePGv3DataRows(xcrPG.Bytes(), 2, func(r int, _ [][]byte, isNull []bool) error {
		wantNull := r%11 == 0
		if isNull[0] != wantNull {
			t.Fatalf("XCR1 row %d null=%v want=%v", r, isNull[0], wantNull)
		}
		return nil
	})
	if err != nil || parsed != rows {
		t.Fatalf("XCR1 ParsePGv3DataRows got=%d err=%v want=%d", parsed, err, rows)
	}
	if a := testing.AllocsPerRun(20, func() {
		if err := vs.WriteXCR1AsPGv3(p0, nil, func(_ []byte) error { return nil }); err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("WriteXCR1AsPGv3 warm allocs=%.2f, want 0.00", a)
	}

	var frlPG bytes.Buffer
	if err := vs.WriteFRL1AsPGv3(p1, nil, func(chunk []byte) error {
		_, err := frlPG.Write(chunk)
		return err
	}); err != nil {
		t.Fatalf("WriteFRL1AsPGv3: %v", err)
	}
	parsed, err = wire.ParsePGv3DataRows(frlPG.Bytes(), 2, func(_ int, _ [][]byte, _ []bool) error { return nil })
	if err != nil || parsed != rows {
		t.Fatalf("FRL1 ParsePGv3DataRows got=%d err=%v want=%d", parsed, err, rows)
	}

	// Corrupt snapshot header CRC fail-closed.
	var snapBuf bytes.Buffer
	rw := NewRemoteStreamWriter(&snapBuf, RemoteStreamConfig{Mode: RemoteModeVWS1})
	_ = rw.WriteXCR1Frame(rawXCR1)
	bad := append([]byte(nil), snapBuf.Bytes()...)
	bad[9] ^= 0xff
	badR := NewRemoteStreamReader(bytes.NewReader(bad), RemoteStreamConfig{Mode: RemoteModeVWS1})
	if _, _, err := badR.ReadSnapshotFrameInto(nil); !errors.Is(err, ErrRemoteStreamCorrupt) {
		t.Fatalf("expected ErrRemoteStreamCorrupt, got %v", err)
	}
}

func BenchmarkQueryVectoredLivePGv3(b *testing.B) {
	const rows = 100000
	ints := make([]int64, rows)
	codes := make([]uint32, rows)
	for r := range rows {
		ints[r] = int64(r * 13)
		codes[r] = uint32(r & 3)
	}
	cols := []VectoredColumn{
		{Kind: VectoredInt64, Ints: ints},
		{Kind: VectoredDict, Codes: codes, Dict: [][]byte{[]byte("us-east-1"), []byte("eu-west-1"), []byte("ap-south-1"), []byte("us-west-2")}},
	}
	vs := NewQueryVectoredStreamer()
	for _, tc := range []struct {
		name string
		fmts []int16
	}{
		{"text_100k", nil},
		{"binary_100k", []int16{1}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var total int64
			_ = vs.StreamPGv3(cols, rows, tc.fmts, func(c []byte) error { total += int64(len(c)); return nil })
			b.SetBytes(total)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := vs.StreamPGv3(cols, rows, tc.fmts, func(_ []byte) error { return nil }); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

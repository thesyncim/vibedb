package pgwire

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/internal/wire"
)

func makePGClientFrame(rows, page int, withNulls bool) *wire.Frame {
	f := &wire.Frame{Rows: rows, Cols: make([]wire.Column, 8)}
	svcs := []string{"billing-api", "session-svc", "ingest-node", "query-coord"}
	regs := []string{"us-east-1", "eu-west-1", "ap-northeast-1"}
	methods := []string{"GET /v1/rows", "POST /v1/batch", "DELETE /v1/item"}
	codes := []string{"200", "201", "204", "500"}
	base := int64(1_760_000_000_000 + page*rows*10)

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
	for _, f := range frames {
		_ = pgW.WriteFrame(f)
		_ = vwfW.WriteFrame(f)
	}
	pgBytes := int64(pgW.Stats().WireBytes)
	vwfBytes := int64(vwfW.Stats().WireBytes)
	b.Logf("100k x 8 rows: PGv3=%d B (%.2f B/r) | VWF1=%d B (%.2f B/r, %.2fx smaller)",
		pgBytes, float64(pgBytes)/totalRows, vwfBytes, float64(vwfBytes)/totalRows, float64(pgBytes)/float64(vwfBytes))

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

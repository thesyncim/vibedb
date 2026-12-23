package shardservice

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/internal/wire"
)

func makeRemoteTestFrame(rows int, page int) *wire.Frame {
	f := &wire.Frame{Rows: rows, Cols: make([]wire.Column, 8)}
	svcs := []string{"orders-api", "auth-svc", "ledger-core", "search-edge"}
	regs := []string{"us-east-1", "eu-central-1", "ap-south-1"}
	methods := []string{"GET /v1/items", "POST /v1/orders", "PUT /v1/state"}
	codes := []string{"200", "201", "204", "400", "503"}
	baseTS := int64(1_760_000_000_000 + page*rows*10)

	c0 := make([]int64, rows)
	c1 := make([]int64, rows)
	c2 := make([]float64, rows)
	c3 := make([]bool, rows)
	c4 := make([][]byte, rows)
	c5 := make([][]byte, rows)
	c6 := make([][]byte, rows)
	c7 := make([][]byte, rows)
	for r := range rows {
		c0[r] = baseTS + int64(r*10)
		c1[r] = int64(10 + (r*7)%50)
		c2[r] = 42.5 + float64(r%16)
		c3[r] = r%3 == 0
		c4[r] = []byte(svcs[r%len(svcs)])
		c5[r] = []byte(regs[(r+page)%len(regs)])
		c6[r] = []byte(methods[r%len(methods)])
		c7[r] = []byte(codes[(r/5)%len(codes)])
	}
	f.Cols[0] = wire.Column{Kind: wire.ColInt64, Ints: c0}
	f.Cols[1] = wire.Column{Kind: wire.ColInt64, Ints: c1}
	f.Cols[2] = wire.Column{Kind: wire.ColFloat64, Floats: c2}
	f.Cols[3] = wire.Column{Kind: wire.ColBool, Bools: c3}
	f.Cols[4] = wire.Column{Kind: wire.ColBytes, Bytes: c4}
	f.Cols[5] = wire.Column{Kind: wire.ColBytes, Bytes: c5}
	f.Cols[6] = wire.Column{Kind: wire.ColBytes, Bytes: c6}
	f.Cols[7] = wire.Column{Kind: wire.ColBytes, Bytes: c7}
	return f
}

func assertWireFramesEqual(t *testing.T, got, want *wire.Frame) {
	t.Helper()
	if got.Rows != want.Rows || len(got.Cols) != len(want.Cols) {
		t.Fatalf("shape got=(%d,%d) want=(%d,%d)", got.Rows, len(got.Cols), want.Rows, len(want.Cols))
	}
	for c := range want.Cols {
		wc, gc := &want.Cols[c], &got.Cols[c]
		for r := range want.Rows {
			switch wc.Kind {
			case wire.ColInt64:
				if gc.Ints[r] != wc.Ints[r] {
					t.Fatalf("c=%d r=%d int got=%d want=%d", c, r, gc.Ints[r], wc.Ints[r])
				}
			case wire.ColFloat64:
				if math.Float64bits(gc.Floats[r]) != math.Float64bits(wc.Floats[r]) {
					t.Fatalf("c=%d r=%d float got=%v want=%v", c, r, gc.Floats[r], wc.Floats[r])
				}
			case wire.ColBool:
				if gc.Bools[r] != wc.Bools[r] {
					t.Fatalf("c=%d r=%d bool got=%v want=%v", c, r, gc.Bools[r], wc.Bools[r])
				}
			case wire.ColBytes:
				if !bytes.Equal(gc.Bytes[r], wc.Bytes[r]) {
					t.Fatalf("c=%d r=%d bytes got=%q want=%q", c, r, gc.Bytes[r], wc.Bytes[r])
				}
			}
		}
	}
}

func TestColumnarWireTCPRoundtripAndLimits(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const pages = 4
	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		cw := NewColumnarWireWriter(conn, ColumnarWireConfig{})
		for p := range pages {
			if err := cw.WriteFrame(makeRemoteTestFrame(512, p)); err != nil {
				errCh <- err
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
	cr := NewColumnarWireReader(conn, ColumnarWireConfig{})
	var got wire.Frame
	for p := range pages {
		if err := cr.ReadFrameInto(&got); err != nil {
			t.Fatalf("read page %d: %v", p, err)
		}
		assertWireFramesEqual(t, &got, makeRemoteTestFrame(512, p))
	}
	if err := cr.ReadFrameInto(&got); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	// MemLimitBytes and corrupt header CRC fail closed.
	cw := NewColumnarWireWriter(io.Discard, ColumnarWireConfig{})
	env, err := cw.EncodeEnvelopeInto(nil, makeRemoteTestFrame(256, 0))
	if err != nil {
		t.Fatal(err)
	}
	limReader := NewColumnarWireReader(bytes.NewReader(env), ColumnarWireConfig{MemLimitBytes: 128})
	if err := limReader.ReadFrameInto(&got); !errors.Is(err, ErrColumnarWireTooLarge) {
		t.Fatalf("expected ErrColumnarWireTooLarge, got %v", err)
	}
	bad := append([]byte(nil), env...)
	bad[10] ^= 0xff
	badReader := NewColumnarWireReader(bytes.NewReader(bad), ColumnarWireConfig{})
	if err := badReader.ReadFrameInto(&got); !errors.Is(err, ErrColumnarWireCorrupt) {
		t.Fatalf("expected ErrColumnarWireCorrupt, got %v", err)
	}
}

func TestColumnarWireZeroAllocsWarm(t *testing.T) {
	f := makeRemoteTestFrame(4096, 0)
	cfg := ColumnarWireConfig{EncodeOpts: wire.EncodeOptions{DisableShred: true}}
	cw := NewColumnarWireWriter(io.Discard, cfg)
	cr := NewColumnarWireReader(nil, cfg)
	env := make([]byte, 0, 1<<20)
	var out wire.Frame
	var err error
	env, err = cw.EncodeEnvelopeInto(env[:0], f)
	if err != nil {
		t.Fatal(err)
	}
	if err := cr.DecodeEnvelopeInto(&out, env); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() {
		env, err = cw.EncodeEnvelopeInto(env[:0], f)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("EncodeEnvelopeInto allocs=%.2f, want 0.00", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		if err := cr.DecodeEnvelopeInto(&out, env); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("DecodeEnvelopeInto allocs=%.2f, want 0.00", a)
	}
}

func TestColumnarWireStatefulVWS1TCPDesyncResetAndZeroAllocs(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const pages = 6
	errCh := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			errCh <- err
			return
		}
		defer conn.Close()
		cw := NewColumnarWireWriter(conn, ColumnarWireConfig{Stateful: true})
		for p := range pages {
			if p == 4 {
				cw.ResetEpoch()
			}
			if err := cw.WriteFrame(makeRemoteTestFrame(512, p)); err != nil {
				errCh <- err
				return
			}
			if p >= 2 && p != 4 && cw.LastDictDeltaBytes() != 0 {
				errCh <- errors.New("expected 0 B dict delta on warm VWS1 frame")
				return
			}
		}
		if cw.DictBytes() > wire.StatefulStreamMaxDictBytes {
			errCh <- errors.New("dict ring exceeded 256 KiB cap")
			return
		}
		errCh <- nil
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cr := NewColumnarWireReader(conn, ColumnarWireConfig{Stateful: true})
	var got wire.Frame
	for p := range pages {
		if err := cr.ReadFrameInto(&got); err != nil {
			t.Fatalf("read VWS1 page %d: %v", p, err)
		}
		assertWireFramesEqual(t, &got, makeRemoteTestFrame(512, p))
	}
	if cr.EpochID() != 2 {
		t.Fatalf("expected epoch 2 after ResetEpoch, got %d", cr.EpochID())
	}
	if err := cr.ReadFrameInto(&got); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}

	// Desync + ResetEpoch recovery + MemLimitBytes + CRC fail-closed.
	cw := NewColumnarWireWriter(io.Discard, ColumnarWireConfig{Stateful: true})
	f0 := makeRemoteTestFrame(256, 0)
	f1 := makeRemoteTestFrame(256, 1)
	if _, err := cw.EncodeEnvelopeInto(nil, f0); err != nil {
		t.Fatal(err)
	}
	env1, err := cw.EncodeEnvelopeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	fresh := NewColumnarWireReader(bytes.NewReader(env1), ColumnarWireConfig{Stateful: true})
	if err := fresh.ReadFrameInto(&got); !errors.Is(err, ErrColumnarWireDesync) {
		t.Fatalf("expected ErrColumnarWireDesync, got %v", err)
	}
	cw.ResetEpoch()
	env2, err := cw.EncodeEnvelopeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	if err := fresh.DecodeEnvelopeInto(&got, env2); err != nil {
		t.Fatalf("ResetEpoch recovery failed: %v", err)
	}
	assertWireFramesEqual(t, &got, f1)

	bad := append([]byte(nil), env2...)
	bad[25] ^= 0xff
	if err := fresh.DecodeEnvelopeInto(&got, bad); !errors.Is(err, ErrColumnarWireCorrupt) {
		t.Fatalf("expected ErrColumnarWireCorrupt on bad VWS1 header CRC, got %v", err)
	}
	lim := NewColumnarWireReader(bytes.NewReader(env2), ColumnarWireConfig{Stateful: true, MemLimitBytes: 64})
	if err := lim.ReadFrameInto(&got); !errors.Is(err, ErrColumnarWireTooLarge) {
		t.Fatalf("expected ErrColumnarWireTooLarge, got %v", err)
	}

	// Warm 0.00 allocs/run on VWS1 encode + decode.
	fWarm := makeRemoteTestFrame(4096, 0)
	wWarm := NewColumnarWireWriter(io.Discard, ColumnarWireConfig{Stateful: true})
	rWarm := NewColumnarWireReader(nil, ColumnarWireConfig{Stateful: true})
	buf := make([]byte, 0, 1<<20)
	buf, err = wWarm.EncodeEnvelopeInto(buf[:0], fWarm)
	if err != nil {
		t.Fatal(err)
	}
	if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
		t.Fatal(err)
	}
	// Second pass warms dict delta to 0 B.
	buf, err = wWarm.EncodeEnvelopeInto(buf[:0], fWarm)
	if err != nil {
		t.Fatal(err)
	}
	if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
		t.Fatal(err)
	}
	if a := testing.AllocsPerRun(20, func() {
		buf, err = wWarm.EncodeEnvelopeInto(buf[:0], fWarm)
		if err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("VWS1 EncodeEnvelopeInto allocs=%.2f, want 0.00", a)
	}
	if a := testing.AllocsPerRun(20, func() {
		if err := rWarm.DecodeEnvelopeInto(&got, buf); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("VWS1 DecodeEnvelopeInto allocs=%.2f, want 0.00", a)
	}
}

func BenchmarkColumnarWireTCP100k(b *testing.B) {
	const totalRows = 100000
	const chunkRows = 4096
	var frames []*wire.Frame
	for off := 0; off < totalRows; off += chunkRows {
		n := min(chunkRows, totalRows-off)
		frames = append(frames, makeRemoteTestFrame(n, off/chunkRows))
	}
	var pgSc wire.PGTranscodeScratch
	var pgBuf []byte
	var pgTotal, vwfTotal int64
	cfg := ColumnarWireConfig{EncodeOpts: wire.EncodeOptions{DisableShred: true}}
	cwCount := NewColumnarWireWriter(io.Discard, cfg)
	cwShred := NewColumnarWireWriter(io.Discard, ColumnarWireConfig{})
	cwVWS := NewColumnarWireWriter(io.Discard, ColumnarWireConfig{Stateful: true})
	for _, f := range frames {
		pgBuf, _ = wire.TranscodeToPGv3DataRowsInto(pgBuf[:0], f, nil, &pgSc)
		pgTotal += int64(len(pgBuf))
		_ = cwCount.WriteFrame(f)
		_ = cwShred.WriteFrame(f)
		_ = cwVWS.WriteFrame(f)
	}
	vwfTotal = int64(cwCount.Stats().WireBytes)
	vwfShredTotal := int64(cwShred.Stats().WireBytes)
	vwsTotal := int64(cwVWS.Stats().WireBytes)
	b.Logf("100k x 8 rows: PGv3=%d B (%.2f B/r) | VWF1_env=%d B (%.2f B/r, %.2fx) | VWF1_shred=%d B (%.2f B/r) | VWS1=%d B (%.2f B/r, %.2fx smaller)",
		pgTotal, float64(pgTotal)/totalRows,
		vwfTotal, float64(vwfTotal)/totalRows, float64(pgTotal)/float64(vwfTotal),
		vwfShredTotal, float64(vwfShredTotal)/totalRows,
		vwsTotal, float64(vwsTotal)/totalRows, float64(pgTotal)/float64(vwsTotal))

	b.Run("vws1_stateful_tcp_100k", func(b *testing.B) {
		vwsCfg := ColumnarWireConfig{Stateful: true}
		b.ReportAllocs()
		b.SetBytes(pgTotal)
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
				cw := NewColumnarWireWriter(c, vwsCfg)
				for _, f := range frames {
					_ = cw.WriteFrame(f)
				}
			}()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			cr := NewColumnarWireReader(c, vwsCfg)
			var out wire.Frame
			for range frames {
				if err := cr.ReadFrameInto(&out); err != nil {
					b.Fatal(err)
				}
			}
			_ = c.Close()
			_ = ln.Close()
			<-done
		}
	})

	b.Run("vwf1_tcp_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgTotal)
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
				cw := NewColumnarWireWriter(c, cfg)
				for _, f := range frames {
					_ = cw.WriteFrame(f)
				}
			}()
			c, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			cr := NewColumnarWireReader(c, cfg)
			var out wire.Frame
			for range frames {
				if err := cr.ReadFrameInto(&out); err != nil {
					b.Fatal(err)
				}
			}
			_ = c.Close()
			_ = ln.Close()
			<-done
		}
	})
	b.Run("pgv3_rowbyrow_tcp_100k", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgTotal)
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
				var sc wire.PGTranscodeScratch
				var buf []byte
				for _, f := range frames {
					buf, _ = wire.TranscodeToPGv3DataRowsInto(buf[:0], f, nil, &sc)
					_, _ = c.Write(buf)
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

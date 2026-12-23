package pgwire

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/pierrec/lz4/v4"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildTestVZW1Dataset(t testing.TB, rows int) (
	timestamps []int64,
	floats []float64,
	urls [][]byte,
	vpcTS, vpcF64, vpcURL []byte,
	dict *storeio.VPKTableDict,
) {
	t.Helper()
	urlPool := [][]byte{
		[]byte("https://api.vibedb.io/v1/metrics/ingest?region=us-east-1&shard=0"),
		[]byte("https://api.vibedb.io/v1/metrics/ingest?region=us-west-2&shard=1"),
		[]byte("https://api.vibedb.io/v1/query/execute?mode=columnar&cache=hot"),
		[]byte("https://api.vibedb.io/v1/events/stream?tenant=acme&env=prod"),
	}
	timestamps = make([]int64, rows)
	floats = make([]float64, rows)
	urls = make([][]byte, rows)
	baseTS := int64(1735000000_000_000)
	for i := range rows {
		timestamps[i] = baseTS + int64(i)*1000 // steady 1ms ticks -> DoubleDelta crushes it!
		floats[i] = float64(1000+(i%500)) * 0.01
		urls[i] = urlPool[i%len(urlPool)]
	}

	var sc storeio.CascadeScratch
	var err error
	vpcTS, _, _, err = storeio.EncodeCascadeInt64Into(nil, timestamps, &sc)
	if err != nil {
		t.Fatalf("EncodeCascadeInt64Into: %v", err)
	}
	vpcF64, _, _, err = storeio.EncodeCascadeFloat64Into(nil, floats, &sc)
	if err != nil {
		t.Fatalf("EncodeCascadeFloat64Into: %v", err)
	}
	vpcURL, _, _, err = storeio.EncodeCascadeBytesInto(nil, urls, &sc)
	if err != nil {
		t.Fatalf("EncodeCascadeBytesInto: %v", err)
	}

	var vsc storeio.VPK1EncodeScratch
	dict, err = storeio.BuildVPKTableDict(urlPool, &vsc)
	if err != nil {
		t.Fatalf("BuildVPKTableDict: %v", err)
	}
	return timestamps, floats, urls, vpcTS, vpcF64, vpcURL, dict
}

func TestVZW1BudgetExhaustionAndSharedDictZeroPerConn(t *testing.T) {
	// 1. Per-connection 64 KiB cap refuses oversized reservations.
	budget := NewWireMemBudget(128<<10, 64<<10)
	c1 := budget.AcquireConnBudget(64 << 10)
	c2 := budget.AcquireConnBudget(64 << 10)
	defer c1.Close()
	defer c2.Close()

	if err := c1.Reserve(48 << 10); err != nil {
		t.Fatalf("c1 reserve 48 KiB failed: %v", err)
	}
	if err := c1.Reserve(32 << 10); !errors.Is(err, ErrVZW1BudgetExceeded) {
		t.Fatalf("c1 exceeding 64 KiB cap got %v, want ErrVZW1BudgetExceeded", err)
	}
	// Global cap (128 KiB): c2 can reserve 64 KiB (total 112 KiB), c3 hits global cap!
	if err := c2.Reserve(64 << 10); err != nil {
		t.Fatalf("c2 reserve 64 KiB failed: %v", err)
	}
	c3 := budget.AcquireConnBudget(64 << 10)
	if err := c3.Reserve(32 << 10); !errors.Is(err, ErrVZW1BudgetExceeded) {
		t.Fatalf("c3 exceeding global 128 KiB cap got %v, want ErrVZW1BudgetExceeded", err)
	}
	c3.Close()
	c2.Close()
	c1.Close()
	if budget.Used() != 0 {
		t.Fatalf("expected global Used=0 after close, got %d", budget.Used())
	}
	if budget.Rejected() < 2 {
		t.Fatalf("expected >=2 rejections, got %d", budget.Rejected())
	}

	// 2. Shared VPKTableDict cached once (0 B/conn across 1,000 connections).
	_, _, _, _, _, _, dict := buildTestVZW1Dataset(t, 64)
	cache := NewVZW1SharedDictCache()
	dictBytes := dict.MarshalAppend(nil)
	installed, err := cache.Install(dictBytes)
	if err != nil {
		t.Fatalf("cache.Install: %v", err)
	}
	for range 1000 {
		got := cache.Get(installed.ID())
		if got != installed {
			t.Fatal("shared dict pointer mismatch")
		}
	}
	if cache.Get(0xDEADBEEF) != nil {
		t.Fatal("expected missing dict to return nil")
	}

	// 3. Oversized frame refused by ReadVZW1FrameInto against 64 KiB conn cap.
	var bigPayload [80 << 10]byte
	frame := make([]byte, vzw1HdrLen+len(bigPayload)+vzw1CRCLen)
	if _, err := EncodeVZW1SimpleFrameInto(frame[:0], VZW1FramePGWireRaw, 1, 0, bigPayload[:]); err != nil {
		t.Fatal(err)
	}
	cb := budget.AcquireConnBudget(64 << 10)
	defer cb.Close()
	var view VZW1FrameView
	if _, err := ReadVZW1FrameInto(bytes.NewReader(frame), nil, cb, &view); !errors.Is(err, ErrVZW1BudgetExceeded) {
		t.Fatalf("ReadVZW1FrameInto over 64 KiB cap got %v, want ErrVZW1BudgetExceeded", err)
	}
}

func TestVZW1FailClosedIntegrityAndRawVPKChunkPassthrough(t *testing.T) {
	ts, f64, urls, vpcTS, vpcF64, vpcURL, dict := buildTestVZW1Dataset(t, 128)
	chunks := []VZW1ChunkRef{
		{Kind: VZW1ChunkInt64, NonNull: 128, Data: vpcTS},
		{Kind: VZW1ChunkFloat64, NonNull: 128, Data: vpcF64},
		{Kind: VZW1ChunkString, NonNull: 128, Data: vpcURL},
	}
	sz, err := VZW1EncodedPassthroughSize(chunks)
	if err != nil {
		t.Fatal(err)
	}
	frame := make([]byte, 0, sz)
	frame, err = EncodeVZW1PassthroughInto(frame, 128, 7, dict.ID(), chunks)
	if err != nil {
		t.Fatal(err)
	}

	var view VZW1FrameView
	n, err := OpenVZW1FrameInto(frame, &view)
	if err != nil || n != len(frame) || view.Seq != 7 || view.DictID != dict.ID() || len(view.Chunks) != 3 {
		t.Fatalf("OpenVZW1FrameInto failed: n=%d err=%v view=%+v", n, err, view)
	}

	// Header bit-flip -> ErrVZW1Corrupt.
	hf := append([]byte(nil), frame...)
	hf[17] ^= 0x40
	if _, err := OpenVZW1FrameInto(hf, &view); !errors.Is(err, ErrVZW1Corrupt) {
		t.Fatalf("hdr flip got %v, want ErrVZW1Corrupt", err)
	}
	// Body bit-flip -> ErrVZW1Corrupt.
	bf := append([]byte(nil), frame...)
	bf[vzw1HdrLen+5] ^= 0x01
	if _, err := OpenVZW1FrameInto(bf, &view); !errors.Is(err, ErrVZW1Corrupt) {
		t.Fatalf("body flip got %v, want ErrVZW1Corrupt", err)
	}
	// Truncation -> ErrVZW1Truncated.
	if _, err := OpenVZW1FrameInto(frame[:len(frame)-5], &view); !errors.Is(err, ErrVZW1Truncated) {
		t.Fatalf("truncation got %v, want ErrVZW1Truncated", err)
	}
	// Verbatim VPK1/VPK2 RawColumnChunk passthrough without recompression.
	schema := storeio.VPK1Schema{
		Cols: []storeio.VPK1ColSchema{
			{Name: "ts", Kind: storeio.VPK1Int64},
			{Name: "val", Kind: storeio.VPK1Float64},
			{Name: "url", Kind: storeio.VPK1String},
		},
	}
	var vsc storeio.VPK1EncodeScratch
	vsc.TableDict = dict
	leafBytes, err := storeio.EncodeVPK1Into(nil, schema, true, []storeio.VPK1ColumnInput{
		{Ints: ts},
		{Floats: f64},
		{Strings: urls},
	}, &vsc)
	if err != nil {
		t.Fatal(err)
	}
	var lv storeio.VPK1View
	if err := storeio.OpenVPK1WithDictInto(leafBytes, schema.Hash(), dict, &lv); err != nil {
		t.Fatal(err)
	}
	rc0, ok := lv.RawColumnChunk(0)
	if !ok {
		t.Fatal("RawColumnChunk(0) failed")
	}
	rc2, ok := lv.RawColumnChunk(2)
	if !ok {
		t.Fatal("RawColumnChunk(2) failed")
	}
	rawChunks := []VZW1ChunkRef{
		{Kind: VZW1ChunkVPK2Raw, Encoding: rc0.Encoding, BitWidth: rc0.BitWidth, Flags: rc0.Flags, NonNull: rc0.NonNullCount, Data: rc0.Data},
		{Kind: VZW1ChunkVPK2Raw, Encoding: rc2.Encoding, BitWidth: rc2.BitWidth, Flags: rc2.Flags, NonNull: rc2.NonNullCount, Data: rc2.Data},
	}
	rsz, err := VZW1EncodedPassthroughSize(rawChunks)
	if err != nil {
		t.Fatal(err)
	}
	rFrame, err := EncodeVZW1PassthroughInto(make([]byte, 0, rsz), 128, 1, dict.ID(), rawChunks)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVZW1FrameInto(rFrame, &view); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(view.Chunks[0].Data, rc0.Data) || !bytes.Equal(view.Chunks[1].Data, rc2.Data) {
		t.Fatal("zero-recompress RawColumnChunk bytes did not survive verbatim")
	}
}

func TestVZW1EdgeProxyLoopbackTCP(t *testing.T) {
	const rows = 512
	ts, f64, urls, vpcTS, vpcF64, vpcURL, dict := buildTestVZW1Dataset(t, rows)
	dictBytes := dict.MarshalAppend(nil)

	// Prepare compressed VZW1 server frames.
	chunks := []VZW1ChunkRef{
		{Kind: VZW1ChunkInt64, NonNull: rows, Data: vpcTS},
		{Kind: VZW1ChunkFloat64, NonNull: rows, Data: vpcF64},
		{Kind: VZW1ChunkString, NonNull: rows, Data: vpcURL},
	}
	var wireBytesSent int
	srvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srvLn.Close() }()

	srvDone := make(chan error, 1)
	go func() {
		conn, err := srvLn.Accept()
		if err != nil {
			srvDone <- err
			return
		}
		defer func() { _ = conn.Close() }()

		// Read client's forwarded PG Query ('Q') message inside VZW1FramePGWireRaw.
		var view VZW1FrameView
		buf, err := ReadVZW1FrameInto(conn, nil, nil, &view)
		if err != nil || view.Type != VZW1FramePGWireRaw {
			srvDone <- fmt.Errorf("server expected PGWireRaw query: err=%v type=%d", err, view.Type)
			return
		}
		if len(view.Payload) == 0 || view.Payload[0] != 'Q' {
			srvDone <- fmt.Errorf("unexpected client PG msg: %q", view.Payload)
			return
		}

		// Send shared dict install (seq 1), compressed data passthrough (seq 2), ReadyForQuery (seq 3), EOS (seq 4).
		fDict, _ := EncodeVZW1SimpleFrameInto(make([]byte, 0, vzw1HdrLen+len(dictBytes)+vzw1CRCLen), VZW1FrameDictInstall, 1, dict.ID(), dictBytes)
		psz, _ := VZW1EncodedPassthroughSize(chunks)
		fData, _ := EncodeVZW1PassthroughInto(make([]byte, 0, psz), rows, 2, dict.ID(), chunks)
		// PG CommandComplete ('C') + ReadyForQuery ('Z') control bytes.
		var ctrl []byte
		tag := []byte("SELECT 512\x00")
		ctrl = append(ctrl, 'C', 0, 0, 0, byte(4+len(tag)))
		ctrl = append(ctrl, tag...)
		ctrl = append(ctrl, 'Z', 0, 0, 0, 5, 'I')
		fCtrl, _ := EncodeVZW1SimpleFrameInto(make([]byte, 0, vzw1HdrLen+len(ctrl)+vzw1CRCLen), VZW1FramePGWireRaw, 3, 0, ctrl)
		fEOS, _ := EncodeVZW1SimpleFrameInto(make([]byte, 0, vzw1HdrLen+vzw1CRCLen), VZW1FrameEndOfStream, 4, 0, nil)

		wireBytesSent = len(fData)
		for _, f := range [][]byte{fDict, fData, fCtrl, fEOS} {
			if err := WriteVZW1Frame(conn, f); err != nil {
				srvDone <- err
				return
			}
		}
		_ = buf
		srvDone <- nil
	}()

	budget := NewWireMemBudget(4<<20, DefaultMaxConnMemBytes)
	dicts := NewVZW1SharedDictCache()
	proxy := NewVZW1EdgeProxy(srvLn.Addr().String(), budget, dicts)
	cliLn, err := proxy.ListenAndServe("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proxy.Close() }()

	// Unmodified PG v3 client connects over real loopback TCP.
	cliConn, err := net.Dial("tcp", cliLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	queryText := "SELECT ts, val, url FROM metrics\x00"
	qMsg := make([]byte, 5+len(queryText))
	qMsg[0] = 'Q'
	binary.BigEndian.PutUint32(qMsg[1:5], uint32(4+len(queryText)))
	copy(qMsg[5:], queryText)
	if _, err := cliConn.Write(qMsg); err != nil {
		t.Fatal(err)
	}

	// Parse standard PG v3 DataRow ('D'), CommandComplete ('C'), ReadyForQuery ('Z').
	gotRows := 0
	var gotFirst, gotLast [][]byte
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(cliConn, hdr[:]); err != nil {
			t.Fatalf("read PG msg header after %d rows: %v", gotRows, err)
		}
		msgType := hdr[0]
		msgLen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
		body := make([]byte, msgLen)
		if _, err := io.ReadFull(cliConn, body); err != nil {
			t.Fatalf("read PG msg body: %v", err)
		}
		if msgType == 'D' {
			ncols := int(binary.BigEndian.Uint16(body[0:2]))
			if ncols != 3 {
				t.Fatalf("expected 3 cols, got %d", ncols)
			}
			fields := make([][]byte, 3)
			pos := 2
			for c := range 3 {
				fl := int(binary.BigEndian.Uint32(body[pos : pos+4]))
				pos += 4
				fields[c] = body[pos : pos+fl]
				pos += fl
			}
			if gotRows == 0 {
				gotFirst = fields
			}
			if gotRows == rows-1 {
				gotLast = fields
			}
			gotRows++
		} else if msgType == 'Z' {
			break
		}
	}
	_ = cliConn.Close()
	if err := <-srvDone; err != nil {
		t.Fatalf("server error: %v", err)
	}
	if gotRows != rows {
		t.Fatalf("client received %d rows, want %d", gotRows, rows)
	}
	wantFirstTS := fmt.Sprintf("%d", ts[0])
	wantLastTS := fmt.Sprintf("%d", ts[rows-1])
	if string(gotFirst[0]) != wantFirstTS || string(gotFirst[2]) != string(urls[0]) {
		t.Fatalf("row 0 mismatch: got=%q/%q want=%q/%q", gotFirst[0], gotFirst[2], wantFirstTS, urls[0])
	}
	if string(gotLast[0]) != wantLastTS || string(gotLast[1]) != fmt.Sprintf("%g", f64[rows-1]) || string(gotLast[2]) != string(urls[rows-1]) {
		t.Fatalf("last row mismatch: got=%q/%q/%q", gotLast[0], gotLast[1], gotLast[2])
	}

	// Verify real wire compression vs raw PG v3 DataRows.
	rawPG := EncodePGv3DataRowsText(nil, [][]int64{ts}, [][]float64{f64}, [][][]byte{urls}, []VZW1ChunkKind{VZW1ChunkInt64, VZW1ChunkFloat64, VZW1ChunkString}, rows)
	reduction := 100.0 * (1.0 - float64(wireBytesSent)/float64(len(rawPG)))
	t.Logf("Loopback TCP tunnel (%d rows): VZW1=%d B (%.2f B/row) vs raw PGv3=%d B (%.2f B/row) => %.1f%% WAN egress reduction",
		rows, wireBytesSent, float64(wireBytesSent)/rows, len(rawPG), float64(len(rawPG))/rows, reduction)
	if wireBytesSent >= len(rawPG) {
		t.Fatalf("expected VZW1 (%d B) smaller than raw PGv3 (%d B)", wireBytesSent, len(rawPG))
	}
	if err := proxy.Close(); err != nil {
		t.Fatalf("proxy.Close: %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("expected budget Used=0 after close, got %d", budget.Used())
	}
}

func TestVZW1WarmZeroAllocs(t *testing.T) {
	_, _, _, vpcTS, vpcF64, vpcURL, dict := buildTestVZW1Dataset(t, 4096)
	chunks := []VZW1ChunkRef{
		{Kind: VZW1ChunkInt64, NonNull: 4096, Data: vpcTS},
		{Kind: VZW1ChunkFloat64, NonNull: 4096, Data: vpcF64},
		{Kind: VZW1ChunkString, NonNull: 4096, Data: vpcURL},
	}
	sz, err := VZW1EncodedPassthroughSize(chunks)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]byte, 0, sz)
	var view VZW1FrameView
	view.Chunks = make([]VZW1ChunkView, 0, 4)

	// Warm up.
	dst, err = EncodeVZW1PassthroughInto(dst[:0], 4096, 1, dict.ID(), chunks)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVZW1FrameInto(dst, &view); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(200, func() {
		var e error
		dst, e = EncodeVZW1PassthroughInto(dst[:0], 4096, 1, dict.ID(), chunks)
		if e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Errorf("EncodeVZW1PassthroughInto allocated %.2f allocs/run, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		if _, e := OpenVZW1FrameInto(dst, &view); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Errorf("OpenVZW1FrameInto allocated %.2f allocs/run, want 0", a)
	}
}

func BenchmarkVZW1_VsPGv3_LZ4_Flate(b *testing.B) {
	const rows = 16_384
	ts, f64, urls, vpcTS, vpcF64, vpcURL, dict := buildTestVZW1Dataset(b, rows)
	order := []VZW1ChunkKind{VZW1ChunkInt64, VZW1ChunkFloat64, VZW1ChunkString}
	rawPG := EncodePGv3DataRowsText(nil, [][]int64{ts}, [][]float64{f64}, [][][]byte{urls}, order, rows)
	pgBytes := float64(len(rawPG))

	chunks := []VZW1ChunkRef{
		{Kind: VZW1ChunkInt64, NonNull: rows, Data: vpcTS},
		{Kind: VZW1ChunkFloat64, NonNull: rows, Data: vpcF64},
		{Kind: VZW1ChunkString, NonNull: rows, Data: vpcURL},
	}
	sz, err := VZW1EncodedPassthroughSize(chunks)
	if err != nil {
		b.Fatal(err)
	}
	vzwDst := make([]byte, 0, sz)
	vzwRed := 100.0 * (1.0 - float64(sz)/pgBytes)

	b.Run("pgv3_raw_text", func(b *testing.B) {
		buf := make([]byte, 0, len(rawPG))
		b.SetBytes(int64(len(rawPG)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			buf = EncodePGv3DataRowsText(buf[:0], [][]int64{ts}, [][]float64{f64}, [][][]byte{urls}, order, rows)
		}
		b.ReportMetric(pgBytes/rows, "B/row")
		b.ReportMetric(0, "WAN_red_%")
	})

	b.Run("pgv3_lz4", func(b *testing.B) {
		var comp lz4.Compressor
		lz4Dst := make([]byte, lz4.CompressBlockBound(len(rawPG)))
		n, _ := comp.CompressBlock(rawPG, lz4Dst)
		red := 100.0 * (1.0 - float64(n)/pgBytes)
		b.SetBytes(int64(len(rawPG)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := comp.CompressBlock(rawPG, lz4Dst)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(n)/rows, "B/row")
		b.ReportMetric(red, "WAN_red_%")
	})

	b.Run("pgv3_flate_fast", func(b *testing.B) {
		var out bytes.Buffer
		fw, _ := flate.NewWriter(&out, flate.BestSpeed)
		_, _ = fw.Write(rawPG)
		_ = fw.Close()
		flateLen := out.Len()
		red := 100.0 * (1.0 - float64(flateLen)/pgBytes)
		b.SetBytes(int64(len(rawPG)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out.Reset()
			fw.Reset(&out)
			_, _ = fw.Write(rawPG)
			_ = fw.Close()
		}
		b.ReportMetric(float64(flateLen)/rows, "B/row")
		b.ReportMetric(red, "WAN_red_%")
	})

	b.Run("vzw1_zero_recompress_passthrough", func(b *testing.B) {
		b.SetBytes(int64(len(rawPG)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var e error
			vzwDst, e = EncodeVZW1PassthroughInto(vzwDst[:0], rows, uint32(i+1), dict.ID(), chunks)
			if e != nil {
				b.Fatal(e)
			}
		}
		b.ReportMetric(float64(sz)/rows, "B/row")
		b.ReportMetric(vzwRed, "WAN_red_%")
		b.ReportMetric(0, "dict_B/conn")
	})
}

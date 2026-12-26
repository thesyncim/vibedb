package wire

import (
	"bytes"
	"compress/gzip"
	"errors"
	"testing"
)

func makeStreamPage(page, rows int, withNulls bool) *Frame {
	f := &Frame{Rows: rows, Cols: make([]Column, 8)}
	services := []string{"payments-gateway-prod", "auth-token-service", "ledger-sync-worker", "search-indexer-eu", "billing-cron-us", "event-router-v3", "session-store-east", "metrics-collector"}
	regions := []string{"us-east-1a", "us-west-2b", "eu-central-1c", "ap-northeast-1a"}
	methods := []string{"POST /v1/orders/create", "GET /v1/accounts/profile", "PUT /v1/inventory/reserve", "DELETE /v1/sessions/active"}
	statuses := []string{"200 OK", "201 Created", "204 No Content", "400 Bad Request", "503 Unavailable"}
	baseTS := int64(1_760_000_000_000) + int64(page*rows*10)

	ints := make([]int64, rows)
	lats := make([]int64, rows)
	prices := make([]float64, rows)
	flags := make([]bool, rows)
	svc := make([][]byte, rows)
	reg := make([][]byte, rows)
	mth := make([][]byte, rows)
	sts := make([][]byte, rows)
	var vInts, vSvc []bool
	if withNulls {
		vInts = make([]bool, rows)
		vSvc = make([]bool, rows)
	}
	for r := range rows {
		ints[r] = baseTS + int64(r*10)
		lats[r] = int64(12 + (r*7)%48)
		prices[r] = 19.95 + float64((r%10)*5)
		flags[r] = r%4 == 0
		svc[r] = []byte(services[r%len(services)])
		reg[r] = []byte(regions[(r+page)%len(regions)])
		mth[r] = []byte(methods[r%len(methods)])
		sts[r] = []byte(statuses[(r/3)%len(statuses)])
		if withNulls {
			vInts[r] = r%11 != 0
			vSvc[r] = r%13 != 0
		}
	}
	f.Cols[0] = Column{Kind: ColInt64, Ints: ints, Valid: vInts}
	f.Cols[1] = Column{Kind: ColInt64, Ints: lats}
	f.Cols[2] = Column{Kind: ColFloat64, Floats: prices}
	f.Cols[3] = Column{Kind: ColBool, Bools: flags}
	f.Cols[4] = Column{Kind: ColBytes, Bytes: svc, Valid: vSvc}
	f.Cols[5] = Column{Kind: ColBytes, Bytes: reg}
	f.Cols[6] = Column{Kind: ColBytes, Bytes: mth}
	f.Cols[7] = Column{Kind: ColBytes, Bytes: sts}
	return f
}

func TestVWS1MultiBatchParityAndWarmZeroDelta(t *testing.T) {
	enc := NewStatefulEncoder(StatefulStreamOptions{})
	dec := NewStatefulDecoder(StatefulStreamOptions{})
	var wireBuf []byte
	var out Frame
	for p := range 10 {
		in := makeStreamPage(p, 512, p%2 == 1)
		var err error
		wireBuf, err = enc.EncodeInto(wireBuf[:0], in)
		if err != nil {
			t.Fatalf("page %d encode: %v", p, err)
		}
		if p >= 2 && enc.LastDictDeltaBytes() != 0 {
			t.Fatalf("page %d expected 0 dict delta bytes once warm, got %d", p, enc.LastDictDeltaBytes())
		}
		if enc.DictBytes() > StatefulStreamMaxDictBytes {
			t.Fatalf("dict exceeded 256 KiB bound: %d", enc.DictBytes())
		}
		if err := dec.DecodeInto(&out, wireBuf); err != nil {
			t.Fatalf("page %d decode: %v", p, err)
		}
		assertFramesEqual(t, &out, in)
	}
}

func TestVWS1DesyncCorruptAndMemLimit(t *testing.T) {
	enc := NewStatefulEncoder(StatefulStreamOptions{})
	dec := NewStatefulDecoder(StatefulStreamOptions{})
	var wireBuf []byte
	var out Frame
	f0 := makeStreamPage(0, 64, false)
	wireBuf, err := enc.EncodeInto(wireBuf[:0], f0)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeInto(&out, wireBuf); err != nil {
		t.Fatal(err)
	}
	// Fresh decoder receiving batch 2 must fail closed with ErrStreamDesync.
	f1 := makeStreamPage(1, 64, false)
	w1, err := enc.EncodeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	freshDec := NewStatefulDecoder(StatefulStreamOptions{})
	if err := freshDec.DecodeInto(&out, w1); !errors.Is(err, ErrStreamDesync) {
		t.Fatalf("expected ErrStreamDesync, got %v", err)
	}
	// ResetEpoch recovers deterministically.
	enc.ResetEpoch()
	wReset, err := enc.EncodeInto(nil, f1)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeInto(&out, wReset); err != nil {
		t.Fatalf("reset recovery decode failed: %v", err)
	}
	assertFramesEqual(t, &out, f1)

	// Corrupt CRC fails closed.
	bad := append([]byte(nil), wReset...)
	bad[len(bad)-1] ^= 0xff
	if err := dec.DecodeInto(&out, bad); !errors.Is(err, ErrStreamCorrupt) {
		t.Fatalf("expected ErrStreamCorrupt on bad CRC, got %v", err)
	}

	// MemLimitBytes fails closed.
	limEnc := NewStatefulEncoder(StatefulStreamOptions{MemLimitBytes: 100})
	if _, err := limEnc.EncodeInto(nil, f1); !errors.Is(err, ErrStreamMemLimit) {
		t.Fatalf("expected ErrStreamMemLimit, got %v", err)
	}
}

func TestVWS1ZeroAllocsWarm(t *testing.T) {
	enc := NewStatefulEncoder(StatefulStreamOptions{})
	dec := NewStatefulDecoder(StatefulStreamOptions{})
	page := makeStreamPage(0, 4096, false)
	wireBuf := make([]byte, 0, 1<<20)
	var out Frame
	var err error
	// Warm batch 1 + batch 2 (dict & buffers settled).
	wireBuf, err = enc.EncodeInto(wireBuf[:0], page)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeInto(&out, wireBuf); err != nil {
		t.Fatal(err)
	}
	wireBuf, err = enc.EncodeInto(wireBuf[:0], page)
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeInto(&out, wireBuf); err != nil {
		t.Fatal(err)
	}
	encAllocs := testing.AllocsPerRun(20, func() {
		wireBuf, err = enc.EncodeInto(wireBuf[:0], page)
		if err != nil {
			t.Fatal(err)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeInto warm allocs=%.2f, want 0.00", encAllocs)
	}
	decAllocs := testing.AllocsPerRun(20, func() {
		if err := dec.DecodeInto(&out, wireBuf); err != nil {
			t.Fatal(err)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeInto warm allocs=%.2f, want 0.00", decAllocs)
	}
}

func BenchmarkVWS1VsPGv3AndVWF1(b *testing.B) {
	const pages = 100
	const rows = 4096
	const totalRows = pages * rows

	frames := make([]*Frame, pages)
	for p := range pages {
		frames[p] = makeStreamPage(p, rows, false)
	}

	// Measure total bytes across all 100 pages for each wire format.
	var pgBuf bytes.Buffer
	var pgSc PGTranscodeScratch
	var pgPage []byte
	var pgTotal, pgGzipTotal, vwfTotal, vwsTotal int64
	var vwfSc FrameScratch
	var vwfBuf, vwsBuf []byte
	enc := NewStatefulEncoder(StatefulStreamOptions{})
	dec := NewStatefulDecoder(StatefulStreamOptions{})
	var outFrame Frame
	vwsEncoded := make([][]byte, pages)
	for p := range pages {
		pgPage, _ = TranscodeToPGv3DataRowsInto(pgPage[:0], frames[p], nil, &pgSc)
		pgTotal += int64(len(pgPage))
		pgBuf.Reset()
		gw := gzip.NewWriter(&pgBuf)
		_, _ = gw.Write(pgPage)
		_ = gw.Close()
		pgGzipTotal += int64(pgBuf.Len())

		vwfBuf, _ = EncodeFrameInto(vwfBuf[:0], frames[p], EncodeOptions{}, &vwfSc)
		vwfTotal += int64(len(vwfBuf))

		vwsBuf, _ = enc.EncodeInto(vwsBuf[:0], frames[p])
		vwsTotal += int64(len(vwsBuf))
		vwsEncoded[p] = append([]byte(nil), vwsBuf...)
		_ = dec.DecodeInto(&outFrame, vwsEncoded[p])
	}
	b.Logf("100x4096=%d rows x 8 cols: PGv3=%d B (%.2f B/r) | PGv3+gzip=%d B (%.2f B/r) | VWF1=%d B (%.2f B/r) | VWS1=%d B (%.2f B/r, steady=%d B/page=%.2f B/r)",
		totalRows,
		pgTotal, float64(pgTotal)/totalRows,
		pgGzipTotal, float64(pgGzipTotal)/totalRows,
		vwfTotal, float64(vwfTotal)/totalRows,
		vwsTotal, float64(vwsTotal)/totalRows,
		len(vwsEncoded[pages-1]), float64(len(vwsEncoded[pages-1]))/rows)

	b.Run("vws1_decode_100pages", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(pgTotal)
		for range b.N {
			d := NewStatefulDecoder(StatefulStreamOptions{})
			for p := range pages {
				_ = d.DecodeInto(&outFrame, vwsEncoded[p])
			}
		}
	})
	b.Run("vws1_decode_steady_page", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(pgPage)))
		// Synchronize decoder at page 0..pages-2 once.
		d := NewStatefulDecoder(StatefulStreamOptions{})
		for p := range pages - 1 {
			_ = d.DecodeInto(&outFrame, vwsEncoded[p])
		}
		last := vwsEncoded[pages-1]
		b.ResetTimer()
		for range b.N {
			_ = d.DecodeInto(&outFrame, last)
		}
	})
	b.Run("vws1_encode_steady_page", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(pgPage)))
		e := NewStatefulEncoder(StatefulStreamOptions{})
		w := make([]byte, 0, 1<<20)
		w, _ = e.EncodeInto(w[:0], frames[0])
		b.ResetTimer()
		for range b.N {
			w, _ = e.EncodeInto(w[:0], frames[0])
		}
	})
}

func TestVWS1RejectedFramePreservesSyncState(t *testing.T) {
	enc := NewStatefulEncoder(StatefulStreamOptions{MemLimitBytes: 64 << 10})
	dec := NewStatefulDecoder(StatefulStreamOptions{MemLimitBytes: 64 << 10})
	f0 := makeStreamPage(0, 16, false)
	w0, err := enc.EncodeInto(nil, f0)
	if err != nil {
		t.Fatal(err)
	}
	var out Frame
	if err := dec.DecodeInto(&out, w0); err != nil {
		t.Fatal(err)
	}
	epoch := enc.EpochID()
	dictB := enc.DictBytes()

	// Invalid frame with a different schema must not reset epoch or wipe dict.
	bad := &Frame{Rows: 4, Cols: []Column{{Kind: ColInt64, Ints: []int64{1, 2}}}}
	if _, err := enc.EncodeInto(nil, bad); !errors.Is(err, ErrStreamInvalid) {
		t.Fatalf("got %v want ErrStreamInvalid", err)
	}
	if enc.EpochID() != epoch || enc.DictBytes() != dictB {
		t.Fatalf("invalid frame mutated encoder state: epoch=%d->%d dict=%d->%d", epoch, enc.EpochID(), dictB, enc.DictBytes())
	}

	// Next valid batch still decodes without desync.
	w1, err := enc.EncodeInto(nil, makeStreamPage(1, 16, false))
	if err != nil {
		t.Fatal(err)
	}
	if err := dec.DecodeInto(&out, w1); err != nil {
		t.Fatalf("post-rejection decode failed: %v", err)
	}

	// Oversized reset frame must not overwrite decoder epoch or dict.
	bigEnc := NewStatefulEncoder(StatefulStreamOptions{})
	bigFrame := makeStreamPage(0, 2048, false) // 2048*8*8 = 128 KiB > 64 KiB limit
	wBig, err := bigEnc.EncodeInto(nil, bigFrame)
	if err != nil {
		t.Fatal(err)
	}
	decEpoch := dec.EpochID()
	if err := dec.DecodeInto(&out, wBig); !errors.Is(err, ErrStreamMemLimit) {
		t.Fatalf("got %v want ErrStreamMemLimit", err)
	}
	if dec.EpochID() != decEpoch {
		t.Fatalf("rejected frame mutated decoder epoch: %d->%d", decEpoch, dec.EpochID())
	}
}

func TestVWS1DecodeBytesColOverflowRejected(t *testing.T) {
	dec := NewStatefulDecoder(StatefulStreamOptions{})
	col := &Column{Kind: ColBytes}
	// vwsColModeDict with huge newCnt.
	badCnt := []byte{vwsColModeDict, 0xff, 0xff, 0xff, 0xff}
	if _, err := dec.decodeBytesCol(col, badCnt, 0, 1); !errors.Is(err, ErrStreamCorrupt) {
		t.Fatalf("bad newCnt: got %v want ErrStreamCorrupt", err)
	}
	// vwsColModeDict with newCnt=1 and huge string length.
	badLen := []byte{vwsColModeDict, 1, 0, 0, 0, 0xff, 0xff, 0xff, 0xff}
	if _, err := dec.decodeBytesCol(col, badLen, 0, 1); !errors.Is(err, ErrStreamCorrupt) {
		t.Fatalf("bad string len: got %v want ErrStreamCorrupt", err)
	}
	// vwsColModeRaw with huge payload length.
	badRaw := []byte{vwsColModeRaw, 0xff, 0xff, 0xff, 0xff}
	if _, err := dec.decodeBytesCol(col, badRaw, 0, 1); !errors.Is(err, ErrStreamCorrupt) {
		t.Fatalf("bad raw len: got %v want ErrStreamCorrupt", err)
	}
}

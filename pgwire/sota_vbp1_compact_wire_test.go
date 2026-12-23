package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"testing"
)

func setNullBit(bm []byte, i int) {
	bm[i>>3] |= 1 << (uint(i) & 7)
}

func isNullBit(bm []byte, i int) bool {
	return len(bm) > 0 && (bm[i>>3]>>(uint(i)&7))&1 != 0
}

func TestVBP1RequestResponseRoundTripAllShapes(t *testing.T) {
	var encSc, decSc VBP1Scratch
	for _, n := range []int{0, 1, 8, 64, 256, 1024} {
		// Sequential + negative + string dict request.
		ids := make([]int64, n)
		u64s := make([]uint64, n)
		strs := make([][]byte, n)
		nulls := make([]byte, vbp1NullBitmapBytes(n))
		dict := [][]byte{[]byte("acme"), []byte("globex"), []byte(""), []byte("initech")}
		for i := range n {
			ids[i] = int64(1000 + i)
			if i%17 == 0 {
				ids[i] = math.MinInt64
			} else if i%19 == 0 {
				ids[i] = math.MaxInt64
			}
			u64s[i] = uint64(i * 100)
			strs[i] = dict[i%len(dict)]
			if i%11 == 0 {
				setNullBit(nulls, i)
			}
		}
		req := VBP1Request{
			StmtID:     42,
			QueryCount: uint32(n),
			Flags:      VBP1FlagCRC32C,
			Columns: []VBP1Column{
				{Kind: VBP1ColInt64, Nulls: nulls, Int64: ids},
				{Kind: VBP1ColUint64, Uint64: u64s},
				{Kind: VBP1ColBytes, Nulls: nulls, Bytes: strs},
			},
		}
		frame, err := EncodeVBP1RequestInto(nil, &req, &encSc)
		if err != nil {
			t.Fatalf("n=%d encode req: %v", n, err)
		}
		got, err := DecodeVBP1RequestViewInto(frame, &decSc)
		if err != nil {
			t.Fatalf("n=%d decode req: %v", n, err)
		}
		if got.StmtID != 42 || got.QueryCount != uint32(n) || len(got.Columns) != 3 {
			t.Fatalf("n=%d header mismatch: %+v", n, got)
		}
		for i := range n {
			if !isNullBit(nulls, i) && got.Columns[0].Int64[i] != ids[i] {
				t.Fatalf("n=%d i=%d int64 got=%d want=%d", n, i, got.Columns[0].Int64[i], ids[i])
			}
			if got.Columns[1].Uint64[i] != u64s[i] {
				t.Fatalf("n=%d i=%d uint64 got=%d want=%d", n, i, got.Columns[1].Uint64[i], u64s[i])
			}
			if !isNullBit(nulls, i) && !bytes.Equal(got.Columns[2].Bytes[i], strs[i]) {
				t.Fatalf("n=%d i=%d bytes got=%q want=%q", n, i, got.Columns[2].Bytes[i], strs[i])
			}
		}

		// All-0-row DML ack response.
		dml := VBP1Response{
			StmtID:     42,
			QueryCount: uint32(n),
			Flags:      VBP1FlagCRC32C,
			TotalRows:  0,
		}
		dmlFrame, err := EncodeVBP1ResponseInto(nil, &dml, &encSc)
		if err != nil {
			t.Fatalf("n=%d encode dml: %v", n, err)
		}
		gotDML, err := DecodeVBP1ResponseViewInto(dmlFrame, &decSc)
		if err != nil {
			t.Fatalf("n=%d decode dml: %v", n, err)
		}
		if gotDML.Flags&VBP1FlagAllOK == 0 || gotDML.Flags&VBP1FlagAll0Row == 0 || gotDML.TotalRows != 0 {
			t.Fatalf("n=%d dml flags=%#x totalRows=%d", n, gotDML.Flags, gotDML.TotalRows)
		}
	}
}

func TestVBP1ResponseMixedErrorsAndMultiRow(t *testing.T) {
	var encSc, decSc VBP1Scratch
	rcs := []uint64{2, 0, 1, 3} // 4 ok queries out of 6 total
	errs := []VBP1Error{
		{QueryIndex: 1, Code: "23505", Message: "duplicate key"},
		{QueryIndex: 4, Code: "42601", Message: "syntax error"},
	}
	vals := []int64{10, 20, -5, math.MinInt64, 0, math.MaxInt64}
	resp := VBP1Response{
		StmtID:     7,
		QueryCount: 6,
		Flags:      VBP1FlagCRC32C,
		RowCounts:  rcs,
		Errors:     errs,
		Columns:    []VBP1Column{{Kind: VBP1ColInt64, Int64: vals}},
	}
	frame, err := EncodeVBP1ResponseInto(nil, &resp, &encSc)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeVBP1ResponseViewInto(frame, &decSc)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Flags&VBP1FlagAllOK != 0 || got.Flags&VBP1FlagAll1Row != 0 || got.Flags&VBP1FlagAll0Row != 0 {
		t.Fatalf("unexpected flags: %#x", got.Flags)
	}
	if len(got.Errors) != 2 || got.Errors[0] != errs[0] || got.Errors[1] != errs[1] {
		t.Fatalf("errors mismatch: %+v", got.Errors)
	}
	if got.TotalRows != 6 || len(got.RowCounts) != 4 {
		t.Fatalf("row counts mismatch: total=%d rcs=%v", got.TotalRows, got.RowCounts)
	}
	for i := range vals {
		if got.Columns[0].Int64[i] != vals[i] {
			t.Fatalf("val[%d] got=%d want=%d", i, got.Columns[0].Int64[i], vals[i])
		}
	}
}

func TestVBP1PropertyFuzz100K(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x12345678, 0x9abcdef0))
	var encSc, decSc VBP1Scratch
	var buf []byte
	const iters = 100_000
	var i64s [64]int64
	var bvals [64][]byte
	var rawBuf [64][16]byte
	var nullBuf [8]byte

	for iter := range iters {
		n := 1 + rng.IntN(64)
		mode := iter & 3
		clear(nullBuf[:])
		hasNull := rng.IntN(4) == 0
		for i := range n {
			switch mode {
			case 0: // monotonic / strided
				i64s[i] = int64(i*7 - 1000)
			case 1: // jittered
				i64s[i] = int64(rng.IntN(1000) - 500)
			case 2: // extreme full-width
				i64s[i] = int64(rng.Uint64())
			default: // constant
				i64s[i] = -987654321
			}
			ln := rng.IntN(16)
			if iter&7 == 0 && i > 0 {
				bvals[i] = bvals[i-1] // RLE runs
			} else if iter&7 == 1 {
				bvals[i] = rawBuf[i%3][:ln] // small dict
			} else {
				for k := range ln {
					rawBuf[i][k] = byte(rng.IntN(256))
				}
				bvals[i] = rawBuf[i][:ln]
			}
			if hasNull && rng.IntN(5) == 0 {
				setNullBit(nullBuf[:], i)
			}
		}
		var nbm []byte
		if hasNull {
			nbm = nullBuf[:vbp1NullBitmapBytes(n)]
		}
		resp := VBP1Response{
			StmtID:     uint32(iter),
			QueryCount: uint32(n),
			Flags:      VBP1FlagCRC32C,
			TotalRows:  uint64(n),
			Columns: []VBP1Column{
				{Kind: VBP1ColInt64, Nulls: nbm, Int64: i64s[:n]},
				{Kind: VBP1ColBytes, Nulls: nbm, Bytes: bvals[:n]},
			},
		}
		var err error
		buf, err = EncodeVBP1ResponseInto(buf[:0], &resp, &encSc)
		if err != nil {
			t.Fatalf("iter=%d encode: %v", iter, err)
		}
		got, err := DecodeVBP1ResponseViewInto(buf, &decSc)
		if err != nil {
			t.Fatalf("iter=%d decode: %v", iter, err)
		}
		for i := range n {
			if isNullBit(nbm, i) {
				if !isNullBit(got.Columns[0].Nulls, i) || !isNullBit(got.Columns[1].Nulls, i) {
					t.Fatalf("iter=%d i=%d lost null", iter, i)
				}
				continue
			}
			if got.Columns[0].Int64[i] != i64s[i] {
				t.Fatalf("iter=%d mode=%d i=%d int64 got=%d want=%d", iter, mode, i, got.Columns[0].Int64[i], i64s[i])
			}
			if !bytes.Equal(got.Columns[1].Bytes[i], bvals[i]) {
				t.Fatalf("iter=%d i=%d bytes mismatch", iter, i)
			}
		}
	}
}

func TestVBP1FailClosedCorruptAndTruncated(t *testing.T) {
	var encSc, decSc VBP1Scratch
	req := VBP1Request{
		StmtID:     1,
		QueryCount: 4,
		Flags:      VBP1FlagCRC32C,
		Columns:    []VBP1Column{{Kind: VBP1ColInt64, Int64: []int64{1, 2, 3, 4}}},
	}
	frame, err := EncodeVBP1RequestInto(nil, &req, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	// Every strict prefix must fail closed.
	for cut := range len(frame) {
		if _, err := DecodeVBP1RequestViewInto(frame[:cut], &decSc); err == nil {
			t.Fatalf("expected error on truncated len=%d/%d", cut, len(frame))
		}
	}
	// Flipping any byte must fail CRC32C.
	for i := range frame {
		corrupt := bytes.Clone(frame)
		corrupt[i] ^= 0x01
		if _, err := DecodeVBP1RequestViewInto(corrupt, &decSc); err == nil {
			t.Fatalf("expected error on flipped byte %d", i)
		}
	}
	// Oversized column/query counts must fail closed with ErrVBP1Limit.
	bad := bytes.Clone(frame[:vbp1HeaderBytes])
	bad[5] = 0 // no CRC
	binary.LittleEndian.PutUint16(bad[6:8], vbp1MaxCols+1)
	if _, err := DecodeVBP1RequestViewInto(bad, &decSc); !errors.Is(err, ErrVBP1Limit) {
		t.Fatalf("bad colCount got %v want ErrVBP1Limit", err)
	}
	binary.LittleEndian.PutUint16(bad[6:8], 0)
	binary.LittleEndian.PutUint32(bad[12:16], vbp1MaxQueries+1)
	if _, err := DecodeVBP1RequestViewInto(bad, &decSc); !errors.Is(err, ErrVBP1Limit) {
		t.Fatalf("bad queryCount got %v want ErrVBP1Limit", err)
	}
	// Wrong direction flag (response passed to request decoder).
	bad[5] = vbp1FlagIsResp
	binary.LittleEndian.PutUint32(bad[12:16], 0)
	if _, err := DecodeVBP1RequestViewInto(bad, &decSc); !errors.Is(err, ErrVBP1Corrupt) {
		t.Fatalf("direction mismatch got %v want ErrVBP1Corrupt", err)
	}
}

type mockVBP1Executor struct {
	begins int
	ends   int
	outVal []int64
	cols   [1]VBP1Column
}

func (m *mockVBP1Executor) Begin() error { m.begins++; return nil }
func (m *mockVBP1Executor) End()         { m.ends++ }
func (m *mockVBP1Executor) Execute(req *VBP1Request, resp *VBP1Response, _ *VBP1Scratch) error {
	n := int(req.QueryCount)
	if cap(m.outVal) < n {
		m.outVal = make([]int64, n)
	} else {
		m.outVal = m.outVal[:n]
	}
	in := req.Columns[0].Int64
	for i := range n {
		m.outVal[i] = in[i] + 100
	}
	resp.TotalRows = uint64(n)
	m.cols[0] = VBP1Column{Kind: VBP1ColInt64, Int64: m.outVal}
	resp.Columns = m.cols[:]
	return nil
}

type vbp1CountWriter struct {
	w      io.Writer
	writes atomic.Int64
}

func (c *vbp1CountWriter) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.w.Write(p)
}

func TestVBP1ExecuteLoopbackSingleWriteAndZeroAllocsWarm(t *testing.T) {
	const n = 256
	ids := make([]int64, n)
	for i := range n {
		ids[i] = int64(1000 + i)
	}
	var reqEncSc, reqDecSc, respSc VBP1Scratch
	req := VBP1Request{
		StmtID:     9,
		QueryCount: n,
		Flags:      VBP1FlagCRC32C,
		Columns:    []VBP1Column{{Kind: VBP1ColInt64, Int64: ids}},
	}
	reqFrame, err := EncodeVBP1RequestInto(nil, &req, &reqEncSc)
	if err != nil {
		t.Fatal(err)
	}

	var exec mockVBP1Executor
	dst := make([]byte, 0, 4096)
	dst, err = ExecuteVBP1BatchInto(dst[:0], reqFrame, &exec, &reqDecSc, &respSc)
	if err != nil {
		t.Fatal(err)
	}
	if exec.begins != 1 || exec.ends != 1 {
		t.Fatalf("expected 1 Begin/End, got %d/%d", exec.begins, exec.ends)
	}

	// Real loopback TCP 1-write syscall verification.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accCh := make(chan net.Conn, 1)
	go func() {
		if c, aerr := ln.Accept(); aerr == nil {
			accCh <- c
		}
	}()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2 := <-accCh
	defer c2.Close()

	cw := &vbp1CountWriter{w: c1}
	readCh := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len(dst))
		_, _ = io.ReadFull(c2, buf)
		readCh <- buf
	}()
	if err := WriteVBP1Frame(cw, dst); err != nil {
		t.Fatal(err)
	}
	gotWire := <-readCh
	if cw.writes.Load() != 1 || !bytes.Equal(gotWire, dst) {
		t.Fatalf("loopback writes=%d mismatch=%v", cw.writes.Load(), !bytes.Equal(gotWire, dst))
	}

	// Strict 0 allocs warm gate on encode + execute + decode.
	if a := testing.AllocsPerRun(200, func() {
		var e error
		reqFrame, e = EncodeVBP1RequestInto(reqFrame[:0], &req, &reqEncSc)
		if e != nil {
			t.Fatal(e)
		}
		dst, e = ExecuteVBP1BatchInto(dst[:0], reqFrame, &exec, &reqDecSc, &respSc)
		if e != nil {
			t.Fatal(e)
		}
		resp, e := DecodeVBP1ResponseViewInto(dst, &reqEncSc)
		if e != nil || resp.Columns[0].Int64[n-1] != 1000+n-1+100 {
			t.Fatalf("decode failed: %v", e)
		}
	}); a != 0 {
		t.Fatalf("warm VBP1 Encode+Execute+Decode allocated %.2f times, want 0", a)
	}
}

func BenchmarkVBP1VsPGv3(b *testing.B) {
	const n = 256
	// Workload A: sequential/strided point-selects (int64)
	seqIDs := make([]int64, n)
	jitIDs := make([]int64, n)
	rng := rand.New(rand.NewPCG(42, 99))
	for i := range n {
		seqIDs[i] = int64(10000 + i)
		jitIDs[i] = int64(10000 + rng.IntN(256))
	}

	var encSc, decSc, respSc VBP1Scratch
	cases := []struct {
		name string
		ids  []int64
	}{
		{"seq_int64_N256", seqIDs},
		{"jitter8_int64_N256", jitIDs},
	}
	for _, tc := range cases {
		req := VBP1Request{
			StmtID:     1,
			QueryCount: n,
			Flags:      VBP1FlagCRC32C,
			Columns:    []VBP1Column{{Kind: VBP1ColInt64, Int64: tc.ids}},
		}
		reqFrame, err := EncodeVBP1RequestInto(nil, &req, &encSc)
		if err != nil {
			b.Fatal(err)
		}
		var exec mockVBP1Executor
		respBuf := make([]byte, 0, 4096)
		respBuf, err = ExecuteVBP1BatchInto(respBuf[:0], reqFrame, &exec, &decSc, &respSc)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("%s_execute", tc.name), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				var e error
				respBuf, e = ExecuteVBP1BatchInto(respBuf[:0], reqFrame, &exec, &decSc, &respSc)
				if e != nil {
					b.Fatal(e)
				}
			}
			nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			qps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsQ, "ns/query")
			b.ReportMetric(qps, "queries/s")
			b.ReportMetric(float64(len(reqFrame))/float64(n), "reqB/query")
			b.ReportMetric(float64(len(respBuf))/float64(n), "respB/query")
		})
	}

	// Workload B: DML acks (allOK + all0Row)
	dml := VBP1Response{StmtID: 1, QueryCount: n, Flags: VBP1FlagCRC32C, TotalRows: 0}
	dmlBuf := make([]byte, 0, 64)
	var err error
	dmlBuf, err = EncodeVBP1ResponseInto(dmlBuf[:0], &dml, &respSc)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("dml_ack_N256_encode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var e error
			dmlBuf, e = EncodeVBP1ResponseInto(dmlBuf[:0], &dml, &respSc)
			if e != nil {
				b.Fatal(e)
			}
		}
		nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
		qps := float64(b.N*n) / b.Elapsed().Seconds()
		b.ReportMetric(nsQ, "ns/query")
		b.ReportMetric(qps, "queries/s")
		b.ReportMetric(float64(len(dmlBuf))/float64(n), "respB/query")
	})

	// Workload C: low-cardinality string response (8 distinct values)
	dict := [][]byte{[]byte("acme"), []byte("globex"), []byte("initech"), []byte("umbrella"), []byte("soylent"), []byte("stark"), []byte("wayne"), []byte("hooli")}
	strs := make([][]byte, n)
	for i := range n {
		strs[i] = dict[i%len(dict)]
	}
	strResp := VBP1Response{
		StmtID:     2,
		QueryCount: n,
		Flags:      VBP1FlagCRC32C,
		TotalRows:  n,
		Columns:    []VBP1Column{{Kind: VBP1ColBytes, Bytes: strs}},
	}
	strBuf := make([]byte, 0, 4096)
	strBuf, err = EncodeVBP1ResponseInto(strBuf[:0], &strResp, &respSc)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("lowcard_dict8_N256_encode", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var e error
			strBuf, e = EncodeVBP1ResponseInto(strBuf[:0], &strResp, &respSc)
			if e != nil {
				b.Fatal(e)
			}
		}
		nsQ := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
		qps := float64(b.N*n) / b.Elapsed().Seconds()
		b.ReportMetric(nsQ, "ns/query")
		b.ReportMetric(qps, "queries/s")
		b.ReportMetric(float64(len(strBuf))/float64(n), "respB/query")
	})
}

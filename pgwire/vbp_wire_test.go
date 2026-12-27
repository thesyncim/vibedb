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
	"strconv"
	"testing"
)

func setVBPNullBit(bm []byte, i int) {
	bm[i>>3] |= 1 << (uint(i) & 7)
}

func isVBPNullBit(bm []byte, i int) bool {
	return len(bm) > 0 && (bm[i>>3]>>(uint(i)&7))&1 != 0
}

func TestVBPStatelessRoundTripAllShapes(t *testing.T) {
	var encSc, decSc VBPScratch
	dict := [][]byte{[]byte("acme"), []byte("globex"), []byte(""), []byte("initech")}
	for _, stmtID := range []uint32{0, 42} {
		for _, n := range []int{0, 1, 8, 64, 256, 1024} {
			ids := make([]int64, n)
			u64s := make([]uint64, n)
			strs := make([][]byte, n)
			nulls := make([]byte, vbpNullBitmapBytes(n))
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
					setVBPNullBit(nulls, i)
				}
			}
			req := VBPRequest{
				StmtID:     stmtID,
				QueryCount: uint32(n),
				Flags:      VBPFlagCRC32C,
				Columns: []VBPColumn{
					{Kind: VBPColInt64, Nulls: nulls, Int64: ids},
					{Kind: VBPColUint64, Uint64: u64s},
					{Kind: VBPColBytes, Nulls: nulls, Bytes: strs},
				},
			}
			frame, err := EncodeVBPRequestInto(nil, &req, nil, &encSc)
			if err != nil {
				t.Fatalf("stmt=%d n=%d encode req: %v", stmtID, n, err)
			}
			got, err := DecodeVBPRequestViewInto(frame, nil, &decSc)
			if err != nil {
				t.Fatalf("stmt=%d n=%d decode req: %v", stmtID, n, err)
			}
			if got.StmtID != stmtID || got.QueryCount != uint32(n) || len(got.Columns) != 3 {
				t.Fatalf("stmt=%d n=%d header mismatch: %+v", stmtID, n, got)
			}
			for i := range n {
				if !isVBPNullBit(nulls, i) && got.Columns[0].Int64[i] != ids[i] {
					t.Fatalf("n=%d i=%d int64 got=%d want=%d", n, i, got.Columns[0].Int64[i], ids[i])
				}
				if got.Columns[1].Uint64[i] != u64s[i] {
					t.Fatalf("n=%d i=%d uint64 got=%d want=%d", n, i, got.Columns[1].Uint64[i], u64s[i])
				}
				if !isVBPNullBit(nulls, i) && !bytes.Equal(got.Columns[2].Bytes[i], strs[i]) {
					t.Fatalf("n=%d i=%d bytes got=%q want=%q", n, i, got.Columns[2].Bytes[i], strs[i])
				}
			}

			dml := VBPResponse{StmtID: stmtID, QueryCount: uint32(n), Flags: VBPFlagCRC32C, TotalRows: 0}
			dmlFrame, err := EncodeVBPResponseInto(nil, &dml, nil, &encSc)
			if err != nil {
				t.Fatalf("n=%d encode dml: %v", n, err)
			}
			gotDML, err := DecodeVBPResponseViewInto(dmlFrame, nil, &decSc)
			if err != nil {
				t.Fatalf("n=%d decode dml: %v", n, err)
			}
			if gotDML.Flags&VBPFlagAllOK == 0 || gotDML.Flags&VBPFlagAll0Row == 0 || gotDML.TotalRows != 0 {
				t.Fatalf("n=%d dml flags=%#x totalRows=%d", n, gotDML.Flags, gotDML.TotalRows)
			}
		}
	}
}

func TestVBPResponseMixedErrorsAndMultiRow(t *testing.T) {
	var encSc, decSc VBPScratch
	rcs := []uint64{2, 0, 1, 3}
	errs := []VBPError{
		{QueryIndex: 1, Code: "23505", Message: "duplicate key"},
		{QueryIndex: 4, Code: "42601", Message: "syntax error"},
	}
	vals := []int64{10, 20, -5, math.MinInt64, 0, math.MaxInt64}
	resp := VBPResponse{
		StmtID:     7,
		QueryCount: 6,
		Flags:      VBPFlagCRC32C,
		RowCounts:  rcs,
		Errors:     errs,
		Columns:    []VBPColumn{{Kind: VBPColInt64, Int64: vals}},
	}
	frame, err := EncodeVBPResponseInto(nil, &resp, nil, &encSc)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeVBPResponseViewInto(frame, nil, &decSc)
	if err != nil {
		t.Fatalf("decode: %v", err)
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

func TestVBPPropertyFuzz100K(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x12345678, 0x9abcdef0))
	var encSc, decSc VBPScratch
	var buf []byte
	var i64s [64]int64
	var bvals [64][]byte
	var rawBuf [64][16]byte
	var nullBuf [8]byte

	for iter := range 100_000 {
		n := 1 + rng.IntN(64)
		mode := iter & 3
		clear(nullBuf[:])
		hasNull := rng.IntN(4) == 0
		for i := range n {
			switch mode {
			case 0:
				i64s[i] = int64(i*7 - 1000)
			case 1:
				i64s[i] = int64(rng.IntN(1000) - 500)
			case 2:
				i64s[i] = int64(rng.Uint64())
			default:
				i64s[i] = -987654321
			}
			ln := rng.IntN(16)
			if iter&7 == 0 && i > 0 {
				bvals[i] = bvals[i-1]
			} else if iter&7 == 1 {
				bvals[i] = rawBuf[i%3][:ln]
			} else {
				for k := range ln {
					rawBuf[i][k] = byte(rng.IntN(256))
				}
				bvals[i] = rawBuf[i][:ln]
			}
			if hasNull && rng.IntN(5) == 0 {
				setVBPNullBit(nullBuf[:], i)
			}
		}
		var nbm []byte
		if hasNull {
			nbm = nullBuf[:vbpNullBitmapBytes(n)]
		}
		resp := VBPResponse{
			StmtID:     uint32(iter % 2),
			QueryCount: uint32(n),
			Flags:      VBPFlagCRC32C,
			TotalRows:  uint64(n),
			Columns: []VBPColumn{
				{Kind: VBPColInt64, Nulls: nbm, Int64: i64s[:n]},
				{Kind: VBPColBytes, Nulls: nbm, Bytes: bvals[:n]},
			},
		}
		var err error
		buf, err = EncodeVBPResponseInto(buf[:0], &resp, nil, &encSc)
		if err != nil {
			t.Fatalf("iter=%d encode: %v", iter, err)
		}
		got, err := DecodeVBPResponseViewInto(buf, nil, &decSc)
		if err != nil {
			t.Fatalf("iter=%d decode: %v", iter, err)
		}
		for i := range n {
			if isVBPNullBit(nbm, i) {
				if !isVBPNullBit(got.Columns[0].Nulls, i) || !isVBPNullBit(got.Columns[1].Nulls, i) {
					t.Fatalf("iter=%d i=%d lost null", iter, i)
				}
				continue
			}
			if got.Columns[0].Int64[i] != i64s[i] || !bytes.Equal(got.Columns[1].Bytes[i], bvals[i]) {
				t.Fatalf("iter=%d i=%d payload mismatch", iter, i)
			}
		}
	}
}

func TestVBPStatefulRoundTripAnchorAndWraparound10K(t *testing.T) {
	const n = 256
	encSess := NewVBPSession(3)
	decSess := NewVBPSession(3)
	var encSc, decSc VBPScratch
	var buf []byte

	dict := make([][]byte, 8)
	for i := range dict {
		dict[i] = bytes.Repeat([]byte{byte('a' + i)}, 256)
	}
	ids := make([]int64, n)
	u64s := make([]uint64, n)
	strs := make([][]byte, n)

	for batch := range 5 {
		for i := range n {
			ids[i] = int64(batch*n + i + 1000)
			u64s[i] = 42
			strs[i] = dict[(i+batch)%len(dict)]
		}
		resp := VBPResponse{
			QueryCount: n,
			Flags:      VBPFlagCRC32C,
			TotalRows:  n,
			Columns: []VBPColumn{
				{Kind: VBPColInt64, Int64: ids},
				{Kind: VBPColUint64, Uint64: u64s},
				{Kind: VBPColBytes, Bytes: strs},
			},
		}
		var err error
		buf, err = EncodeVBPResponseInto(buf[:0], &resp, encSess, &encSc)
		if err != nil {
			t.Fatalf("batch=%d encode: %v", batch, err)
		}
		got, err := DecodeVBPResponseViewInto(buf, decSess, &decSc)
		if err != nil {
			t.Fatalf("batch=%d decode: %v", batch, err)
		}
		if encSess.Epoch() != decSess.Epoch() {
			t.Fatalf("batch=%d epoch diverged enc=%#x dec=%#x", batch, encSess.Epoch(), decSess.Epoch())
		}
		for i := range n {
			if got.Columns[0].Int64[i] != ids[i] || got.Columns[1].Uint64[i] != 42 || !bytes.Equal(got.Columns[2].Bytes[i], strs[i]) {
				t.Fatalf("batch=%d row=%d mismatch", batch, i)
			}
		}
		if batch >= 2 {
			if bpr := float64(len(buf)) / float64(n); bpr > 0.65 {
				t.Fatalf("batch=%d expected <=0.65 B/row on warm wide batch, got %.3f", batch, bpr)
			}
		}
	}

	// Ring wraparound across 12,800 rows / >10,000 unique strings.
	encSess.Reset()
	decSess.Reset()
	rng := rand.New(rand.NewPCG(0xdeadbeef, 0xcafebabe))
	const batchRows = 64
	vals := make([][]byte, batchRows)
	wids := make([]int64, batchRows)
	raw := make([][]byte, batchRows)
	nulls := make([]byte, vbpNullBitmapBytes(batchRows))
	for b := range 200 {
		clear(nulls)
		for i := range batchRows {
			wids[i] = int64(b*batchRows + i)
			if i%3 == 0 && i >= 3 {
				vals[i] = vals[i-3]
			} else if i%5 == 0 && b > 0 {
				vals[i] = fmt.Appendf(raw[i][:0], "shared-hot-tag-%02d-payload", rng.IntN(16))
			} else {
				ln := 20 + rng.IntN(140)
				raw[i] = fmt.Appendf(raw[i][:0], "uniq-%06d-%06d-%s", b, i, bytes.Repeat([]byte{'x'}, ln))
				vals[i] = raw[i]
			}
			if i%13 == 0 {
				setVBPNullBit(nulls, i)
			}
		}
		if b == 100 {
			wids[0] = math.MinInt64
			wids[1] = math.MaxInt64
		}
		resp := VBPResponse{
			QueryCount: batchRows,
			Flags:      VBPFlagCRC32C,
			TotalRows:  batchRows,
			Columns: []VBPColumn{
				{Kind: VBPColInt64, Nulls: nulls, Int64: wids},
				{Kind: VBPColBytes, Nulls: nulls, Bytes: vals},
			},
		}
		var err error
		buf, err = EncodeVBPResponseInto(buf[:0], &resp, encSess, &encSc)
		if err != nil {
			t.Fatalf("wrap batch=%d encode: %v", b, err)
		}
		got, err := DecodeVBPResponseViewInto(buf, decSess, &decSc)
		if err != nil {
			t.Fatalf("wrap batch=%d decode: %v", b, err)
		}
		if encSess.Epoch() != decSess.Epoch() || encSess.RingCount() != decSess.RingCount() {
			t.Fatalf("wrap batch=%d state mismatch", b)
		}
		for i := range batchRows {
			if isVBPNullBit(nulls, i) {
				continue
			}
			if got.Columns[0].Int64[i] != wids[i] || !bytes.Equal(got.Columns[1].Bytes[i], vals[i]) {
				t.Fatalf("wrap batch=%d row=%d mismatch", b, i)
			}
		}
	}
}

func TestVBPFailClosedDesyncTruncationCRCAndLimits(t *testing.T) {
	encSess := NewVBPSession(1)
	decSess := NewVBPSession(1)
	var encSc, decSc VBPScratch

	resp := VBPResponse{
		QueryCount: 3,
		Flags:      VBPFlagCRC32C,
		TotalRows:  3,
		Columns:    []VBPColumn{{Kind: VBPColBytes, Bytes: [][]byte{[]byte("alpha"), []byte("beta"), []byte("alpha")}}},
	}
	f1, err := EncodeVBPResponseInto(nil, &resp, encSess, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := EncodeVBPResponseInto(nil, &resp, encSess, &encSc)
	if err != nil {
		t.Fatal(err)
	}

	epochBefore := decSess.Epoch()
	if _, err := DecodeVBPResponseViewInto(f2, decSess, &decSc); !errors.Is(err, ErrVBPDesync) {
		t.Fatalf("skipped frame got %v want ErrVBPDesync", err)
	}
	if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
		t.Fatal("desync mutated decoder state")
	}
	for cut := range len(f1) {
		if _, err := DecodeVBPResponseViewInto(f1[:cut], decSess, &decSc); err == nil {
			t.Fatalf("truncated len=%d/%d succeeded", cut, len(f1))
		}
		if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
			t.Fatalf("truncated len=%d mutated decoder state", cut)
		}
	}
	for i := range f1 {
		corrupt := bytes.Clone(f1)
		corrupt[i] ^= 0x01
		if _, err := DecodeVBPResponseViewInto(corrupt, decSess, &decSc); err == nil {
			t.Fatalf("bit-flip %d succeeded", i)
		}
		if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
			t.Fatalf("bit-flip %d mutated decoder state", i)
		}
	}

	// No-CRC truncation must also stay atomic.
	e2, d2 := NewVBPSession(1), NewVBPSession(1)
	respNoCRC := resp
	respNoCRC.Flags = 0
	fNoCRC, err := EncodeVBPResponseInto(nil, &respNoCRC, e2, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	for cut := range len(fNoCRC) {
		if _, err := DecodeVBPResponseViewInto(fNoCRC[:cut], d2, &decSc); err == nil {
			t.Fatalf("no-crc truncated len=%d succeeded", cut)
		}
		if d2.Epoch() != vbpInitEpoch || d2.RingCount() != 0 {
			t.Fatalf("no-crc truncated len=%d mutated state", cut)
		}
	}

	// Applying f1, f2, and reset frame succeeds cleanly.
	if _, err := DecodeVBPResponseViewInto(f1, decSess, &decSc); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeVBPResponseViewInto(f2, decSess, &decSc); err != nil {
		t.Fatal(err)
	}
	respReset := resp
	respReset.Flags = VBPFlagCRC32C | VBPFlagReset
	fReset, err := EncodeVBPResponseInto(nil, &respReset, encSess, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeVBPResponseViewInto(fReset, NewVBPSession(1), &decSc); err != nil {
		t.Fatalf("reset frame failed: %v", err)
	}

	// Limits & direction mismatch.
	bad := bytes.Clone(f1[:vbpBaseHdrBytes])
	bad[5] = VBPFlagStateless
	binary.LittleEndian.PutUint16(bad[6:8], vbpMaxCols+1)
	if _, err := DecodeVBPRequestViewInto(bad, nil, &decSc); !errors.Is(err, ErrVBPLimit) {
		t.Fatalf("bad colCount got %v want ErrVBPLimit", err)
	}
	bad[5] = VBPFlagIsResp | VBPFlagStateless
	binary.LittleEndian.PutUint16(bad[6:8], 0)
	if _, err := DecodeVBPRequestViewInto(bad, nil, &decSc); !errors.Is(err, ErrVBPCorrupt) {
		t.Fatalf("direction mismatch got %v want ErrVBPCorrupt", err)
	}
}

func TestVBPLoopbackStreamingAndZeroAllocsWarm(t *testing.T) {
	const n = 256
	dict := make([][]byte, 8)
	for i := range dict {
		dict[i] = bytes.Repeat([]byte{byte('A' + i)}, 256)
	}
	ids := make([]int64, n)
	vals := make([][]byte, n)
	for i := range n {
		vals[i] = dict[i%len(dict)]
	}
	cols := []VBPColumn{
		{Kind: VBPColInt64, Int64: ids},
		{Kind: VBPColBytes, Bytes: vals},
	}

	// Stateful loopback TCP stream.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srvDone := make(chan error, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			srvDone <- aerr
			return
		}
		defer conn.Close()
		s := NewVBPSession(2)
		var sc VBPScratch
		buf := make([]byte, 4, 8192)
		for b := range 6 {
			for i := range n {
				ids[i] = int64(b*n + i)
			}
			resp := VBPResponse{QueryCount: n, Flags: VBPFlagCRC32C, TotalRows: n, Columns: cols}
			out, eerr := EncodeVBPResponseInto(buf[:4], &resp, s, &sc)
			if eerr != nil {
				srvDone <- eerr
				return
			}
			binary.LittleEndian.PutUint32(out[0:4], uint32(len(out)-4))
			buf = out
			if err := WriteVBPFrame(conn, out); err != nil {
				srvDone <- err
				return
			}
		}
		srvDone <- nil
	}()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	decSess := NewVBPSession(2)
	var decSc VBPScratch
	var hdr [4]byte
	recv := make([]byte, 0, 8192)
	for b := range 6 {
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			t.Fatal(err)
		}
		fl := int(binary.LittleEndian.Uint32(hdr[:]))
		if cap(recv) < fl {
			recv = make([]byte, fl)
		}
		if _, err := io.ReadFull(conn, recv[:fl]); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeVBPResponseViewInto(recv[:fl], decSess, &decSc)
		if err != nil || got.Columns[0].Int64[n-1] != int64(b*n+n-1) || !bytes.Equal(got.Columns[1].Bytes[0], dict[0]) {
			t.Fatalf("batch=%d decode failed: %v", b, err)
		}
	}
	if err := <-srvDone; err != nil {
		t.Fatal(err)
	}

	// Zero-alloc warm gates for both stateless & stateful Encode+Decode.
	var encSc VBPScratch
	frame := make([]byte, 0, 4096)
	resp := VBPResponse{QueryCount: n, Flags: VBPFlagCRC32C, TotalRows: n, Columns: cols}
	if a := testing.AllocsPerRun(200, func() {
		var e error
		frame, e = EncodeVBPResponseInto(frame[:0], &resp, nil, &encSc)
		if e != nil {
			t.Fatal(e)
		}
		g, e := DecodeVBPResponseViewInto(frame, nil, &decSc)
		if e != nil || g.TotalRows != n {
			t.Fatalf("stateless decode failed: %v", e)
		}
	}); a != 0 {
		t.Fatalf("stateless warm VBP allocated %.2f times, want 0", a)
	}

	encSess := NewVBPSession(2)
	decSess.Reset()
	for b := range 2 {
		for i := range n {
			ids[i] = int64(b*n + i)
		}
		frame, err = EncodeVBPResponseInto(frame[:0], &resp, encSess, &encSc)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = DecodeVBPResponseViewInto(frame, decSess, &decSc); err != nil {
			t.Fatal(err)
		}
	}
	batch := 2
	if a := testing.AllocsPerRun(200, func() {
		for i := range n {
			ids[i] = int64(batch*n + i)
		}
		batch++
		var e error
		frame, e = EncodeVBPResponseInto(frame[:0], &resp, encSess, &encSc)
		if e != nil {
			t.Fatal(e)
		}
		g, e := DecodeVBPResponseViewInto(frame, decSess, &decSc)
		if e != nil || g.TotalRows != n || !bytes.Equal(g.Columns[1].Bytes[0], dict[0]) {
			t.Fatalf("stateful decode failed: %v", e)
		}
	}); a != 0 {
		t.Fatalf("stateful warm VBP allocated %.2f times, want 0", a)
	}
}

func appendPGv3Row(dst []byte, id int64, val []byte) []byte {
	var num [32]byte
	idBytes := strconv.AppendInt(num[:0], id, 10)
	dst = append(dst, pipelineBindComplete[:]...)
	vals := [2][]byte{idBytes, val}
	dst = AppendPipelineTextDataRow(dst, vals[:])
	dst = appendPipelineCommandComplete(dst, "SELECT 1")
	return appendReadyForQuery(dst, statusIdle)
}

func BenchmarkVBP(b *testing.B) {
	const n = 256
	dict256 := make([][]byte, 8)
	for i := range 8 {
		dict256[i] = bytes.Repeat([]byte{byte('a' + i)}, 256)
	}
	ids := make([]int64, n)
	vals256 := make([][]byte, n)
	same256 := make([][]byte, n)
	for i := range n {
		ids[i] = int64(i)
		vals256[i] = dict256[i%8]
		same256[i] = dict256[0]
	}
	cases := []struct {
		name string
		cols []VBPColumn
	}{
		{"wide256_dict8_seqID_N256", []VBPColumn{
			{Kind: VBPColInt64, Int64: ids},
			{Kind: VBPColBytes, Bytes: vals256},
		}},
		{"unchanged_wide256_N256", []VBPColumn{
			{Kind: VBPColBytes, Bytes: same256},
		}},
	}
	for _, tc := range cases {
		pgBuf := make([]byte, 0, n*320)
		b.Run(tc.name+"/pgv3", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pgBuf = pgBuf[:0]
				for i := range n {
					if len(tc.cols) == 2 {
						pgBuf = appendPGv3Row(pgBuf, tc.cols[0].Int64[i], tc.cols[1].Bytes[i])
					} else {
						pgBuf = append(pgBuf, pipelineBindComplete[:]...)
						one := [1][]byte{tc.cols[0].Bytes[i]}
						pgBuf = AppendPipelineTextDataRow(pgBuf, one[:])
						pgBuf = appendPipelineCommandComplete(pgBuf, "SELECT 1")
						pgBuf = appendReadyForQuery(pgBuf, statusIdle)
					}
				}
			}
			b.ReportMetric(float64(len(pgBuf))/float64(n), "B/row")
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "rows/s")
		})
		for _, stateful := range []bool{false, true} {
			mode := "stateless"
			var encSess, decSess *VBPSession
			if stateful {
				mode = "stateful"
				encSess = NewVBPSession(len(tc.cols))
				decSess = NewVBPSession(len(tc.cols))
			}
			var encSc, decSc VBPScratch
			buf := make([]byte, 0, 8192)
			resp := VBPResponse{QueryCount: n, Flags: VBPFlagCRC32C, TotalRows: n, Columns: tc.cols}
			b.Run(tc.name+"/vbp_"+mode, func(b *testing.B) {
				var err error
				for range 2 {
					buf, err = EncodeVBPResponseInto(buf[:0], &resp, encSess, &encSc)
					if err != nil {
						b.Fatal(err)
					}
					if _, err = DecodeVBPResponseViewInto(buf, decSess, &decSc); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					buf, err = EncodeVBPResponseInto(buf[:0], &resp, encSess, &encSc)
					if err != nil {
						b.Fatal(err)
					}
					if _, err = DecodeVBPResponseViewInto(buf, decSess, &decSc); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(buf))/float64(n), "B/row")
				b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "rows/s")
			})
		}
	}
}

func TestVBPRequestResetCommitsAfterCompleteBody(t *testing.T) {
	enc, dec := NewVBPSession(2), NewVBPSession(2)
	var write, read VBPScratch
	req := VBPRequest{StmtID: 7, QueryCount: 2, Columns: []VBPColumn{
		{Kind: VBPColBytes, Bytes: [][]byte{[]byte("old-a"), []byte("old-b")}},
		{Kind: VBPColInt64, Int64: []int64{1, 2}},
	}}
	encode := func() []byte {
		t.Helper()
		frame, err := EncodeVBPRequestInto(nil, &req, enc, &write)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	if _, err := DecodeVBPRequestViewInto(encode(), dec, &read); err != nil {
		t.Fatal(err)
	}
	epoch, count := dec.Epoch(), dec.RingCount()
	next := encode()
	req.Flags = VBPFlagReset
	req.Columns[0].Bytes = [][]byte{[]byte("new-a"), []byte("new-b")}
	reset := encode()

	// A trailing byte is detected only after all ring and anchor updates
	// have been staged. The previous epoch must still be usable.
	if _, err := DecodeVBPRequestViewInto(append(reset, 0xff), dec, &read); !errors.Is(err, ErrVBPCorrupt) {
		t.Fatalf("reset with trailing data: %v, want ErrVBPCorrupt", err)
	}
	if dec.Epoch() != epoch || dec.RingCount() != count {
		t.Fatal("invalid reset changed decoder state")
	}
	got, err := DecodeVBPRequestViewInto(next, dec, &read)
	if err != nil || !bytes.Equal(got.Columns[0].Bytes[0], []byte("old-a")) {
		t.Fatalf("previous epoch continuation = %+v, %v", got, err)
	}
	got, err = DecodeVBPRequestViewInto(reset, dec, &read)
	if err != nil || !bytes.Equal(got.Columns[0].Bytes[0], []byte("new-a")) {
		t.Fatalf("valid reset = %+v, %v", got, err)
	}
	if dec.Epoch() != enc.Epoch() || dec.RingCount() != enc.RingCount() {
		t.Fatal("valid reset left the sessions out of sync")
	}
}

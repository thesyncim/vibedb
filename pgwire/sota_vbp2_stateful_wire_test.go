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

func TestVBP2StatefulRoundTripAndAnchorDelta(t *testing.T) {
	const n = 256
	encSess := NewVBP2Session(3)
	decSess := NewVBP2Session(3)
	var encSc, decSc VBP2Scratch
	var buf []byte

	dict := make([][]byte, 8)
	for i := range dict {
		dict[i] = bytes.Repeat([]byte{byte('a' + i)}, 256)
	}
	ids := make([]int64, n)
	u64s := make([]uint64, n)
	strs := make([][]byte, n)

	// Run 5 consecutive batches: batch 0 warms ring, batches 1..4 hit temporal anchors + ring palette!
	for batch := range 5 {
		for i := range n {
			ids[i] = int64(batch*n + i + 1000)
			u64s[i] = uint64(42)
			strs[i] = dict[(i+batch)%len(dict)]
		}
		cols := []VBP1Column{
			{Kind: VBP1ColInt64, Int64: ids},
			{Kind: VBP1ColUint64, Uint64: u64s},
			{Kind: VBP1ColBytes, Bytes: strs},
		}
		var err error
		buf, err = EncodeVBP2ResponseInto(buf[:0], encSess, n, cols, VBP2FlagCRC32C, &encSc)
		if err != nil {
			t.Fatalf("batch=%d encode: %v", batch, err)
		}
		gotN, gotCols, _, err := DecodeVBP2ResponseViewInto(buf, decSess, &decSc)
		if err != nil {
			t.Fatalf("batch=%d decode: %v", batch, err)
		}
		if gotN != n || len(gotCols) != 3 {
			t.Fatalf("batch=%d header mismatch n=%d cols=%d", batch, gotN, len(gotCols))
		}
		if encSess.Epoch() != decSess.Epoch() {
			t.Fatalf("batch=%d epoch diverged enc=%#x dec=%#x", batch, encSess.Epoch(), decSess.Epoch())
		}
		for i := range n {
			if gotCols[0].Int64[i] != ids[i] {
				t.Fatalf("batch=%d row=%d int64 got=%d want=%d", batch, i, gotCols[0].Int64[i], ids[i])
			}
			if gotCols[1].Uint64[i] != u64s[i] {
				t.Fatalf("batch=%d row=%d uint64 got=%d want=%d", batch, i, gotCols[1].Uint64[i], u64s[i])
			}
			if !bytes.Equal(gotCols[2].Bytes[i], strs[i]) {
				t.Fatalf("batch=%d row=%d bytes mismatch", batch, i)
			}
		}
		if batch >= 2 {
			bpr := float64(len(buf)) / float64(n)
			if bpr > 0.65 {
				t.Fatalf("batch=%d expected <=0.65 B/row on warm wide batch, got %.3f B/row (%d B)", batch, bpr, len(buf))
			}
		}
	}
}

func TestVBP2RingWraparound10KUniqueStrings(t *testing.T) {
	encSess := NewVBP2Session(2)
	decSess := NewVBP2Session(2)
	var encSc, decSc VBP2Scratch
	var buf []byte
	rng := rand.New(rand.NewPCG(0xdeadbeef, 0xcafebabe))

	const batchRows = 64
	const batches = 200 // 12,800 total rows, >10,000 unique strings triggering many arena+ring wraps!
	vals := make([][]byte, batchRows)
	ids := make([]int64, batchRows)
	raw := make([][]byte, batchRows)
	nulls := make([]byte, vbp1NullBitmapBytes(batchRows))

	for b := range batches {
		clear(nulls)
		for i := range batchRows {
			ids[i] = int64(b*batchRows + i)
			// Mix unique strings (forcing eviction/wrap) with recent repeats (hits).
			if i%3 == 0 && i >= 3 {
				vals[i] = vals[i-3]
			} else if i%5 == 0 && b > 0 {
				vals[i] = fmt.Appendf(raw[i][:0], "shared-hot-tag-%02d-%s", rng.IntN(16), "payload")
			} else {
				ln := 20 + rng.IntN(140)
				raw[i] = fmt.Appendf(raw[i][:0], "uniq-%06d-%06d-%s", b, i, bytes.Repeat([]byte{'x'}, ln))
				vals[i] = raw[i]
			}
			if i%13 == 0 {
				nulls[i>>3] |= 1 << (uint(i) & 7)
			}
		}
		if b == 100 {
			ids[0] = math.MinInt64
			ids[1] = math.MaxInt64
		}
		cols := []VBP1Column{
			{Kind: VBP1ColInt64, Nulls: nulls, Int64: ids},
			{Kind: VBP1ColBytes, Nulls: nulls, Bytes: vals},
		}
		var err error
		buf, err = EncodeVBP2ResponseInto(buf[:0], encSess, batchRows, cols, VBP2FlagCRC32C, &encSc)
		if err != nil {
			t.Fatalf("batch=%d encode: %v", b, err)
		}
		_, gotCols, _, err := DecodeVBP2ResponseViewInto(buf, decSess, &decSc)
		if err != nil {
			t.Fatalf("batch=%d decode: %v", b, err)
		}
		if encSess.Epoch() != decSess.Epoch() || encSess.RingCount() != decSess.RingCount() {
			t.Fatalf("batch=%d state mismatch enc=(%#x,%d) dec=(%#x,%d)",
				b, encSess.Epoch(), encSess.RingCount(), decSess.Epoch(), decSess.RingCount())
		}
		for i := range batchRows {
			if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
				continue
			}
			if gotCols[0].Int64[i] != ids[i] {
				t.Fatalf("batch=%d row=%d int64 got=%d want=%d", b, i, gotCols[0].Int64[i], ids[i])
			}
			if !bytes.Equal(gotCols[1].Bytes[i], vals[i]) {
				t.Fatalf("batch=%d row=%d bytes got=%q want=%q", b, i, gotCols[1].Bytes[i], vals[i])
			}
		}
	}
}

func TestVBP2FailClosedDesyncTruncationAndCRC(t *testing.T) {
	encSess := NewVBP2Session(1)
	decSess := NewVBP2Session(1)
	var encSc, decSc VBP2Scratch

	cols := []VBP1Column{{Kind: VBP1ColBytes, Bytes: [][]byte{[]byte("alpha"), []byte("beta"), []byte("alpha")}}}
	f1, err := EncodeVBP2ResponseInto(nil, encSess, 3, cols, VBP2FlagCRC32C, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := EncodeVBP2ResponseInto(nil, encSess, 3, cols, VBP2FlagCRC32C, &encSc)
	if err != nil {
		t.Fatal(err)
	}

	// Skipping f1 and feeding f2 must fail closed with ErrVBP2Desync without mutating decSess.
	epochBefore := decSess.Epoch()
	if _, _, _, err := DecodeVBP2ResponseViewInto(f2, decSess, &decSc); !errors.Is(err, ErrVBP2Desync) {
		t.Fatalf("expected ErrVBP2Desync on skipped frame, got %v", err)
	}
	if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
		t.Fatalf("desync frame mutated decoder state: epoch=%#x count=%d", decSess.Epoch(), decSess.RingCount())
	}

	// Every strict prefix of f1 must fail closed without mutating decSess.
	for cut := range len(f1) {
		if _, _, _, err := DecodeVBP2ResponseViewInto(f1[:cut], decSess, &decSc); err == nil {
			t.Fatalf("expected error on truncated len=%d/%d", cut, len(f1))
		}
		if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
			t.Fatalf("truncated len=%d mutated decoder state", cut)
		}
	}

	// Every single-bit flip of f1 must fail CRC32C without mutating decSess.
	for i := range f1 {
		corrupt := bytes.Clone(f1)
		corrupt[i] ^= 0x01
		if _, _, _, err := DecodeVBP2ResponseViewInto(corrupt, decSess, &decSc); err == nil {
			t.Fatalf("expected error on flipped byte %d", i)
		}
		if decSess.Epoch() != epochBefore || decSess.RingCount() != 0 {
			t.Fatalf("corrupt byte %d mutated decoder state", i)
		}
	}

	// Even WITHOUT CRC32C, truncating f1NoCRC mid-body must fail atomically.
	e2 := NewVBP2Session(1)
	d2 := NewVBP2Session(1)
	fNoCRC, err := EncodeVBP2ResponseInto(nil, e2, 3, cols, 0, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	for cut := range len(fNoCRC) {
		if _, _, _, err := DecodeVBP2ResponseViewInto(fNoCRC[:cut], d2, &decSc); err == nil {
			t.Fatalf("no-crc truncated len=%d/%d succeeded", cut, len(fNoCRC))
		}
		if d2.Epoch() != vbp2InitEpoch || d2.RingCount() != 0 {
			t.Fatalf("no-crc truncated len=%d mutated decoder state", cut)
		}
	}

	// Applying f1 now succeeds cleanly, then f2 succeeds cleanly.
	if _, _, _, err := DecodeVBP2ResponseViewInto(f1, decSess, &decSc); err != nil {
		t.Fatalf("f1 decode failed: %v", err)
	}
	if _, _, _, err := DecodeVBP2ResponseViewInto(f2, decSess, &decSc); err != nil {
		t.Fatalf("f2 decode failed: %v", err)
	}

	// 0-RTT reset recovery re-syncs cleanly after arbitrary divergence.
	fReset, err := EncodeVBP2ResponseInto(nil, encSess, 3, cols, VBP2FlagCRC32C|VBP2FlagReset, &encSc)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := DecodeVBP2ResponseViewInto(fReset, NewVBP2Session(1), &decSc); err != nil {
		t.Fatalf("reset frame failed against fresh receiver: %v", err)
	}
}

func TestVBP2LiveLoopbackTCPStreamingAndZeroAllocsWarm(t *testing.T) {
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
	cols := []VBP1Column{
		{Kind: VBP1ColInt64, Int64: ids},
		{Kind: VBP1ColBytes, Bytes: vals},
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	const batches = 8
	srvDone := make(chan error, 1)
	go func() {
		conn, aerr := ln.Accept()
		if aerr != nil {
			srvDone <- aerr
			return
		}
		defer conn.Close()
		s := NewVBP2Session(2)
		var sc VBP2Scratch
		buf := make([]byte, 4, 8192)
		for b := range batches {
			for i := range n {
				ids[i] = int64(b*n + i)
			}
			out, eerr := EncodeVBP2ResponseInto(buf[:4], s, n, cols, VBP2FlagCRC32C, &sc)
			if eerr != nil {
				srvDone <- eerr
				return
			}
			binary.LittleEndian.PutUint32(out[0:4], uint32(len(out)-4))
			buf = out
			if err := WriteVBP1Frame(conn, out); err != nil {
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

	decSess := NewVBP2Session(2)
	var decSc VBP2Scratch
	var hdr [4]byte
	recv := make([]byte, 0, 8192)
	for b := range batches {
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
		gotN, gotCols, _, err := DecodeVBP2ResponseViewInto(recv[:fl], decSess, &decSc)
		if err != nil || gotN != n {
			t.Fatalf("batch=%d decode n=%d err=%v", b, gotN, err)
		}
		if gotCols[0].Int64[n-1] != int64(b*n+n-1) || !bytes.Equal(gotCols[1].Bytes[0], dict[0]) {
			t.Fatalf("batch=%d payload mismatch", b)
		}
	}
	if err := <-srvDone; err != nil {
		t.Fatal(err)
	}

	// Strict 0.00 allocs/run warm gate on Encode + Decode with CRC32C enabled.
	encSess := NewVBP2Session(2)
	var encSc VBP2Scratch
	frame := make([]byte, 0, 4096)
	// Warm session and buffers (batch 0 populates ring, batch 1 sets anchor step).
	for b := range 2 {
		for i := range n {
			ids[i] = int64(b*n + i)
		}
		frame, err = EncodeVBP2ResponseInto(frame[:0], encSess, n, cols, VBP2FlagCRC32C, &encSc)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := DecodeVBP2ResponseViewInto(frame, decSess, &decSc); err != nil {
			// Reset decSess to match encSess cleanly for warm gate.
			encSess.Reset()
			decSess.Reset()
			break
		}
	}
	encSess.Reset()
	decSess.Reset()
	for b := range 2 {
		for i := range n {
			ids[i] = int64(b*n + i)
		}
		frame, err = EncodeVBP2ResponseInto(frame[:0], encSess, n, cols, VBP2FlagCRC32C, &encSc)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := DecodeVBP2ResponseViewInto(frame, decSess, &decSc); err != nil {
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
		frame, e = EncodeVBP2ResponseInto(frame[:0], encSess, n, cols, VBP2FlagCRC32C, &encSc)
		if e != nil {
			t.Fatal(e)
		}
		gn, gc, _, e := DecodeVBP2ResponseViewInto(frame, decSess, &decSc)
		if e != nil || gn != n || !bytes.Equal(gc[1].Bytes[0], dict[0]) {
			t.Fatalf("warm decode failed: %v", e)
		}
	}); a != 0 {
		t.Fatalf("warm VBP2 Encode+Decode allocated %.2f times, want 0", a)
	}
}

func appendPGv3ResultRow(dst []byte, id int64, val []byte) []byte {
	var num [32]byte
	idBytes := strconv.AppendInt(num[:0], id, 10)
	// DataRow ('D') + CommandComplete ('C', "SELECT 1\0") + BindComplete ('2') + ReadyForQuery ('Z')
	dst = append(dst, pipelineBindComplete[:]...)
	vals := [2][]byte{idBytes, val}
	dst = AppendPipelineTextDataRow(dst, vals[:])
	dst = appendPipelineCommandComplete(dst, "SELECT 1")
	dst = appendReadyForQuery(dst, statusIdle)
	return dst
}

func BenchmarkVBP2VsVBP1VsPGv3(b *testing.B) {
	const n = 256
	dict256 := make([][]byte, 8)
	dict16 := make([][]byte, 8)
	for i := range 8 {
		dict256[i] = bytes.Repeat([]byte{byte('a' + i)}, 256)
		dict16[i] = bytes.Repeat([]byte{byte('A' + i)}, 16)
	}
	ids := make([]int64, n)
	vals256 := make([][]byte, n)
	vals16 := make([][]byte, n)
	same256 := make([][]byte, n)
	for i := range n {
		ids[i] = int64(i)
		vals256[i] = dict256[i%8]
		vals16[i] = dict16[i%8]
		same256[i] = dict256[0]
	}

	cases := []struct {
		name string
		cols []VBP1Column
	}{
		{"wide256_dict8_seqID_N256", []VBP1Column{
			{Kind: VBP1ColInt64, Int64: ids},
			{Kind: VBP1ColBytes, Bytes: vals256},
		}},
		{"str16_dict8_seqID_N256", []VBP1Column{
			{Kind: VBP1ColInt64, Int64: ids},
			{Kind: VBP1ColBytes, Bytes: vals16},
		}},
		{"unchanged_wide256_N256", []VBP1Column{
			{Kind: VBP1ColBytes, Bytes: same256},
		}},
	}

	for _, tc := range cases {
		// PG v3 baseline.
		pgBuf := make([]byte, 0, n*320)
		b.Run(tc.name+"/pgv3", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pgBuf = pgBuf[:0]
				for i := range n {
					if len(tc.cols) == 2 {
						pgBuf = appendPGv3ResultRow(pgBuf, tc.cols[0].Int64[i], tc.cols[1].Bytes[i])
					} else {
						pgBuf = append(pgBuf, pipelineBindComplete[:]...)
						one := [1][]byte{tc.cols[0].Bytes[i]}
						pgBuf = AppendPipelineTextDataRow(pgBuf, one[:])
						pgBuf = appendPipelineCommandComplete(pgBuf, "SELECT 1")
						pgBuf = appendReadyForQuery(pgBuf, statusIdle)
					}
				}
			}
			nsR := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			rps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsR, "ns/row")
			b.ReportMetric(rps, "rows/s")
			b.ReportMetric(float64(len(pgBuf))/float64(n), "B/row")
		})

		// Stateless VBP1 baseline (CRC32C on).
		var v1Enc, v1Dec VBP1Scratch
		v1Resp := VBP1Response{
			StmtID:     1,
			QueryCount: n,
			Flags:      VBP1FlagCRC32C,
			TotalRows:  n,
			Columns:    tc.cols,
		}
		v1Buf := make([]byte, 0, 8192)
		b.Run(tc.name+"/vbp1_enc_dec", func(b *testing.B) {
			var err error
			v1Buf, err = EncodeVBP1ResponseInto(v1Buf[:0], &v1Resp, &v1Enc)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				v1Buf, err = EncodeVBP1ResponseInto(v1Buf[:0], &v1Resp, &v1Enc)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = DecodeVBP1ResponseViewInto(v1Buf, &v1Dec); err != nil {
					b.Fatal(err)
				}
			}
			nsR := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			rps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsR, "ns/row")
			b.ReportMetric(rps, "rows/s")
			b.ReportMetric(float64(len(v1Buf))/float64(n), "B/row")
		})

		// Stateful VBP2 (CRC32C on, warm synchronized ring & anchor).
		encSess := NewVBP2Session(len(tc.cols))
		decSess := NewVBP2Session(len(tc.cols))
		var v2Enc, v2Dec VBP2Scratch
		v2Buf := make([]byte, 0, 8192)
		b.Run(tc.name+"/vbp2_enc_dec", func(b *testing.B) {
			var err error
			// Warm 2 batches (populate ring + anchor step).
			for range 2 {
				v2Buf, err = EncodeVBP2ResponseInto(v2Buf[:0], encSess, n, tc.cols, VBP2FlagCRC32C, &v2Enc)
				if err != nil {
					b.Fatal(err)
				}
				if _, _, _, err = DecodeVBP2ResponseViewInto(v2Buf, decSess, &v2Dec); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				v2Buf, err = EncodeVBP2ResponseInto(v2Buf[:0], encSess, n, tc.cols, VBP2FlagCRC32C, &v2Enc)
				if err != nil {
					b.Fatal(err)
				}
				if _, _, _, err = DecodeVBP2ResponseViewInto(v2Buf, decSess, &v2Dec); err != nil {
					b.Fatal(err)
				}
			}
			nsR := float64(b.Elapsed().Nanoseconds()) / float64(b.N*n)
			rps := float64(b.N*n) / b.Elapsed().Seconds()
			b.ReportMetric(nsR, "ns/row")
			b.ReportMetric(rps, "rows/s")
			b.ReportMetric(float64(len(v2Buf))/float64(n), "B/row")
		})
	}
}

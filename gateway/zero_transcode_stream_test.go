package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestVZT1ZeroUnsafeAudit(t *testing.T) {
	data, err := os.ReadFile("zero_transcode_stream.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"unsafe"`) {
		t.Fatal("sota_zero_transcode_stream.go must not import unsafe")
	}
}

func makeVZT1TestI64Bytes(vals []int64) []byte {
	out := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.LittleEndian.PutUint64(out[i*8:], uint64(v))
	}
	return out
}

func TestVZT1RoundTripAndPushdownBitmasks(t *testing.T) {
	const rows = 259 // non-multiple of 8 and 64 to exercise trailing-bit checks
	i64Vals := make([]int64, rows)
	for i := range rows {
		i64Vals[i] = int64(i*17 - 1000)
	}
	rawI64 := makeVZT1TestI64Bytes(i64Vals)
	rawStr := bytes.Repeat([]byte("acme"), rows)

	nullMask := make([]byte, (rows+7)/8)
	for i := 0; i < rows; i += 13 {
		nullMask[i>>3] |= 1 << uint(i&7)
	}

	selMask := make([]byte, (rows+7)/8)
	var wantSelected []uint32
	for i := 0; i < rows; i += 7 {
		selMask[i>>3] |= 1 << uint(i&7)
		wantSelected = append(wantSelected, uint32(i))
	}

	bloom := testVZT1Bloom(t)
	bwv1Bytes, err := storeio.EncodeBWV1Int64(nil, i64Vals)
	if err != nil {
		t.Fatal(err)
	}

	spec := VZT1ChunkSpec{
		RowCount: rows,
		ChunkSeq: 3,
		Flags:    VZT1FlagFinalChunk,
		SelMask:  selMask,
		Bloom:    bloom,

		BWV1: bwv1Bytes,
		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, SubKind: 1, Flags: VZT1ColFlagHasNullMask, NullMask: nullMask, Data: rawI64},
			{Encoding: VZT1EncRawBytes, Data: rawStr},
			{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagAllNull},
			{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagEmpty},
		},
	}

	frame, err := EncodeVZT1Into(nil, &spec)
	if err != nil {
		t.Fatalf("EncodeVZT1Into: %v", err)
	}
	if !IsVZT1(frame) {
		t.Fatal("expected IsVZT1 true")
	}

	var view VZT1FrameView
	rest, err := DecodeVZT1ViewInto(frame, VZT1Limits{}, &view)
	if err != nil {
		t.Fatalf("DecodeVZT1ViewInto: %v", err)
	}
	if len(rest) != 0 || view.Consumed != len(frame) {
		t.Fatalf("consumed=%d len=%d rest=%d", view.Consumed, len(frame), len(rest))
	}
	if view.Version != 1 || view.ColCount != 4 || view.RowCount != rows || view.KeepRows != uint32(len(wantSelected)) || view.ChunkSeq != 3 {
		t.Fatalf("unexpected header view: %+v", view)
	}
	if !view.IsFinalChunk() || view.ShouldSkipChunk() || view.IsCWPTPayload() {
		t.Fatalf("unexpected flags: %#x", view.Flags)
	}
	if !bytes.Equal(view.Bloom, bloom) || cap(view.Bloom) != len(bloom) {
		t.Fatalf("DBLM1 mismatch, len=%d cap=%d", len(view.Bloom), cap(view.Bloom))
	}
	var filter DistBloomFilter
	if err := DecodeDistBloomInto(view.Bloom, &filter); err != nil || filter.Seed() != 19 || !filter.ProbeInt64(42) {
		t.Fatalf("embedded filter did not round trip: %v", err)
	}

	var gotSelected []uint32
	view.ForEachSelected(func(r uint32) {
		if !view.IsSelected(r) {
			t.Fatalf("row %d yielded by ForEachSelected but IsSelected=false", r)
		}
		gotSelected = append(gotSelected, r)
	})
	if !slices.Equal(gotSelected, wantSelected) {
		t.Fatalf("selected rows mismatch: got=%v want=%v", gotSelected, wantSelected)
	}

	if !bytes.Equal(view.Cols[0].Data, rawI64) || !bytes.Equal(view.Cols[0].NullMask, nullMask) {
		t.Fatal("col 0 payload or nullMask mismatch")
	}
	if !view.Cols[0].IsNull(0) || view.Cols[0].IsNull(1) || !view.Cols[0].IsNull(13) {
		t.Fatal("col 0 IsNull mismatch")
	}
	if !bytes.Equal(view.Cols[1].Data, rawStr) {
		t.Fatal("col 1 payload mismatch")
	}
	if !view.Cols[2].IsNull(0) || !view.Cols[2].IsNull(rows-1) || len(view.Cols[2].Data) != 0 {
		t.Fatal("col 2 AllNull mismatch")
	}
	if len(view.Cols[3].Data) != 0 || view.Cols[3].Flags&VZT1ColFlagEmpty == 0 {
		t.Fatal("col 3 Empty mismatch")
	}

	bwv1Col, ok, err := view.OpenBWV1()
	if err != nil || !ok || bwv1Col.Count() != rows {
		t.Fatalf("OpenBWV1: ok=%v count=%d err=%v", ok, bwv1Col.Count(), err)
	}
	if got := bwv1Col.DecodeInt64At(17); got != i64Vals[17] {
		t.Fatalf("BWV1 decode mismatch at 17: got %d want %d", got, i64Vals[17])
	}

	// Zero-keep pushdown bitmask must mark ShouldSkipChunk() == true.
	zeroMask := make([]byte, (rows+7)/8)
	skipSpec := VZT1ChunkSpec{
		RowCount: rows,
		SelMask:  zeroMask,
		Cols:     []VZT1ColumnInput{{Encoding: VZT1EncRawI64, Data: rawI64}},
	}
	skipFrame, err := EncodeVZT1Into(nil, &skipSpec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeVZT1ViewInto(skipFrame, VZT1Limits{}, &view); err != nil {
		t.Fatal(err)
	}
	if !view.ShouldSkipChunk() || view.KeepRows != 0 {
		t.Fatalf("expected ShouldSkipChunk=true KeepRows=0, got skip=%v keep=%d", view.ShouldSkipChunk(), view.KeepRows)
	}
}

func TestVZT1ZeroRowEmptyAndMultiChunkStream(t *testing.T) {
	// Zero-row schema-only frame with SelMask.
	emptySpec := VZT1ChunkSpec{
		RowCount: 0,
		SelMask:  []byte{},
		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, Flags: VZT1ColFlagEmpty},
			{Encoding: VZT1EncRawBytes, Flags: VZT1ColFlagAllNull},
		},
	}
	var stream []byte
	var w VZT1StreamWriter
	var err error
	stream, err = w.WriteChunkInto(stream, &emptySpec)
	if err != nil {
		t.Fatalf("empty chunk: %v", err)
	}

	// Chunk 1: 128 rows.
	vals := make([]int64, 128)
	for i := range vals {
		vals[i] = int64(i)
	}
	c1 := VZT1ChunkSpec{
		RowCount: 128,
		Cols:     []VZT1ColumnInput{{Encoding: VZT1EncRawI64, Data: makeVZT1TestI64Bytes(vals)}},
	}
	stream, err = w.WriteChunkInto(stream, &c1)
	if err != nil {
		t.Fatalf("chunk 1: %v", err)
	}

	// Chunk 2: final chunk, 64 rows.
	c2 := VZT1ChunkSpec{
		RowCount: 64,
		Flags:    VZT1FlagFinalChunk,
		Cols:     []VZT1ColumnInput{{Encoding: VZT1EncRawI64, Data: makeVZT1TestI64Bytes(vals[:64])}},
	}
	stream, err = w.WriteChunkInto(stream, &c2)
	if err != nil {
		t.Fatalf("chunk 2: %v", err)
	}
	// Writing after FinalChunk must fail closed.
	if _, err := w.WriteChunkInto(stream, &c1); !errors.Is(err, ErrVZT1BadSequence) {
		t.Fatalf("expected ErrVZT1BadSequence after final chunk, got %v", err)
	}

	chunks, totRows, totKept, totBytes := w.Stats()
	if chunks != 3 || totRows != 192 || totKept != 192 || totBytes != uint64(len(stream)) {
		t.Fatalf("stats mismatch: chunks=%d rows=%d kept=%d bytes=%d len=%d", chunks, totRows, totKept, totBytes, len(stream))
	}

	var r VZT1StreamReader
	r.Reset(stream, VZT1Limits{})
	var view VZT1FrameView
	var seen []uint32
	for {
		ok, err := r.Next(&view)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if !ok {
			break
		}
		seen = append(seen, view.RowCount)
	}
	if !slices.Equal(seen, []uint32{0, 128, 64}) || len(r.Remaining()) != 0 {
		t.Fatalf("stream mismatch: seen=%v rem=%d", seen, len(r.Remaining()))
	}

	// Bad sequence number in chunk 0 must fail closed.
	badSeq := append([]byte(nil), stream...)
	binary.LittleEndian.PutUint32(badSeq[16:20], 9)
	binary.LittleEndian.PutUint32(badSeq[vzt1HeaderCRCOff:vzt1HeaderLen], crc32.Checksum(badSeq[:vzt1HeaderCRCOff], vzt1CRC32CTable))
	firstTotal := vzt1HeaderLen + int(binary.LittleEndian.Uint32(badSeq[20:24])) + int(binary.LittleEndian.Uint32(badSeq[24:28])) + vzt1TrailerLen
	binary.LittleEndian.PutUint32(badSeq[firstTotal-4:firstTotal], crc32.Checksum(badSeq[:firstTotal-4], vzt1CRC32CTable))
	r.Reset(badSeq, VZT1Limits{})
	if _, err := r.Next(&view); !errors.Is(err, ErrVZT1BadSequence) {
		t.Fatalf("expected ErrVZT1BadSequence, got %v", err)
	}
}

func TestVZT1CWPTBridgeParity(t *testing.T) {
	const n = 256
	tbl := openClusterCWPTTestTable(t, "vzt1_cwpt_bridge", n, clusterCWPTRichDocs(n))
	names := []string{"id", "ts", "tenant", "status", "uid", "ip", "url", "price"}
	paths := []string{"/id", "/ts", "/tenant", "/status", "/uid", "/ip", "/url", "/price"}
	pf, err := durable.NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rawWS durable.RawStreamScratch
	defer rawWS.Close()
	frame, rows, handled, err := shardservice.EncodeSQLReadCWPTInto(nil, names, tbl, pf, nil, nil, shardservice.MaxReplicatedSQLResultBytes, &rawWS)
	if err != nil || !handled || rows != n {
		t.Fatalf("EncodeSQLReadCWPTInto: rows=%d handled=%v err=%v", rows, handled, err)
	}
	// Unwrap the shardservice ReplicatedQueryResult envelope to obtain the raw CWPT bytes.
	var raw shardservice.RawColwireTarget
	direct := &shardservice.DirectSQLTarget{RawColwire: &raw}
	var ws shardservice.ResponseDecodeWorkspace
	state := validTestMemberState(t)
	rep := &shardservice.ReplicatedResponse{
		Kind:        shardservice.ReplicatedQueryResult,
		HasState:    true,
		ReadApplied: state.Applied,
		State:       state,
		Value:       frame,
	}
	if _, err := semanticReplyFromWireTarget(rep, 0, nil, &ws, direct); err != nil {
		t.Fatalf("semanticReplyFromWireTarget: %v", err)
	}
	if !raw.Populated || !raw.IsCWPT {
		t.Fatalf("expected CWPT populated, got populated=%v isCWPT=%v", raw.Populated, raw.IsCWPT)
	}
	cwptFrame := raw.Buf

	selMask := make([]byte, (n+7)/8)
	for i := 0; i < n; i += 2 {
		selMask[i>>3] |= 1 << uint(i&7)
	}
	vztFrame, err := EncodeCWPTAsVZT1Into(nil, cwptFrame, len(names), uint32(n), 0, selMask, nil, nil, true)
	if err != nil {
		t.Fatalf("EncodeCWPTAsVZT1Into: %v", err)
	}
	var view VZT1FrameView
	if _, err := DecodeVZT1ViewInto(vztFrame, VZT1Limits{}, &view); err != nil {
		t.Fatalf("DecodeVZT1ViewInto: %v", err)
	}
	if !view.IsCWPTPayload() || view.KeepRows != n/2 || !view.IsFinalChunk() {
		t.Fatalf("unexpected CWPT VZT1 view: %+v", view)
	}
	lim := colwire.DecodeLimits{Columns: len(names), Rows: n, Cells: n * len(names), Bytes: len(cwptFrame)}
	gotRows, err := view.ScanCWPTColumn(0, lim)
	if err != nil || gotRows != n {
		t.Fatalf("ScanCWPTColumn: gotRows=%d err=%v", gotRows, err)
	}
}

func TestVZT1FailClosedCorruptAndOverflow(t *testing.T) {
	vals := make([]int64, 10)
	for i := range vals {
		vals[i] = int64(i + 1)
	}
	selMask := []byte{0x05, 0x01} // 3 rows selected out of 10
	spec := VZT1ChunkSpec{
		RowCount: 10,
		SelMask:  selMask,
		Cols:     []VZT1ColumnInput{{Encoding: VZT1EncRawI64, Data: makeVZT1TestI64Bytes(vals)}},
	}
	good, err := EncodeVZT1Into(nil, &spec)
	if err != nil {
		t.Fatal(err)
	}
	var view VZT1FrameView

	// Truncation at every byte boundary.
	for cut := 0; cut < len(good); cut++ {
		if _, err := DecodeVZT1ViewInto(good[:cut], VZT1Limits{}, &view); err == nil {
			t.Fatalf("truncated at %d should fail", cut)
		}
	}

	// Single-bit flip at every byte offset must fail CRC32C or header check.
	mut := make([]byte, len(good))
	for i := range good {
		copy(mut, good)
		mut[i] ^= 0x01
		if _, err := DecodeVZT1ViewInto(mut, VZT1Limits{}, &view); err == nil {
			t.Fatalf("bit flip at byte %d should fail", i)
		}
	}

	// Bad magic, bad version, bad flags.
	bad := append([]byte(nil), good...)
	bad[0] = 'X'
	if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadMagic) {
		t.Fatalf("bad magic got %v", err)
	}
	bad = append([]byte(nil), good...)
	bad[4] = 99
	if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadVersion) {
		t.Fatalf("bad version got %v", err)
	}
	bad = append([]byte(nil), good...)
	bad[5] |= 0x80
	if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadFlags) {
		t.Fatalf("bad flags got %v", err)
	}

	// Re-signed overflow metaLen / payloadLen must fail closed.
	resign := func(b []byte) []byte {
		binary.LittleEndian.PutUint32(b[vzt1HeaderCRCOff:vzt1HeaderLen], crc32.Checksum(b[:vzt1HeaderCRCOff], vzt1CRC32CTable))
		binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], vzt1CRC32CTable))
		return b
	}
	bad = resign(append([]byte(nil), good...))
	binary.LittleEndian.PutUint32(bad[20:24], math.MaxUint32)
	binary.LittleEndian.PutUint32(bad[24:28], math.MaxUint32)
	resign(bad)
	if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1LimitExceeded) {
		t.Fatalf("overflow lengths got %v, want ErrVZT1LimitExceeded", err)
	}

	// Re-signed bad KeepRows mismatching SelMask popcount.
	bad = append([]byte(nil), good...)
	binary.LittleEndian.PutUint32(bad[12:16], 9)
	resign(bad)
	if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadPushdown) {
		t.Fatalf("bad keepRows got %v, want ErrVZT1BadPushdown", err)
	}

	// Encode rejects trailing non-zero high bits in SelMask.
	badMask := []byte{0x05, 0x81}
	badSpec := spec
	badSpec.SelMask = badMask
	if _, err := EncodeVZT1Into(nil, &badSpec); !errors.Is(err, ErrVZT1BadPushdown) {
		t.Fatalf("trailing mask bits got %v, want ErrVZT1BadPushdown", err)
	}

	// Limit checks.
	if _, err := DecodeVZT1ViewInto(good, VZT1Limits{MaxRows: 5}, &view); !errors.Is(err, ErrVZT1LimitExceeded) {
		t.Fatalf("MaxRows got %v", err)
	}
	if _, err := DecodeVZT1ViewInto(good, VZT1Limits{MaxFrameBytes: len(good) - 1}, &view); !errors.Is(err, ErrVZT1LimitExceeded) {
		t.Fatalf("MaxFrameBytes got %v", err)
	}
}

func TestVZT1ZeroAllocWarm(t *testing.T) {
	const rows = 4096
	i64 := makeVZT1TestI64Bytes(make([]int64, rows))
	rawStr := bytes.Repeat([]byte("vibedb01"), rows)
	selMask := make([]byte, (rows+7)/8)
	for i := 0; i < rows; i += 4 {
		selMask[i>>3] |= 1 << uint(i&7)
	}
	bloom := testVZT1Bloom(t)
	spec := VZT1ChunkSpec{
		RowCount: rows,
		SelMask:  selMask,
		Bloom:    bloom,

		Cols: []VZT1ColumnInput{
			{Encoding: VZT1EncRawI64, Data: i64},
			{Encoding: VZT1EncRawBytes, Data: rawStr},
		},
	}
	buf := make([]byte, 0, len(i64)+len(rawStr)+4096)
	var err error
	buf, err = EncodeVZT1Into(buf[:0], &spec)
	if err != nil {
		t.Fatal(err)
	}
	var view VZT1FrameView
	view.Cols = make([]VZT1ColumnView, 0, 8)
	if _, err := DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); err != nil {
		t.Fatal(err)
	}

	encAllocs := testing.AllocsPerRun(200, func() {
		var e error
		buf, e = EncodeVZT1Into(buf[:0], &spec)
		if e != nil {
			t.Fatal(e)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("EncodeVZT1Into allocated %.2f allocs/run, want 0.00", encAllocs)
	}

	decAllocs := testing.AllocsPerRun(200, func() {
		if _, e := DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); e != nil {
			t.Fatal(e)
		}
	})
	if decAllocs != 0 {
		t.Fatalf("DecodeVZT1ViewInto allocated %.2f allocs/run, want 0.00", decAllocs)
	}

	// Stream reader zero-alloc check.
	var r VZT1StreamReader
	srAllocs := testing.AllocsPerRun(200, func() {
		r.Reset(buf, VZT1Limits{})
		ok, e := r.Next(&view)
		if e != nil || !ok {
			t.Fatalf("Next: ok=%v err=%v", ok, e)
		}
	})
	if srAllocs != 0 {
		t.Fatalf("VZT1StreamReader.Next allocated %.2f allocs/run, want 0.00", srAllocs)
	}
}

var vzt1BenchSink int

func BenchmarkVZT1TunnelVsRowMaterialize(b *testing.B) {
	const rows = 65536
	const numCols = 8
	cols := make([][]int64, numCols)
	inputs := make([]VZT1ColumnInput, numCols)
	totalRawBytes := 0
	for c := range numCols {
		col := make([]int64, rows)
		for i := range rows {
			col[i] = int64(i*(c+3) + 100000)
		}
		cols[c] = col
		raw := makeVZT1TestI64Bytes(col)
		inputs[c] = VZT1ColumnInput{Encoding: VZT1EncRawI64, Data: raw}
		totalRawBytes += len(raw)
	}
	selMask := make([]byte, (rows+7)/8)
	for i := range selMask {
		selMask[i] = 0xFF
	}
	spec := VZT1ChunkSpec{
		RowCount: rows,
		SelMask:  selMask,
		Cols:     inputs,
	}
	buf := make([]byte, 0, totalRawBytes+4096)
	var err error
	buf, err = EncodeVZT1Into(buf[:0], &spec)
	if err != nil {
		b.Fatal(err)
	}
	var view VZT1FrameView
	view.Cols = make([]VZT1ColumnView, 0, numCols)

	report := func(b *testing.B, wireBytes int) {
		el := b.Elapsed().Seconds()
		totOps := float64(b.N)
		totRows := totOps * float64(rows)
		b.ReportMetric(el*1e9/totRows, "ns/row")
		b.ReportMetric(float64(wireBytes)/float64(rows), "B/row")
		b.ReportMetric((totOps*float64(wireBytes))/el/(1<<30), "GB/s")
	}

	b.Run("VZT1_EncodeInto_65536x8", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ResetTimer()
		for range b.N {
			buf, err = EncodeVZT1Into(buf[:0], &spec)
			if err != nil {
				b.Fatal(err)
			}
			vzt1BenchSink = len(buf)
		}
		report(b, len(buf))
	})

	b.Run("VZT1_DecodeViewInto_65536x8", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ResetTimer()
		for range b.N {
			if _, err = DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); err != nil {
				b.Fatal(err)
			}
			vzt1BenchSink = len(view.Cols[0].Data)
		}
		report(b, len(buf))
	})

	b.Run("VZT1_EncodeDecode_65536x8", func(b *testing.B) {
		b.SetBytes(int64(len(buf)))
		b.ResetTimer()
		for range b.N {
			buf, err = EncodeVZT1Into(buf[:0], &spec)
			if err != nil {
				b.Fatal(err)
			}
			if _, err = DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); err != nil {
				b.Fatal(err)
			}
			vzt1BenchSink = len(view.Cols)
		}
		report(b, len(buf))
	})

	b.Run("VZT1_PushdownSkipZeroKeep_65536x8", func(b *testing.B) {
		zeroMask := make([]byte, (rows+7)/8)
		skipSpec := spec
		skipSpec.SelMask = zeroMask
		skipBuf, e := EncodeVZT1Into(nil, &skipSpec)
		if e != nil {
			b.Fatal(e)
		}
		b.SetBytes(int64(len(skipBuf)))
		b.ResetTimer()
		for range b.N {
			if _, err = DecodeVZT1ViewInto(skipBuf, VZT1Limits{}, &view); err != nil {
				b.Fatal(err)
			}
			if !view.ShouldSkipChunk() {
				b.Fatal("expected skip")
			}
			vzt1BenchSink = int(view.KeepRows)
		}
		report(b, len(skipBuf))
	})

	b.Run("RowByRow_JSONMaterialize_65536x8", func(b *testing.B) {
		var rowBuf []byte
		b.ResetTimer()
		for range b.N {
			rowBuf = rowBuf[:0]
			for r := range rows {
				rowBuf = append(rowBuf, '{')
				for c := range numCols {
					if c > 0 {
						rowBuf = append(rowBuf, ',')
					}
					rowBuf = append(rowBuf, '"', 'c', byte('0'+c), '"', ':')
					rowBuf = strconv.AppendInt(rowBuf, cols[c][r], 10)
				}
				rowBuf = append(rowBuf, '}', '\n')
			}
			vzt1BenchSink = len(rowBuf)
		}
		b.SetBytes(int64(len(rowBuf)))
		report(b, len(rowBuf))
	})
}

func testVZT1Bloom(t *testing.T) []byte {
	t.Helper()
	filter := NewDistBloomFilter(32, 19)
	filter.InsertInt64(42)
	wire, err := filter.EncodeInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func TestVZT1BloomValidation(t *testing.T) {
	wire := testVZT1Bloom(t)
	frame, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{Bloom: wire})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(frame[vzt1HeaderLen:len(frame)-vzt1TrailerLen], wire) {
		t.Fatal("embedded frame differs from standalone DBLM1")
	}
	for _, offset := range []int{0, 5, 6, 8, 12, 16, 20, distBloomHeaderBytes} {
		bad := bytes.Clone(frame)
		bad[vzt1HeaderLen+offset] ^= 0x80
		end := len(bad) - vzt1TrailerLen
		binary.LittleEndian.PutUint32(bad[end:], crc32.Checksum(bad[:end], vzt1CRC32CTable))
		var view VZT1FrameView
		if _, err := DecodeVZT1ViewInto(bad, VZT1Limits{}, &view); !errors.Is(err, ErrVZT1BadPushdown) {
			t.Fatalf("corrupt DBLM1 byte %d with valid outer CRC: %v", offset, err)
		}
		if _, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{Bloom: bad[vzt1HeaderLen:end]}); !errors.Is(err, ErrVZT1BadPushdown) {
			t.Fatalf("encoded corrupt DBLM1 byte %d: %v", offset, err)
		}
	}
	for _, bad := range [][]byte{wire[:5], wire[:len(wire)-1], append(bytes.Clone(wire), 0)} {
		if _, err := EncodeVZT1Into(nil, &VZT1ChunkSpec{Bloom: bad}); !errors.Is(err, ErrVZT1BadPushdown) {
			t.Fatalf("accepted DBLM1 length %d: %v", len(bad), err)
		}
	}
	filter := NewDistBloomFilter(32, 1)
	for _, full := range []bool{false, true} {
		if full {
			filter.MarkFull()
		}
		header, err := filter.EncodeInto(nil)
		if err != nil || len(header) != distBloomHeaderBytes || len(header) != filter.WireSize() {
			t.Fatalf("header-only filter: %d bytes, %v", len(header), err)
		}
		spec := VZT1ChunkSpec{Bloom: header, Cols: []VZT1ColumnInput{{Encoding: VZT1EncRawI64}}}
		buf, err := EncodeVZT1Into(nil, &spec)
		if err != nil {
			t.Fatal(err)
		}
		var view VZT1FrameView
		if _, err := DecodeVZT1ViewInto(buf, VZT1Limits{}, &view); err != nil || !bytes.Equal(view.Bloom, header) {
			t.Fatalf("header-only filter full=%v: %v", full, err)
		}
	}
}

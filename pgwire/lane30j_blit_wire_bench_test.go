package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"testing"
)

func (w *writer) commandCompleteBytes(tag []byte) {
	w.begin(msgCommandComplete)
	if w.err == nil {
		n := len(w.out)
		w.out = slices.Grow(w.out, len(tag)+1)[:n+len(tag)+1]
		copy(w.out[n:], tag)
		w.out[n+len(tag)] = 0
	}
	w.end()
}

func TestLane30JBlitEdgeLengthsParity(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 1000}
	for _, n := range lengths {
		raw32 := make([]byte, n*4)
		raw64 := make([]byte, n*8)
		for i := range n {
			binary.LittleEndian.PutUint32(raw32[i*4:], uint32(0x12345678+i*0x01030507))
			binary.LittleEndian.PutUint64(raw64[i*8:], uint64(0x0102030405060708)+uint64(i)*0x111317191b1d1f23)
		}

		gotSwap32, err := BlitSwapInt32LEToBEInto(nil, raw32, n)
		if err != nil {
			t.Fatalf("swap32 n=%d: %v", n, err)
		}
		for i := range n {
			want := binary.BigEndian.AppendUint32(nil, binary.LittleEndian.Uint32(raw32[i*4:]))
			if !bytes.Equal(gotSwap32[i*4:i*4+4], want) {
				t.Fatalf("swap32 n=%d i=%d: got %x want %x", n, i, gotSwap32[i*4:i*4+4], want)
			}
		}

		gotSwap64, err := BlitSwapInt64LEToBEInto(nil, raw64, n)
		if err != nil {
			t.Fatalf("swap64 n=%d: %v", n, err)
		}
		for i := range n {
			want := binary.BigEndian.AppendUint64(nil, binary.LittleEndian.Uint64(raw64[i*8:]))
			if !bytes.Equal(gotSwap64[i*8:i*8+8], want) {
				t.Fatalf("swap64 n=%d i=%d: got %x want %x", n, i, gotSwap64[i*8:i*8+8], want)
			}
		}

		gotFrame32, err := BlitFrameInt32LEInto(nil, raw32, n)
		if err != nil {
			t.Fatalf("frame32 n=%d: %v", n, err)
		}
		for i := range n {
			var want [8]byte
			binary.BigEndian.PutUint32(want[0:4], 4)
			binary.BigEndian.PutUint32(want[4:8], binary.LittleEndian.Uint32(raw32[i*4:]))
			if !bytes.Equal(gotFrame32[i*8:i*8+8], want[:]) {
				t.Fatalf("frame32 n=%d i=%d: got %x want %x", n, i, gotFrame32[i*8:i*8+8], want[:])
			}
		}

		gotFrame64, err := BlitFrameInt64LEInto(nil, raw64, n)
		if err != nil {
			t.Fatalf("frame64 n=%d: %v", n, err)
		}
		for i := range n {
			var want [12]byte
			binary.BigEndian.PutUint32(want[0:4], 8)
			binary.BigEndian.PutUint64(want[4:12], binary.LittleEndian.Uint64(raw64[i*8:]))
			if !bytes.Equal(gotFrame64[i*12:i*12+12], want[:]) {
				t.Fatalf("frame64 n=%d i=%d: got %x want %x", n, i, gotFrame64[i*12:i*12+12], want[:])
			}
		}

		// Single-column DataRow fast paths.
		if n > 0 {
			out32, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitInt32, Raw: raw32}}, n)
			if err != nil {
				t.Fatalf("single32 n=%d: %v", n, err)
			}
			if len(out32) != n*15 {
				t.Fatalf("single32 len=%d want %d", len(out32), n*15)
			}
			for i := range n {
				row := out32[i*15 : i*15+15]
				if row[0] != msgDataRow ||
					binary.BigEndian.Uint32(row[1:5]) != 14 ||
					binary.BigEndian.Uint16(row[5:7]) != 1 ||
					binary.BigEndian.Uint32(row[7:11]) != 4 ||
					binary.BigEndian.Uint32(row[11:15]) != binary.LittleEndian.Uint32(raw32[i*4:]) {
					t.Fatalf("single32 n=%d i=%d bad row %x", n, i, row)
				}
			}

			out64, err := BlitBinaryDataRowsInto(nil, []BlitColumn{{Kind: BlitInt64, Raw: raw64}}, n)
			if err != nil {
				t.Fatalf("single64 n=%d: %v", n, err)
			}
			if len(out64) != n*19 {
				t.Fatalf("single64 len=%d want %d", len(out64), n*19)
			}
			for i := range n {
				row := out64[i*19 : i*19+19]
				if row[0] != msgDataRow ||
					binary.BigEndian.Uint32(row[1:5]) != 18 ||
					binary.BigEndian.Uint16(row[5:7]) != 1 ||
					binary.BigEndian.Uint32(row[7:11]) != 8 ||
					binary.BigEndian.Uint64(row[11:19]) != binary.LittleEndian.Uint64(raw64[i*8:]) {
					t.Fatalf("single64 n=%d i=%d bad row %x", n, i, row)
				}
			}
		}
	}
}

func TestLane30JWriterCommandCompleteZeroAlloc(t *testing.T) {
	w := newWriter(io.Discard, 4096)
	tag := []byte("UPDATE 42")
	w.commandCompleteBytes(tag)
	w.commandCompleteCount("SELECT ", 12345)
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	w.reset(&buf)
	w.commandCompleteBytes(tag)
	w.commandCompleteCount("SELECT ", 12345)
	if err := w.flush(); err != nil {
		t.Fatal(err)
	}
	want := []byte{
		msgCommandComplete, 0, 0, 0, 14, 'U', 'P', 'D', 'A', 'T', 'E', ' ', '4', '2', 0,
		msgCommandComplete, 0, 0, 0, 17, 'S', 'E', 'L', 'E', 'C', 'T', ' ', '1', '2', '3', '4', '5', 0,
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("writer bytes = %x, want %x", buf.Bytes(), want)
	}

	w.reset(io.Discard)
	allocs := testing.AllocsPerRun(100, func() {
		w.commandCompleteBytes(tag)
		w.commandCompleteCount("SELECT ", 12345)
		if err := w.flush(); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("writer commandComplete allocs = %.2f, want 0", allocs)
	}
}

func TestLane30JBindZeroCopyRejectsBadFormatCodes(t *testing.T) {
	var view pgBindView
	for _, code := range []uint16{2, 3, 0x8000, 0xffff} {
		body := bindMsg("", "s1", []int16{int16(code)}, [][]byte{[]byte("1")}, nil)
		if parseBindZeroCopy(body, &view) {
			t.Fatalf("expected param format code %#x to be rejected", code)
		}
		body = bindMsg("", "s1", nil, [][]byte{[]byte("1")}, []int16{int16(code)})
		if parseBindZeroCopy(body, &view) {
			t.Fatalf("expected result format code %#x to be rejected", code)
		}
	}
}

func TestLane30JWriteBinaryWritesCoalesced(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	s := &session{conn: c1}
	s.fusedFlusher.dmlAffected[0] = 3
	s.fusedFlusher.dmlAffected[1] = 1
	s.fusedFlusher.dmlAffected[2] = 0
	s.fusedFlusher.dmlAffected[3] = 7

	readDone := make(chan []byte, 1)
	go func() {
		buf := make([]byte, 4*binReplyHdrLen)
		_, _ = io.ReadFull(c2, buf)
		readDone <- buf
	}()

	if !s.writeBinaryWrites(4) {
		t.Fatal("writeBinaryWrites returned false")
	}
	got := <-readDone
	wantAffected := []uint32{3, 1, 0, 7}
	for i, aff := range wantAffected {
		rec := got[i*binReplyHdrLen : (i+1)*binReplyHdrLen]
		if rec[0] != binStatusOK || binary.BigEndian.Uint32(rec[1:5]) != aff || binary.BigEndian.Uint32(rec[5:9]) != 0 {
			t.Fatalf("reply[%d] = %x, want status=0 aff=%d", i, rec, aff)
		}
	}
}

func BenchmarkLane30JHotPaths(b *testing.B) {
	const n = 1000
	_, rawCols := buildBlitTestDataset(n, false)
	dst := make([]byte, 0, 256<<10)

	b.Run("single_col_int32_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 15))
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = BlitBinaryDataRowsInto(dst[:0], rawCols[0:1], n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("single_col_int64_1000", func(b *testing.B) {
		b.SetBytes(int64(n * 19))
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = BlitBinaryDataRowsInto(dst[:0], rawCols[1:2], n)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

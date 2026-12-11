package exchange

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func TestBlockRoundTripBorrowedDecodeAndReuse(t *testing.T) {
	storage := make([]byte, 0, 256)
	var builder BlockBuilder
	if err := builder.Reset(storage, 3, 4, 256); err != nil {
		t.Fatal(err)
	}
	rows := [][]Cell{
		{{Bytes: []byte(`"a"`)}, {Null: true}, {Bytes: []byte(`1`)}},
		{{Bytes: []byte(`"b"`)}, {Bytes: []byte(`true`)}, {Bytes: []byte(`1.0`)}},
	}
	for i := range rows {
		if err := builder.AppendRow(rows[i]); err != nil {
			t.Fatalf("AppendRow %d: %v", i, err)
		}
	}
	encoded, count := builder.Bytes()
	if count != 2 || len(encoded) > cap(storage) {
		t.Fatalf("block rows/size = %d/%d cap %d", count, len(encoded), cap(storage))
	}
	block, err := OpenBlock(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if block.Columns() != 3 || block.Rows() != 2 {
		t.Fatalf("block shape = %dx%d", block.Rows(), block.Columns())
	}
	decoded := make([]Cell, 3)
	for i := range rows {
		if !block.NextInto(decoded) {
			t.Fatalf("NextInto row %d = false", i)
		}
		for column := range decoded {
			if decoded[column].Null != rows[i][column].Null ||
				!bytes.Equal(decoded[column].Bytes, rows[i][column].Bytes) {
				t.Fatalf("row %d column %d = %+v, want %+v", i, column, decoded[column], rows[i][column])
			}
		}
	}
	if block.NextInto(decoded) {
		t.Fatal("NextInto returned a row after EOF")
	}

	// Decoded payloads borrow the block rather than allocating per cell.
	block, err = OpenBlock(encoded)
	if err != nil || !block.NextInto(decoded) {
		t.Fatalf("reopen = %v", err)
	}
	if block.Compressed() {
		t.Fatal("expected tiny block to remain uncompressed")
	}
	idx := bytes.IndexByte(encoded[blockHeader:], 'a')
	if idx < 0 {
		t.Fatal("could not locate cell payload byte in encoded block")
	}
	encoded[blockHeader+idx] = 'z'
	if got := string(decoded[0].Bytes); got != `"z"` {
		t.Fatalf("decoded bytes = %q, want borrowed mutation", got)
	}

	previous := encoded
	if err := builder.Reset(previous, 1, 1, 256); err != nil {
		t.Fatal(err)
	}
	if next, _ := builder.Bytes(); cap(next) != cap(previous) {
		t.Fatalf("Reset capacity = %d, want reused %d", cap(next), cap(previous))
	}
}

func TestBlockBuilderLimitsAreAtomic(t *testing.T) {
	var builder BlockBuilder
	if err := builder.Reset(nil, 2, 1, 24); err != nil {
		t.Fatal(err)
	}
	before, rows := builder.Bytes()
	before = bytes.Clone(before)
	if err := builder.AppendRow([]Cell{{Bytes: []byte("1234")}, {Bytes: []byte("5678")}}); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("oversized AppendRow = %v, want ErrBlockLimit", err)
	}
	after, afterRows := builder.Bytes()
	if rows != afterRows || !bytes.Equal(before, after) {
		t.Fatalf("refused row changed block: rows %d -> %d, %x -> %x", rows, afterRows, before, after)
	}
	if err := builder.AppendRow([]Cell{{Null: true, Bytes: []byte("x")}, {Null: true}}); !errors.Is(err, ErrBlockShape) {
		t.Fatalf("noncanonical null = %v, want ErrBlockShape", err)
	}
	if err := builder.AppendRow([]Cell{{Null: true}, {Null: true}}); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Null: true}, {Null: true}}); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("row overflow = %v, want ErrBlockLimit", err)
	}
}

func TestPartitionedBlocksFlushAndReuse(t *testing.T) {
	blocks, err := NewPartitionedBlocks(4, 1, 2, 64, 4*64)
	if err != nil {
		t.Fatal(err)
	}
	if blocks.Partitions() != 4 || blocks.ReservedBytes() != 256 {
		t.Fatalf("partition reservation = %d/%d", blocks.Partitions(), blocks.ReservedBytes())
	}
	row := []Cell{{Bytes: []byte("payload")}}
	for i := 0; i < 2; i++ {
		flush, err := blocks.Append(2, row)
		if err != nil || flush {
			t.Fatalf("Append %d = flush %v, err %v", i, flush, err)
		}
	}
	if flush, err := blocks.Append(2, row); err != nil || !flush {
		t.Fatalf("full Append = flush %v, err %v", flush, err)
	}
	data, rows, err := blocks.Block(2)
	if err != nil || rows != 2 {
		t.Fatalf("Block = %d rows, %v", rows, err)
	}
	capacity := cap(data)
	if err := blocks.ResetPartition(2); err != nil {
		t.Fatal(err)
	}
	if flush, err := blocks.Append(2, row); err != nil || flush {
		t.Fatalf("post-reset Append = flush %v, err %v", flush, err)
	}
	data, rows, err = blocks.Block(2)
	if err != nil || rows != 1 || cap(data) != capacity {
		t.Fatalf("reused Block = rows %d cap %d, err %v; want cap %d", rows, cap(data), err, capacity)
	}
	if _, _, err := blocks.Block(4); !errors.Is(err, ErrPartitions) {
		t.Fatalf("bad partition Block = %v", err)
	}
	if _, err := NewPartitionedBlocks(4, 1, 2, 64, 255); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("under-reserved blocks = %v", err)
	}
}

func TestOpenBlockRejectsMalformedData(t *testing.T) {
	valid := func() []byte {
		var builder BlockBuilder
		if err := builder.Reset(nil, 1, 1, 64); err != nil {
			t.Fatal(err)
		}
		if err := builder.AppendRow([]Cell{{Bytes: []byte("x")}}); err != nil {
			t.Fatal(err)
		}
		data, _ := builder.Bytes()
		return bytes.Clone(data)
	}()
	tests := []struct {
		name string
		edit func([]byte) []byte
		want error
	}{
		{"short", func(data []byte) []byte { return data[:blockHeader-1] }, ErrBlockData},
		{"magic", func(data []byte) []byte { data[0] ^= 1; return data }, ErrBlockData},
		{"zero_columns", func(data []byte) []byte { binary.BigEndian.PutUint32(data[4:], 0); return data }, ErrBlockLimit},
		{"truncated_value", func(data []byte) []byte { return data[:len(data)-1] }, ErrBlockData},
		{"bad_kind", func(data []byte) []byte { data[blockHeader] = 2; return data }, ErrBlockData},
		{"trailing", func(data []byte) []byte { return append(data, 0) }, ErrBlockData},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := test.edit(bytes.Clone(valid))
			if _, err := OpenBlock(data); !errors.Is(err, test.want) {
				t.Fatalf("OpenBlock = %v, want %v", err, test.want)
			}
		})
	}
}

func TestBlockWarmPathAllocations(t *testing.T) {
	storage := make([]byte, 0, 256)
	row := []Cell{{Bytes: []byte(`"abc"`)}, {Bytes: []byte(`123`)}, {Null: true}}
	decoded := make([]Cell, len(row))
	var builder BlockBuilder
	allocs := testing.AllocsPerRun(1000, func() {
		if err := builder.Reset(storage, 3, 2, 256); err != nil {
			panic(err)
		}
		if err := builder.AppendRow(row); err != nil {
			panic(err)
		}
		data, _ := builder.Bytes()
		block, err := OpenBlock(data)
		if err != nil || !block.NextInto(decoded) {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm block build/open/decode allocated %.2f times", allocs)
	}
}

func FuzzOpenBlock(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("VBXB"))
	var builder BlockBuilder
	if err := builder.Reset(nil, 1, 1, 64); err != nil {
		f.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Bytes: []byte(`{"x":1}`)}}); err != nil {
		f.Fatal(err)
	}
	valid, _ := builder.Bytes()
	f.Add(bytes.Clone(valid))
	f.Fuzz(func(t *testing.T, data []byte) {
		block, err := OpenBlock(data)
		if err != nil {
			return
		}
		row := make([]Cell, block.Columns())
		for block.NextInto(row) {
		}
	})
}

func BenchmarkBlockBuildOpenDecode(b *testing.B) {
	storage := make([]byte, 0, MaxBatchBytes)
	row := []Cell{
		{Bytes: []byte(`"tenant-00000001"`)},
		{Bytes: []byte(`123456789`)},
		{Bytes: []byte(`{"active":true,"class":"hot"}`)},
	}
	decoded := make([]Cell, len(row))
	var builder BlockBuilder
	b.ReportAllocs()
	b.SetBytes(int64(len(row[0].Bytes) + len(row[1].Bytes) + len(row[2].Bytes)))
	b.ResetTimer()
	for range b.N {
		if err := builder.Reset(storage, uint32(len(row)), 1, MaxBatchBytes); err != nil {
			b.Fatal(err)
		}
		if err := builder.AppendRow(row); err != nil {
			b.Fatal(err)
		}
		data, _ := builder.Bytes()
		block, err := OpenBlock(data)
		if err != nil || !block.NextInto(decoded) {
			b.Fatal(err)
		}
	}
}

func TestBlockColumnarLZ4CompressionAndRoundTrip(t *testing.T) {
	const numRows = 256
	const numCols = 6
	longVal := bytes.Repeat([]byte("abcdefghij"), 20)     // 200B -> 2-byte uvarint
	veryLongVal := bytes.Repeat([]byte("01234567"), 2200) // 17600B -> 3-byte uvarint

	rows := make([][]Cell, numRows)
	var rawLegacySize int = 12 // baseline 12-byte row-major header
	for r := range numRows {
		row := make([]Cell, numCols)
		row[0] = Cell{Bytes: []byte(fmt.Sprintf(`"tenant-%08d"`, r%8))}
		row[1] = Cell{Bytes: []byte(fmt.Sprintf(`%d`, 100000+r))}
		if r%3 == 0 {
			row[2] = Cell{Null: true}
		} else {
			row[2] = Cell{Bytes: []byte(`{"active":true,"tier":"hot","region":"us-east-1"}`)}
		}
		switch {
		case r == 0:
			row[3] = Cell{Bytes: []byte{}} // non-null empty
		case r == 1:
			row[3] = Cell{Bytes: longVal}
		case r == 2:
			row[3] = Cell{Bytes: veryLongVal}
		case r%5 == 0:
			row[3] = Cell{Null: true}
		default:
			row[3] = Cell{Bytes: []byte(`"status-ok"`)}
		}
		row[4] = Cell{Null: r%2 == 0}
		if !row[4].Null {
			row[4].Bytes = []byte(`true`)
		}
		row[5] = Cell{Bytes: []byte(`42.5`)}
		rows[r] = row
		for _, c := range row {
			if c.Null {
				rawLegacySize += 1
			} else {
				rawLegacySize += 5 + len(c.Bytes)
			}
		}
	}

	var builder BlockBuilder
	if err := builder.Reset(nil, numCols, numRows, MaxBatchBytes); err != nil {
		t.Fatal(err)
	}
	for r := range rows {
		if err := builder.AppendRow(rows[r]); err != nil {
			t.Fatalf("AppendRow %d: %v", r, err)
		}
	}
	encoded, count := builder.Bytes()
	if count != numRows {
		t.Fatalf("count = %d, want %d", count, numRows)
	}
	if len(encoded) >= rawLegacySize/2 {
		t.Fatalf("expected strong compression: encoded=%dB, legacy=%dB", len(encoded), rawLegacySize)
	}

	// Verify both OpenBlock and reusable BlockDecoder produce identical rows.
	var dec BlockDecoder
	for _, useDecoder := range []bool{false, true} {
		var (
			block Block
			err   error
		)
		if useDecoder {
			block, err = dec.Open(encoded)
		} else {
			block, err = OpenBlock(encoded)
		}
		if err != nil {
			t.Fatalf("open(useDecoder=%v): %v", useDecoder, err)
		}
		if !block.Compressed() {
			t.Fatalf("expected LZ4-compressed block (useDecoder=%v)", useDecoder)
		}
		if block.Columns() != numCols || block.Rows() != numRows {
			t.Fatalf("shape = %dx%d, want %dx%d", block.Rows(), block.Columns(), numRows, numCols)
		}
		decoded := make([]Cell, numCols)
		for r := range numRows {
			if !block.NextInto(decoded) {
				t.Fatalf("NextInto row %d = false (useDecoder=%v)", r, useDecoder)
			}
			for c := range numCols {
				if decoded[c].Null != rows[r][c].Null || !bytes.Equal(decoded[c].Bytes, rows[r][c].Bytes) {
					t.Fatalf("useDecoder=%v row %d col %d = %+v, want %+v", useDecoder, r, c, decoded[c], rows[r][c])
				}
			}
		}
		if block.NextInto(decoded) {
			t.Fatalf("NextInto returned row after EOF (useDecoder=%v)", useDecoder)
		}
	}
}

func TestBlockBitsetBoundaries(t *testing.T) {
	rowCounts := []int{0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65}
	var builder BlockBuilder
	var dec BlockDecoder
	for _, nRows := range rowCounts {
		for _, pattern := range []string{"all_null", "all_present", "alternating", "edges"} {
			if err := builder.Reset(nil, 4, 128, 64<<10); err != nil {
				t.Fatal(err)
			}
			want := make([][]Cell, nRows)
			for r := range nRows {
				row := make([]Cell, 4)
				for c := range 4 {
					var isNull bool
					switch pattern {
					case "all_null":
						isNull = true
					case "all_present":
						isNull = false
					case "alternating":
						isNull = (r+c)%2 == 0
					case "edges":
						isNull = r != 0 && r != nRows-1
					}
					if isNull {
						row[c] = Cell{Null: true}
					} else {
						row[c] = Cell{Bytes: []byte(fmt.Sprintf("r%dc%d", r, c))}
					}
				}
				want[r] = row
				if err := builder.AppendRow(row); err != nil {
					t.Fatalf("nRows=%d pattern=%s r=%d: %v", nRows, pattern, r, err)
				}
			}
			encoded, gotRows := builder.Bytes()
			if int(gotRows) != nRows {
				t.Fatalf("nRows=%d pattern=%s: gotRows=%d", nRows, pattern, gotRows)
			}
			block, err := dec.Open(encoded)
			if err != nil {
				t.Fatalf("nRows=%d pattern=%s: Open: %v", nRows, pattern, err)
			}
			if int(block.Rows()) != nRows || block.Columns() != 4 {
				t.Fatalf("nRows=%d pattern=%s: shape=%dx%d", nRows, pattern, block.Rows(), block.Columns())
			}
			decoded := make([]Cell, 4)
			for r := range nRows {
				if !block.NextInto(decoded) {
					t.Fatalf("nRows=%d pattern=%s: NextInto %d false", nRows, pattern, r)
				}
				for c := range 4 {
					if decoded[c].Null != want[r][c].Null || !bytes.Equal(decoded[c].Bytes, want[r][c].Bytes) {
						t.Fatalf("nRows=%d pattern=%s r=%d c=%d: got %+v want %+v", nRows, pattern, r, c, decoded[c], want[r][c])
					}
				}
			}
			if block.NextInto(decoded) {
				t.Fatalf("nRows=%d pattern=%s: extra row after EOF", nRows, pattern)
			}
		}
	}
}

func TestBlockDecoderWarmPathZeroAllocs(t *testing.T) {
	cases := []struct {
		name string
		cols int
		rows int
	}{
		{"compressed_inline_cols", 4, 64},
		{"compressed_wide_cols", 24, 32},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			storage := make([]byte, 0, 64<<10)
			row := make([]Cell, tc.cols)
			for c := range tc.cols {
				if c%3 == 0 {
					row[c] = Cell{Null: true}
				} else {
					row[c] = Cell{Bytes: []byte(`"repeated-column-value-for-lz4"`)}
				}
			}
			decoded := make([]Cell, tc.cols)
			var builder BlockBuilder
			var dec BlockDecoder

			// Warm up builder, LZ4 pool, and decoder buffers.
			if err := builder.Reset(storage, uint32(tc.cols), uint32(tc.rows), 64<<10); err != nil {
				t.Fatal(err)
			}
			for range tc.rows {
				if err := builder.AppendRow(row); err != nil {
					t.Fatal(err)
				}
			}
			data, _ := builder.Bytes()
			block, err := dec.Open(data)
			if err != nil || !block.Compressed() {
				t.Fatalf("warmup: err=%v compressed=%v", err, block.Compressed())
			}
			for block.NextInto(decoded) {
			}

			allocs := testing.AllocsPerRun(200, func() {
				if err := builder.Reset(storage, uint32(tc.cols), uint32(tc.rows), 64<<10); err != nil {
					panic(err)
				}
				for range tc.rows {
					if err := builder.AppendRow(row); err != nil {
						panic(err)
					}
				}
				data, _ := builder.Bytes()
				block, err := dec.Open(data)
				if err != nil {
					panic(err)
				}
				for block.NextInto(decoded) {
				}
			})
			if allocs != 0 {
				t.Fatalf("%s warm build+compress+decompress+decode allocated %.2f times", tc.name, allocs)
			}
		})
	}
}

func TestOpenBlockColumnarRejectsMalformedData(t *testing.T) {
	// Build a valid compressed VBXB block.
	var builder BlockBuilder
	if err := builder.Reset(nil, 2, 64, 64<<10); err != nil {
		t.Fatal(err)
	}
	for range 32 {
		if err := builder.AppendRow([]Cell{
			{Bytes: []byte(`"repeated-tenant-key-0001"`)},
			{Bytes: []byte(`{"status":"ok","value":12345}`)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	compValid, _ := builder.Bytes()
	compValid = bytes.Clone(compValid)
	if compValid[12]&blockFlagLZ4 == 0 {
		t.Fatal("expected compressed test fixture")
	}

	// Build a valid uncompressed VBXB block (1 row, 1 col).
	if err := builder.Reset(nil, 1, 1, 64); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Bytes: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	rawValid, _ := builder.Bytes()
	rawValid = bytes.Clone(rawValid)

	tests := []struct {
		name string
		data []byte
		want error
	}{
		{"bad_flags", func() []byte { d := bytes.Clone(rawValid); d[12] = 0x02; return d }(), ErrBlockData},
		{"bad_version_zero", func() []byte { d := bytes.Clone(rawValid); d[13] = 0; return d }(), ErrBlockData},
		{"bad_version_future", func() []byte { d := bytes.Clone(rawValid); d[13] = blockVersion + 1; return d }(), ErrBlockData},
		{"nonzero_reserved", func() []byte { d := bytes.Clone(rawValid); d[15] = 1; return d }(), ErrBlockData},
		{"lz4_zero_rows", func() []byte {
			d := bytes.Clone(compValid)
			binary.BigEndian.PutUint32(d[8:12], 0)
			return d
		}(), ErrBlockData},
		{"lz4_zero_uncompressed_len", func() []byte {
			d := bytes.Clone(compValid)
			binary.BigEndian.PutUint32(d[16:20], 0)
			return d
		}(), ErrBlockData},
		{"lz4_decompression_bomb", func() []byte {
			d := bytes.Clone(compValid)
			binary.BigEndian.PutUint32(d[16:20], MaxBatchBytes)
			return d
		}(), ErrBlockData},
		{"lz4_short_payload", compValid[:blockHeader+4], ErrBlockData},
		{"lz4_wrong_uncompressed_len", func() []byte {
			d := bytes.Clone(compValid)
			orig := binary.BigEndian.Uint32(d[16:20])
			binary.BigEndian.PutUint32(d[16:20], orig+1)
			return d
		}(), ErrBlockData},
		{"lz4_corrupted_stream", func() []byte {
			d := bytes.Clone(compValid)
			d[len(d)-1] ^= 0xFF
			d[blockHeader+4] ^= 0xFF
			return d
		}(), ErrBlockData},
		{"noncanonical_bitset_trailing_bits", func() []byte {
			d := bytes.Clone(rawValid)
			d[blockHeader] |= 0x02 // row 1 doesn't exist
			return d
		}(), ErrBlockData},
		{"overlong_uvarint_length", func() []byte {
			// 1 col, 1 row, bitset=0x01, overlong uvarint [0x80, 0x00] for len 0
			d := make([]byte, blockHeader+3)
			binary.BigEndian.PutUint32(d[0:4], blockMagic)
			binary.BigEndian.PutUint32(d[4:8], 1)
			binary.BigEndian.PutUint32(d[8:12], 1)
			d[13] = blockVersion
			d[blockHeader] = 0x01
			d[blockHeader+1] = 0x80
			d[blockHeader+2] = 0x00
			return d
		}(), ErrBlockData},
		{"zero_rows_trailing_bytes", func() []byte {
			d := make([]byte, blockHeader+1)
			binary.BigEndian.PutUint32(d[0:4], blockMagic)
			binary.BigEndian.PutUint32(d[4:8], 1)
			binary.BigEndian.PutUint32(d[8:12], 0)
			d[13] = blockVersion
			return d
		}(), ErrBlockData},
	}

	var dec BlockDecoder
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenBlock(tc.data); !errors.Is(err, tc.want) {
				t.Fatalf("OpenBlock = %v, want %v", err, tc.want)
			}
			if _, err := dec.Open(tc.data); !errors.Is(err, tc.want) {
				t.Fatalf("BlockDecoder.Open = %v, want %v", err, tc.want)
			}
		})
	}
}

func FuzzExchangeBlockCodec(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte("VBXB"))
	{
		var builder BlockBuilder
		if err := builder.Reset(nil, 2, 16, 4<<10); err != nil {
			f.Fatal(err)
		}
		for range 12 {
			if err := builder.AppendRow([]Cell{
				{Bytes: []byte(`"tenant-0001"`)},
				{Bytes: []byte(`{"active":true}`)},
			}); err != nil {
				f.Fatal(err)
			}
		}
		comp, _ := builder.Bytes()
		f.Add(bytes.Clone(comp))
	}

	f.Fuzz(func(t *testing.T, raw []byte) {
		var dec BlockDecoder

		// 1. Untrusted raw bytes must never panic and both decoders must agree.
		b1, err1 := OpenBlock(raw)
		b2, err2 := dec.Open(raw)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("OpenBlock err=%v vs BlockDecoder.Open err=%v", err1, err2)
		}
		if err1 == nil {
			if b1.Columns() != b2.Columns() || b1.Rows() != b2.Rows() || b1.Compressed() != b2.Compressed() {
				t.Fatalf("header mismatch: %+v vs %+v", b1, b2)
			}
			r1 := make([]Cell, b1.Columns())
			r2 := make([]Cell, b2.Columns())
			var count uint32
			for b1.NextInto(r1) {
				if !b2.NextInto(r2) {
					t.Fatalf("decoder EOF early at row %d", count)
				}
				for c := range r1 {
					if r1[c].Null != r2[c].Null || !bytes.Equal(r1[c].Bytes, r2[c].Bytes) {
						t.Fatalf("cell mismatch at (%d,%d)", count, c)
					}
				}
				count++
			}
			if b2.NextInto(r2) || count != b1.Rows() {
				t.Fatalf("row count mismatch: decoded=%d header=%d", count, b1.Rows())
			}
		}

		// 2. Structured round-trip: interpret fuzz bytes as a random table.
		if len(raw) < 2 {
			return
		}
		cols := uint32(raw[0]%20) + 1 // 1..20 (tests both inline <=16 and wide >16)
		rows := uint32(raw[1] % 40)   // 0..39 (tests bitset boundaries)
		pos := 2

		var builder BlockBuilder
		if err := builder.Reset(nil, cols, max(rows, 1), MaxBatchBytes); err != nil {
			t.Fatal(err)
		}
		want := make([][]Cell, 0, rows)
		for range rows {
			row := make([]Cell, cols)
			for c := range cols {
				if pos >= len(raw) {
					row[c] = Cell{Null: true}
					continue
				}
				tag := raw[pos]
				pos++
				if tag&0x80 != 0 {
					row[c] = Cell{Null: true}
					continue
				}
				valLen := int(tag & 0x7F)
				if valLen == 0x7F && pos < len(raw) {
					valLen = 128 + int(raw[pos])
					pos++
				}
				if valLen > len(raw)-pos {
					valLen = len(raw) - pos
				}
				row[c] = Cell{Bytes: raw[pos : pos+valLen]}
				pos += valLen
			}
			if err := builder.AppendRow(row); err != nil {
				t.Fatalf("AppendRow failed unexpectedly: %v", err)
			}
			want = append(want, row)
		}

		encoded, gotRows := builder.Bytes()
		if int(gotRows) != len(want) {
			t.Fatalf("encoded rows=%d want=%d", gotRows, len(want))
		}
		ob, err := dec.Open(encoded)
		if err != nil {
			t.Fatalf("round-trip Open failed: %v", err)
		}
		if ob.Columns() != cols || int(ob.Rows()) != len(want) {
			t.Fatalf("round-trip shape=%dx%d want=%dx%d", ob.Rows(), ob.Columns(), len(want), cols)
		}
		decoded := make([]Cell, cols)
		for r := range want {
			if !ob.NextInto(decoded) {
				t.Fatalf("round-trip NextInto %d false", r)
			}
			for c := range cols {
				if decoded[c].Null != want[r][c].Null || !bytes.Equal(decoded[c].Bytes, want[r][c].Bytes) {
					t.Fatalf("round-trip mismatch (%d,%d): got %+v want %+v", r, c, decoded[c], want[r][c])
				}
			}
		}
		if ob.NextInto(decoded) {
			t.Fatal("round-trip extra row after EOF")
		}
		ob2, err := OpenBlock(encoded)
		if err != nil {
			t.Fatalf("round-trip OpenBlock failed: %v", err)
		}
		if ob2.Columns() != cols || int(ob2.Rows()) != len(want) || ob2.Compressed() != ob.Compressed() {
			t.Fatalf("round-trip OpenBlock header mismatch")
		}
		for r := range want {
			if !ob2.NextInto(decoded) {
				t.Fatalf("round-trip OpenBlock NextInto %d false", r)
			}
			for c := range cols {
				if decoded[c].Null != want[r][c].Null || !bytes.Equal(decoded[c].Bytes, want[r][c].Bytes) {
					t.Fatalf("round-trip OpenBlock mismatch (%d,%d)", r, c)
				}
			}
		}
		if ob2.NextInto(decoded) {
			t.Fatal("round-trip OpenBlock extra row after EOF")
		}
	})
}

func TestOpenBlockRejectsAllocationAmplificationZeroAllocs(t *testing.T) {
	// 16-byte uncompressed header claiming 65,536 columns x 1 row with 0 payload bytes.
	uncomp := make([]byte, blockHeader)
	binary.BigEndian.PutUint32(uncomp[0:4], blockMagic)
	binary.BigEndian.PutUint32(uncomp[4:8], MaxBlockColumns)
	binary.BigEndian.PutUint32(uncomp[8:12], 1)
	uncomp[13] = blockVersion

	// 21-byte compressed header claiming 65,536 columns x 1 row with uncompressedLen < minPayload.
	comp := make([]byte, blockHeader+5)
	binary.BigEndian.PutUint32(comp[0:4], blockMagic)
	binary.BigEndian.PutUint32(comp[4:8], MaxBlockColumns)
	binary.BigEndian.PutUint32(comp[8:12], 1)
	comp[12] = blockFlagLZ4
	comp[13] = blockVersion
	binary.BigEndian.PutUint32(comp[16:20], MaxBlockColumns-1)

	var dec BlockDecoder
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"uncompressed_short_payload", uncomp},
		{"compressed_short_uncompressed_len", comp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(200, func() {
				if _, err := OpenBlock(tc.data); !errors.Is(err, ErrBlockData) {
					panic(err)
				}
				if _, err := dec.Open(tc.data); !errors.Is(err, ErrBlockData) {
					panic(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f times on malformed header", tc.name, allocs)
			}
		})
	}
}

func TestBlockBuilderShapePrecedenceAndPartialFinalize(t *testing.T) {
	// Non-canonical null must return ErrBlockShape even when byte budget is exhausted.
	var builder BlockBuilder
	if err := builder.Reset(nil, 2, 2, blockHeader); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Null: true, Bytes: []byte("bad")}, {Null: true}}); !errors.Is(err, ErrBlockShape) {
		t.Fatalf("zero-budget noncanonical null = %v, want ErrBlockShape", err)
	}
	if err := builder.Reset(nil, 2, 2, 24); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Bytes: []byte("1234567890")}, {Null: true, Bytes: []byte("bad")}}); !errors.Is(err, ErrBlockShape) {
		t.Fatalf("oversized + noncanonical null = %v, want ErrBlockShape", err)
	}

	// Exact byte-boundary admission + AppendRow after Bytes() partial finalize.
	// 1 col, 2 rows: header(16) + bitset(1) + row0(1+3=4) + row1(1+3=4) = 25 bytes exact.
	if err := builder.Reset(nil, 1, 2, 25); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Bytes: []byte("abc")}}); err != nil {
		t.Fatal(err)
	}
	first, firstRows := builder.Bytes()
	if firstRows != 1 || len(first) != 21 {
		t.Fatalf("partial Bytes = rows %d len %d, want 1/21", firstRows, len(first))
	}
	// +1 byte over exact budget must fail atomically.
	if err := builder.AppendRow([]Cell{{Bytes: []byte("defg")}}); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("over-by-1 AppendRow = %v, want ErrBlockLimit", err)
	}
	// Exact remaining 4 bytes must succeed and re-finalize cleanly.
	if err := builder.AppendRow([]Cell{{Bytes: []byte("def")}}); err != nil {
		t.Fatalf("exact-fit AppendRow: %v", err)
	}
	second, secondRows := builder.Bytes()
	if secondRows != 2 || len(second) != 25 {
		t.Fatalf("second Bytes = rows %d len %d, want 2/25", secondRows, len(second))
	}
	block, err := OpenBlock(second)
	if err != nil {
		t.Fatal(err)
	}
	row := make([]Cell, 1)
	if !block.NextInto(row) || string(row[0].Bytes) != "abc" {
		t.Fatalf("row 0 = %+v", row)
	}
	if !block.NextInto(row) || string(row[0].Bytes) != "def" {
		t.Fatalf("row 1 = %+v", row)
	}
	if block.NextInto(row) {
		t.Fatal("expected EOF")
	}
}

func TestBlockLargeIncompressibleStaysUncompressed(t *testing.T) {
	// Single 512-byte high-entropy cell: payload > minLZ4CompressSize (64B)
	// and incompressible, so LZ4 must be skipped cleanly.
	val := make([]byte, 512)
	state := uint64(0x2545f4914f6cdd1d)
	for i := range val {
		state ^= state >> 12
		state ^= state << 25
		state ^= state >> 27
		val[i] = byte((state * 0x2545f4914f6cdd1d) >> 56)
	}
	var builder BlockBuilder
	if err := builder.Reset(nil, 1, 1, 4<<10); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendRow([]Cell{{Bytes: val}}); err != nil {
		t.Fatal(err)
	}
	encoded, rows := builder.Bytes()
	if rows != 1 {
		t.Fatalf("rows = %d, want 1", rows)
	}
	block, err := OpenBlock(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if block.Compressed() {
		t.Fatal("expected incompressible 512B block to remain uncompressed")
	}
	out := make([]Cell, 1)
	if !block.NextInto(out) || out[0].Null || !bytes.Equal(out[0].Bytes, val) {
		t.Fatalf("round-trip mismatch for incompressible block")
	}
}

func TestBlockExtremeBoundaryShapes(t *testing.T) {
	t.Run("max_columns_65536x1", func(t *testing.T) {
		var builder BlockBuilder
		if err := builder.Reset(nil, MaxBlockColumns, 1, MaxBatchBytes); err != nil {
			t.Fatal(err)
		}
		row := make([]Cell, MaxBlockColumns)
		for c := range row {
			if c%2 == 0 {
				row[c] = Cell{Null: true}
			} else {
				row[c] = Cell{Bytes: []byte("v")}
			}
		}
		if err := builder.AppendRow(row); err != nil {
			t.Fatal(err)
		}
		encoded, rows := builder.Bytes()
		if rows != 1 {
			t.Fatalf("rows = %d, want 1", rows)
		}
		var dec BlockDecoder
		block, err := dec.Open(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if block.Columns() != MaxBlockColumns || block.Rows() != 1 {
			t.Fatalf("shape = %dx%d", block.Rows(), block.Columns())
		}
		got := make([]Cell, MaxBlockColumns)
		if !block.NextInto(got) {
			t.Fatal("NextInto = false")
		}
		for c := range got {
			if got[c].Null != row[c].Null || !bytes.Equal(got[c].Bytes, row[c].Bytes) {
				t.Fatalf("col %d mismatch: got %+v want %+v", c, got[c], row[c])
			}
		}
		if block.NextInto(got) {
			t.Fatal("expected EOF")
		}
	})

	t.Run("max_rows_1x65536", func(t *testing.T) {
		var builder BlockBuilder
		if err := builder.Reset(nil, 1, MaxBatchRows, MaxBatchBytes); err != nil {
			t.Fatal(err)
		}
		val := []byte("x")
		row := make([]Cell, 1)
		for r := range MaxBatchRows {
			if r%4 == 0 {
				row[0] = Cell{Null: true}
			} else {
				row[0] = Cell{Bytes: val}
			}
			if err := builder.AppendRow(row); err != nil {
				t.Fatalf("AppendRow %d: %v", r, err)
			}
		}
		encoded, rows := builder.Bytes()
		if rows != MaxBatchRows {
			t.Fatalf("rows = %d, want %d", rows, MaxBatchRows)
		}
		var dec BlockDecoder
		block, err := dec.Open(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if !block.Compressed() || block.Rows() != MaxBatchRows || block.Columns() != 1 {
			t.Fatalf("compressed=%v shape=%dx%d", block.Compressed(), block.Rows(), block.Columns())
		}
		got := make([]Cell, 1)
		for r := range MaxBatchRows {
			if !block.NextInto(got) {
				t.Fatalf("NextInto %d = false", r)
			}
			wantNull := r%4 == 0
			if got[0].Null != wantNull || (!wantNull && !bytes.Equal(got[0].Bytes, val)) {
				t.Fatalf("row %d = %+v", r, got[0])
			}
		}
		if block.NextInto(got) {
			t.Fatal("expected EOF")
		}
	})

	t.Run("max_single_cell_near_4MiB", func(t *testing.T) {
		// header(16) + bitset(1) + uvarint(4194283 -> 4 bytes) + 4194283 = 4194304 (MaxBatchBytes).
		cellLen := int(MaxBatchBytes) - blockHeader - 1 - 4
		big := bytes.Repeat([]byte("A"), cellLen)
		var builder BlockBuilder
		if err := builder.Reset(nil, 1, 1, MaxBatchBytes); err != nil {
			t.Fatal(err)
		}
		if err := builder.AppendRow([]Cell{{Bytes: big}}); err != nil {
			t.Fatalf("AppendRow 4MiB cell: %v", err)
		}
		encoded, rows := builder.Bytes()
		if rows != 1 {
			t.Fatalf("rows = %d, want 1", rows)
		}
		block, err := OpenBlock(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if !block.Compressed() {
			t.Fatal("expected 4MiB repetitive cell to compress")
		}
		got := make([]Cell, 1)
		if !block.NextInto(got) || len(got[0].Bytes) != cellLen || !bytes.Equal(got[0].Bytes, big) {
			t.Fatalf("4MiB cell round-trip mismatch: len=%d want=%d", len(got[0].Bytes), cellLen)
		}
	})
}

func makeBenchmarkRows(numRows, numCols int, nullEvery int, incompressible bool) ([][]Cell, int64) {
	rows := make([][]Cell, numRows)
	var rawCellBytes int64
	state := uint64(0x9e3779b97f4a7c15)
	nextByte := func() byte {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return byte(state)
	}
	for r := range numRows {
		row := make([]Cell, numCols)
		for c := range numCols {
			if nullEvery > 0 && (r+c)%nullEvery == 0 {
				row[c] = Cell{Null: true}
				continue
			}
			var val []byte
			if incompressible {
				val = make([]byte, 24)
				for i := range val {
					val[i] = nextByte()
				}
			} else {
				switch c % 4 {
				case 0:
					val = []byte(fmt.Sprintf(`"tenant-%08d"`, r%16))
				case 1:
					val = []byte(fmt.Sprintf(`%d`, 1000000+r))
				case 2:
					val = []byte(`{"active":true,"tier":"hot","region":"us-east-1"}`)
				case 3:
					val = []byte(fmt.Sprintf(`"order-status-%02d"`, r%4))
				}
			}
			row[c] = Cell{Bytes: val}
			rawCellBytes += int64(len(val))
		}
		rows[r] = row
	}
	return rows, rawCellBytes
}

func BenchmarkExchangeBlockCodec(b *testing.B) {
	workloads := []struct {
		name           string
		rows           int
		cols           int
		nullEvery      int
		incompressible bool
	}{
		{"256x6_realistic", 256, 6, 4, false},
		{"1024x6_realistic", 1024, 6, 4, false},
		{"1024x8_sparse_nulls", 1024, 8, 2, false},
		{"256x6_incompressible", 256, 6, 0, true},
	}

	for _, wl := range workloads {
		rows, rawCellBytes := makeBenchmarkRows(wl.rows, wl.cols, wl.nullEvery, wl.incompressible)
		var legacyBytes int
		legacyBytes = 12 // baseline 12-byte row-major header
		for _, row := range rows {
			for _, cell := range row {
				if cell.Null {
					legacyBytes += 1
				} else {
					legacyBytes += 5 + len(cell.Bytes)
				}
			}
		}

		// Pre-encode once to capture wire size and fixture for decode benchmarks.
		var setupBuilder BlockBuilder
		if err := setupBuilder.Reset(nil, uint32(wl.cols), uint32(wl.rows), MaxBatchBytes); err != nil {
			b.Fatal(err)
		}
		for i := range rows {
			if err := setupBuilder.AppendRow(rows[i]); err != nil {
				b.Fatal(err)
			}
		}
		encodedFixture, _ := setupBuilder.Bytes()
		encodedFixture = bytes.Clone(encodedFixture)
		ratio := float64(legacyBytes) / float64(len(encodedFixture))

		b.Run(wl.name+"/Encode", func(b *testing.B) {
			storage := make([]byte, 0, MaxBatchBytes)
			var builder BlockBuilder
			b.ReportAllocs()
			b.SetBytes(rawCellBytes)
			b.ResetTimer()
			for range b.N {
				if err := builder.Reset(storage, uint32(wl.cols), uint32(wl.rows), MaxBatchBytes); err != nil {
					b.Fatal(err)
				}
				for i := range rows {
					if err := builder.AppendRow(rows[i]); err != nil {
						b.Fatal(err)
					}
				}
				_, _ = builder.Bytes()
			}
			b.ReportMetric(float64(len(encodedFixture)), "wire_B")
			b.ReportMetric(float64(legacyBytes), "legacy_B")
			b.ReportMetric(ratio, "x_vs_legacy")
		})

		b.Run(wl.name+"/Decode_BlockDecoder", func(b *testing.B) {
			var dec BlockDecoder
			decoded := make([]Cell, wl.cols)
			b.ReportAllocs()
			b.SetBytes(rawCellBytes)
			b.ResetTimer()
			for range b.N {
				block, err := dec.Open(encodedFixture)
				if err != nil {
					b.Fatal(err)
				}
				for block.NextInto(decoded) {
				}
			}
		})

		b.Run(wl.name+"/Decode_OpenBlock", func(b *testing.B) {
			decoded := make([]Cell, wl.cols)
			b.ReportAllocs()
			b.SetBytes(rawCellBytes)
			b.ResetTimer()
			for range b.N {
				block, err := OpenBlock(encodedFixture)
				if err != nil {
					b.Fatal(err)
				}
				for block.NextInto(decoded) {
				}
			}
		})
	}
}

// referenceEncodeVBXB implements the canonical VBXB v1 wire format directly as
// an independent oracle to verify byte-for-byte wire compatibility across all
// BlockBuilder paths.
func referenceEncodeVBXB(cols uint32, rows [][]Cell) []byte {
	var payload []byte
	for c := range cols {
		bitset := make([]byte, (len(rows)+7)>>3)
		var lengths []byte
		var data []byte
		for r := range rows {
			cell := rows[r][c]
			if cell.Null {
				continue
			}
			bitset[r>>3] |= 1 << (r & 7)
			lengths = binary.AppendUvarint(lengths, uint64(len(cell.Bytes)))
			data = append(data, cell.Bytes...)
		}
		payload = append(payload, bitset...)
		payload = append(payload, lengths...)
		payload = append(payload, data...)
	}
	out := make([]byte, blockHeader+len(payload))
	binary.BigEndian.PutUint32(out[0:4], blockMagic)
	binary.BigEndian.PutUint32(out[4:8], cols)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(rows)))
	out[12] = 0
	out[13] = blockVersion
	if len(rows) == 0 || len(payload) == 0 {
		return out[:blockHeader]
	}
	copy(out[blockHeader:], payload)
	if len(payload) >= minLZ4CompressSize {
		var comp lz4.Compressor
		maxComp := len(payload) - 4
		dst := make([]byte, maxComp)
		n, err := comp.CompressBlock(payload, dst)
		if err == nil && n > 0 && n < maxComp {
			out[12] = blockFlagLZ4
			binary.BigEndian.PutUint32(out[16:20], uint32(len(payload)))
			copy(out[20:20+n], dst[:n])
			out = out[:20+n]
		}
	}
	return out
}

func TestBlockBuilderWireCompatibilityAcrossAllStoragePaths(t *testing.T) {
	incompressible := make([]byte, 512)
	rng := uint64(0x2545f4914f6cdd1d)
	for i := range incompressible {
		rng ^= rng >> 12
		rng ^= rng << 25
		rng ^= rng >> 27
		incompressible[i] = byte((rng * 0x2545f4914f6cdd1d) >> 56)
	}
	compRows, _ := makeBenchmarkRows(128, 6, 4, false)
	wideRows, _ := makeBenchmarkRows(32, 24, 3, false)

	cases := []struct {
		name string
		cols uint32
		rows [][]Cell
	}{
		{"empty_rows", 3, nil},
		{"tiny_uncompressed", 2, [][]Cell{
			{{Bytes: []byte(`"a"`)}, {Null: true}},
			{{Bytes: []byte{}}, {Bytes: []byte(`42`)}},
		}},
		{"incompressible_large", 1, [][]Cell{{{Bytes: incompressible}}}},
		{"compressible_realistic", 6, compRows},
		{"compressible_wide_24cols", 24, wideRows},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := referenceEncodeVBXB(tc.cols, tc.rows)
			maxRows := uint32(max(len(tc.rows), 1))

			// Path 1: Reset(nil, ...) exact-sizing path.
			var bNil BlockBuilder
			if err := bNil.Reset(nil, tc.cols, maxRows, MaxBatchBytes); err != nil {
				t.Fatal(err)
			}
			for r := range tc.rows {
				if err := bNil.AppendRow(tc.rows[r]); err != nil {
					t.Fatal(err)
				}
			}
			gotNil, rowsNil := bNil.Bytes()
			if int(rowsNil) != len(tc.rows) || !bytes.Equal(gotNil, want) {
				t.Fatalf("nil-storage path mismatch: rows=%d len=%d want=%d", rowsNil, len(gotNil), len(want))
			}

			// Path 2: Pre-sized storage >= totalUncompressed (direct LZ4 into b.out).
			var bBig BlockBuilder
			bigStorage := make([]byte, 0, MaxBatchBytes)
			if err := bBig.Reset(bigStorage, tc.cols, maxRows, MaxBatchBytes); err != nil {
				t.Fatal(err)
			}
			for r := range tc.rows {
				if err := bBig.AppendRow(tc.rows[r]); err != nil {
					t.Fatal(err)
				}
			}
			gotBig, rowsBig := bBig.Bytes()
			if int(rowsBig) != len(tc.rows) || !bytes.Equal(gotBig, want) {
				t.Fatalf("pre-sized direct path mismatch: rows=%d len=%d want=%d", rowsBig, len(gotBig), len(want))
			}
			if cap(gotBig) != cap(bigStorage) {
				t.Fatalf("direct path did not reuse storage: cap=%d want=%d", cap(gotBig), cap(bigStorage))
			}

			// Path 3: Storage sized to len(want) (< totalUncompressed for compressed blocks)
			// must reuse storage without reallocating.
			var bExact BlockBuilder
			exactStorage := make([]byte, 0, len(want))
			if err := bExact.Reset(exactStorage, tc.cols, maxRows, MaxBatchBytes); err != nil {
				t.Fatal(err)
			}
			for r := range tc.rows {
				if err := bExact.AppendRow(tc.rows[r]); err != nil {
					t.Fatal(err)
				}
			}
			gotExact, _ := bExact.Bytes()
			if !bytes.Equal(gotExact, want) {
				t.Fatalf("wire-sized storage path mismatch: len=%d want=%d", len(gotExact), len(want))
			}
			if cap(gotExact) != cap(exactStorage) {
				t.Fatalf("wire-sized storage was not reused: cap=%d want=%d", cap(gotExact), cap(exactStorage))
			}
		})
	}
}

func TestBlockBuilderExactOutputSizingAndResetShrinking(t *testing.T) {
	// 1. Reset(nil, ...) defers output allocation and Bytes() sizes to actual
	// wire length instead of reserving maxBytes (4 MiB).
	rows, _ := makeBenchmarkRows(256, 6, 4, false)
	var b BlockBuilder
	if err := b.Reset(nil, 6, 256, MaxBatchBytes); err != nil {
		t.Fatal(err)
	}
	if cap(b.out) != 0 {
		t.Fatalf("Reset(nil) eagerly allocated b.out cap=%d, want 0", cap(b.out))
	}
	for i := range rows {
		if err := b.AppendRow(rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	encoded, _ := b.Bytes()
	if cap(encoded) != len(encoded) {
		t.Fatalf("cold Bytes() cap=%d, want exact len=%d (must not pin maxBytes=%d)",
			cap(encoded), len(encoded), MaxBatchBytes)
	}
	if cap(encoded) > 8<<10 {
		t.Fatalf("compressed block cap=%d unexpectedly large", cap(encoded))
	}

	// 2. Cross-column skew across resets must not accumulate columns*maxBytes.
	const maxBytes = 64 << 10
	const numCols = 8
	var skewed BlockBuilder
	bigCell := bytes.Repeat([]byte("S"), 48<<10)
	for col := range numCols {
		if err := skewed.Reset(nil, numCols, 16, maxBytes); err != nil {
			t.Fatal(err)
		}
		row := make([]Cell, numCols)
		for c := range numCols {
			if c == col {
				row[c] = Cell{Bytes: bigCell}
			} else {
				row[c] = Cell{Null: true}
			}
		}
		if err := skewed.AppendRow(row); err != nil {
			t.Fatalf("skewed col %d AppendRow: %v", col, err)
		}
		if _, rows := skewed.Bytes(); rows != 1 {
			t.Fatalf("skewed col %d rows=%d", col, rows)
		}
		if retained := skewed.retainedBytes(); retained > maxBytes*2 {
			t.Fatalf("skewed col %d retained=%d bytes (> 2*maxBytes=%d)", col, retained, maxBytes*2)
		}
	}

	// 3. Shrinking maxBytes / columns releases oversized buffers.
	if err := skewed.Reset(nil, 2, 4, 256); err != nil {
		t.Fatal(err)
	}
	if retained := skewed.retainedBytes(); retained > 256 {
		t.Fatalf("shrunk Reset retained=%d bytes, want <= 256", retained)
	}
}

func TestPartitionedBlocksPeakMemoryComplianceAndNonAliasing(t *testing.T) {
	const (
		partitions = 16
		cols       = 4
		maxRows    = 4096
		maxBytes   = 64 << 10
		maxMemory  = uint64(partitions) * uint64(maxBytes) // 1 MiB
	)
	blocks, err := NewPartitionedBlocks(partitions, cols, maxRows, maxBytes, maxMemory)
	if err != nil {
		t.Fatal(err)
	}

	var dec BlockDecoder
	decoded := make([]Cell, cols)
	row := make([]Cell, cols)
	peakRetained := 0

	// Stream rows across all 16 partitions to trigger multiple flushes per
	// partition and verify retained capacity stays near 1x maxMemory (well
	// below the old >2x double-retention ceiling).
	val0 := []byte(`"partitioned-key-000001"`)
	val1 := bytes.Repeat([]byte("a"), 96)
	val2 := []byte(`{"tier":"hot","region":"us-east-1","ok":true}`)
	val3 := []byte(`1234567890`)
	row[0], row[1], row[2], row[3] = Cell{Bytes: val0}, Cell{Bytes: val1}, Cell{Bytes: val2}, Cell{Bytes: val3}

	flushes := 0
	for i := range 20000 {
		part := uint32(i % partitions)
		flush, err := blocks.Append(part, row)
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if flush {
			data, nRows, err := blocks.Block(part)
			if err != nil || nRows == 0 {
				t.Fatalf("Block(%d) = rows %d, err %v", part, nRows, err)
			}
			if r := blocks.retainedBytes(); r > peakRetained {
				peakRetained = r
			}
			blk, err := dec.Open(data)
			if err != nil || blk.Rows() != nRows {
				t.Fatalf("Open flushed block: rows=%d err=%v", blk.Rows(), err)
			}
			if !blk.NextInto(decoded) || !bytes.Equal(decoded[1].Bytes, val1) {
				t.Fatalf("flushed block decode mismatch")
			}
			if err := blocks.ResetPartition(part); err != nil {
				t.Fatal(err)
			}
			if r := blocks.retainedBytes(); r > peakRetained {
				peakRetained = r
			}
			flush2, err := blocks.Append(part, row)
			if err != nil || flush2 {
				t.Fatalf("retry Append after reset: flush=%v err=%v", flush2, err)
			}
			flushes++
		}
	}
	if flushes < partitions*2 {
		t.Fatalf("flushes = %d, want >= %d", flushes, partitions*2)
	}
	// Old design retained 16*maxBytes in cols + 16*maxBytes in b.out (>= 2x maxMemory).
	// Shared freeOut keeps peak retained near 1x maxMemory (+ bounded column slack + 1 output buf).
	maxAllowed := int(maxMemory) + int(maxMemory)/3 + int(maxBytes)
	if peakRetained > maxAllowed {
		t.Fatalf("PartitionedBlocks peak retained=%d bytes exceeds %d (maxMemory=%d)",
			peakRetained, maxAllowed, maxMemory)
	}

	// Calling Block(0) and Block(1) concurrently before ResetPartition(0) must
	// not alias or corrupt Block(0)'s returned slice.
	b0, r0, err := blocks.Block(0)
	if err != nil || r0 == 0 {
		t.Fatalf("Block(0) = %d, %v", r0, err)
	}
	snap0 := bytes.Clone(b0)
	b1, r1, err := blocks.Block(1)
	if err != nil || r1 == 0 {
		t.Fatalf("Block(1) = %d, %v", r1, err)
	}
	if !bytes.Equal(b0, snap0) {
		t.Fatalf("Block(1) clobbered Block(0) bytes")
	}
	if _, err := OpenBlock(b0); err != nil {
		t.Fatalf("OpenBlock(b0): %v", err)
	}
	if _, err := OpenBlock(b1); err != nil {
		t.Fatalf("OpenBlock(b1): %v", err)
	}
}

type noopPartitioner struct{ n uint32 }

func (p noopPartitioner) Partition(row []Cell) (uint32, error) {
	if len(row) == 0 || len(row[0].Bytes) == 0 {
		return 0, nil
	}
	return uint32(row[0].Bytes[0]) % p.n, nil
}

type verifyingSink struct {
	mu      sync.Mutex
	batches int
	rows    uint64
}

func (s *verifyingSink) Push(_ context.Context, _ uint32, batch Batch) error {
	if batch.Rows > 0 {
		blk, err := OpenBlock(batch.Data)
		if err != nil {
			return err
		}
		if blk.Rows() != batch.Rows {
			return fmt.Errorf("row count mismatch %d vs %d", blk.Rows(), batch.Rows)
		}
	}
	s.mu.Lock()
	s.batches++
	s.rows += uint64(batch.Rows)
	s.mu.Unlock()
	return nil
}

func TestProducerFinishRecyclesOutputBuffer(t *testing.T) {
	const parts = 16
	const maxBytes = 16 << 10
	sink := &verifyingSink{}
	prod, err := NewProducer(
		noopPartitioner{n: parts}, parts, 2, 1024, maxBytes, uint64(parts)*maxBytes, 0, sink,
	)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 500 {
		row := []Cell{
			{Bytes: []byte{byte(i % parts), 'k', 'e', 'y'}},
			{Bytes: bytes.Repeat([]byte("payload-"), 12)},
		}
		if err := prod.Add(context.Background(), row); err != nil {
			t.Fatalf("Add %d: %v", i, err)
		}
	}
	if err := prod.Finish(context.Background()); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if sink.rows != 500 {
		t.Fatalf("sink rows = %d, want 500", sink.rows)
	}
	for p := range parts {
		if cap(prod.blocks.builders[p].out) != 0 {
			t.Fatalf("partition %d retained out cap=%d after Finish", p, cap(prod.blocks.builders[p].out))
		}
	}
}

func TestBlockBuilderConcurrentEncodeRace(t *testing.T) {
	compRows, _ := makeBenchmarkRows(64, 6, 3, false)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var builder BlockBuilder
			var dec BlockDecoder
			var storage []byte
			if id%2 == 0 {
				storage = make([]byte, 0, 64<<10)
			}
			decoded := make([]Cell, 6)
			for iter := range 40 {
				var st []byte
				if storage != nil {
					st = storage
				}
				if err := builder.Reset(st, 6, 64, 64<<10); err != nil {
					t.Errorf("Reset: %v", err)
					return
				}
				limit := (iter%len(compRows) + 1)
				for r := range limit {
					if err := builder.AppendRow(compRows[r]); err != nil {
						t.Errorf("AppendRow: %v", err)
						return
					}
				}
				encoded, rows := builder.Bytes()
				if int(rows) != limit {
					t.Errorf("rows=%d want=%d", rows, limit)
					return
				}
				blk, err := dec.Open(encoded)
				if err != nil || int(blk.Rows()) != limit {
					t.Errorf("Open: rows=%d err=%v", blk.Rows(), err)
					return
				}
				for r := range limit {
					if !blk.NextInto(decoded) {
						t.Errorf("NextInto %d false", r)
						return
					}
					for c := range decoded {
						if decoded[c].Null != compRows[r][c].Null || !bytes.Equal(decoded[c].Bytes, compRows[r][c].Bytes) {
							t.Errorf("mismatch (%d,%d)", r, c)
							return
						}
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkBlockBuilderColdResetNil(b *testing.B) {
	rows, rawCellBytes := makeBenchmarkRows(256, 6, 4, false)
	var builder BlockBuilder
	b.ReportAllocs()
	b.SetBytes(rawCellBytes)
	b.ResetTimer()
	var sink int
	for range b.N {
		if err := builder.Reset(nil, 6, 256, MaxBatchBytes); err != nil {
			b.Fatal(err)
		}
		for i := range rows {
			if err := builder.AppendRow(rows[i]); err != nil {
				b.Fatal(err)
			}
		}
		data, _ := builder.Bytes()
		sink += len(data)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

func BenchmarkPartitionedBlocksFlush(b *testing.B) {
	const (
		partitions = 16
		cols       = 6
		maxRows    = 256
		maxBytes   = 64 << 10
		maxMemory  = uint64(partitions) * uint64(maxBytes)
	)
	rows, rawCellBytes := makeBenchmarkRows(maxRows, cols, 4, false)
	blocks, err := NewPartitionedBlocks(partitions, cols, maxRows, maxBytes, maxMemory)
	if err != nil {
		b.Fatal(err)
	}
	// Warm all partitions once.
	for p := range uint32(partitions) {
		for i := range rows {
			if _, err := blocks.Append(p, rows[i]); err != nil {
				b.Fatal(err)
			}
		}
		if _, _, err := blocks.Block(p); err != nil {
			b.Fatal(err)
		}
		if err := blocks.ResetPartition(p); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.SetBytes(rawCellBytes)
	b.ResetTimer()
	var sink int
	for iter := range b.N {
		part := uint32(iter % partitions)
		for i := range rows {
			if _, err := blocks.Append(part, rows[i]); err != nil {
				b.Fatal(err)
			}
		}
		data, _, err := blocks.Block(part)
		if err != nil {
			b.Fatal(err)
		}
		sink += len(data)
		if err := blocks.ResetPartition(part); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(blocks.retainedBytes()), "retained_B")
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

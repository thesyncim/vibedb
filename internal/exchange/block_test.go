package exchange

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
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
	var rawLegacySize int = blockHeaderLegacy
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

func TestBlockLegacyVBXBCompatibility(t *testing.T) {
	// Construct a valid legacy "VBXB" block with 2 rows x 2 columns.
	var legacy []byte
	legacy = binary.BigEndian.AppendUint32(legacy, blockMagicLegacy)
	legacy = binary.BigEndian.AppendUint32(legacy, 2) // cols
	legacy = binary.BigEndian.AppendUint32(legacy, 2) // rows
	// Row 0: ["hi", null]
	legacy = append(legacy, 1)
	legacy = binary.BigEndian.AppendUint32(legacy, 2)
	legacy = append(legacy, "hi"...)
	legacy = append(legacy, 0)
	// Row 1: [null, "42"]
	legacy = append(legacy, 0)
	legacy = append(legacy, 1)
	legacy = binary.BigEndian.AppendUint32(legacy, 2)
	legacy = append(legacy, "42"...)

	block, err := OpenBlock(legacy)
	if err != nil {
		t.Fatalf("OpenBlock legacy: %v", err)
	}
	if block.Columns() != 2 || block.Rows() != 2 || block.Compressed() {
		t.Fatalf("legacy shape = %dx%d compressed=%v", block.Rows(), block.Columns(), block.Compressed())
	}
	row := make([]Cell, 2)
	if !block.NextInto(row) || row[0].Null || string(row[0].Bytes) != "hi" || !row[1].Null {
		t.Fatalf("row 0 = %+v", row)
	}
	if !block.NextInto(row) || !row[0].Null || row[1].Null || string(row[1].Bytes) != "42" {
		t.Fatalf("row 1 = %+v", row)
	}
	if block.NextInto(row) {
		t.Fatal("expected EOF")
	}

	// Malformed legacy kind byte must fail.
	bad := bytes.Clone(legacy)
	bad[blockHeaderLegacy] = 2
	if _, err := OpenBlock(bad); !errors.Is(err, ErrBlockData) {
		t.Fatalf("malformed legacy = %v, want ErrBlockData", err)
	}
}

func TestOpenBlockV2RejectsMalformedData(t *testing.T) {
	// Build a valid compressed VBX2 block.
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

	// Build a valid uncompressed VBX2 block (1 row, 1 col).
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
			binary.BigEndian.PutUint32(d[0:4], blockMagicV2)
			binary.BigEndian.PutUint32(d[4:8], 1)
			binary.BigEndian.PutUint32(d[8:12], 1)
			d[blockHeader] = 0x01
			d[blockHeader+1] = 0x80
			d[blockHeader+2] = 0x00
			return d
		}(), ErrBlockData},
		{"zero_rows_trailing_bytes", func() []byte {
			d := make([]byte, blockHeader+1)
			binary.BigEndian.PutUint32(d[0:4], blockMagicV2)
			binary.BigEndian.PutUint32(d[4:8], 1)
			binary.BigEndian.PutUint32(d[8:12], 0)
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
	f.Add([]byte("VBX2"))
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

func TestOpenBlockV2RejectsAllocationAmplificationZeroAllocs(t *testing.T) {
	// 16-byte uncompressed header claiming 65,536 columns x 1 row with 0 payload bytes.
	uncomp := make([]byte, blockHeader)
	binary.BigEndian.PutUint32(uncomp[0:4], blockMagicV2)
	binary.BigEndian.PutUint32(uncomp[4:8], MaxBlockColumns)
	binary.BigEndian.PutUint32(uncomp[8:12], 1)

	// 21-byte compressed header claiming 65,536 columns x 1 row with uncompressedLen < minPayload.
	comp := make([]byte, blockHeader+5)
	binary.BigEndian.PutUint32(comp[0:4], blockMagicV2)
	binary.BigEndian.PutUint32(comp[4:8], MaxBlockColumns)
	binary.BigEndian.PutUint32(comp[8:12], 1)
	comp[12] = blockFlagLZ4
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
		legacyBytes = blockHeaderLegacy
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

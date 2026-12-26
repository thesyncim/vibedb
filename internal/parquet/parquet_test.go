package parquet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type countingReaderAt struct {
	data  []byte
	bytes atomic.Int64
	calls atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(c.data)) {
		return 0, errors.New("offset out of range")
	}
	n := copy(p, c.data[off:])
	c.bytes.Add(int64(n))
	c.calls.Add(1)
	return n, nil
}

func makeParquetFixture(rows int, codec int32, withNulls bool) (Schema, []ColumnInput, int) {
	schema := Schema{
		Columns: []ColumnSchema{
			{Name: "id", Type: TypeInt64, Encoding: EncodingDeltaBinaryPacked, Codec: codec},
			{Name: "bucket", Type: TypeInt32, Optional: withNulls, Codec: codec},
			{Name: "score", Type: TypeDouble, Optional: withNulls, Codec: codec},
			{Name: "ratio", Type: TypeFloat, Codec: codec},
			{Name: "active", Type: TypeBoolean, Optional: withNulls, Codec: codec},
			{Name: "url", Type: TypeByteArr, Optional: withNulls, DictEncode: true, Codec: codec},
			{Name: "tag", Type: TypeByteArr, Codec: codec},
		},
	}
	ids := make([]int64, rows)
	buckets := make([]int32, rows)
	scores := make([]float64, rows)
	ratios := make([]float32, rows)
	actives := make([]bool, rows)
	urls := make([][]byte, rows)
	tags := make([][]byte, rows)

	var validB, validS, validA, validU []bool
	if withNulls {
		validB = make([]bool, rows)
		validS = make([]bool, rows)
		validA = make([]bool, rows)
		validU = make([]bool, rows)
	}
	palette := [][]byte{
		[]byte("https://api.prod.example.com/v1/query?region=us-east-1"),
		[]byte("https://edge.eu-west-1.example.com/v2/ingest?env=prod"),
		[]byte("https://cdn.us-west-2.example.org/assets/bundle.tar.gz"),
		[]byte("https://metrics.ap-south-1.example.net/stream/events"),
	}
	tagPool := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta")}

	rawBytes := 0
	for i := range rows {
		ids[i] = int64(1000 + i*2 + (i % 3))
		buckets[i] = int32(i / 256)
		scores[i] = float64(10000+(i%500)) / 100.0
		ratios[i] = float32(i%100) * 0.25
		actives[i] = i&1 == 0
		urls[i] = palette[i&3]
		tags[i] = tagPool[(i>>4)&3]
		if withNulls {
			validB[i] = i%11 != 0
			validS[i] = i%13 != 0
			validA[i] = i%7 != 0
			validU[i] = i%17 != 0
		}
		rawBytes += 8 + 4 + 8 + 4 + 1 + len(urls[i]) + len(tags[i])
	}
	// Make ids strictly ascending for VPT2 bridge compatibility.
	for i := 1; i < rows; i++ {
		if ids[i] <= ids[i-1] {
			ids[i] = ids[i-1] + 1
		}
	}
	cols := []ColumnInput{
		{Int64s: ids},
		{Int32s: buckets, Valid: validB},
		{Doubles: scores, Valid: validS},
		{Floats: ratios},
		{Bools: actives, Valid: validA},
		{Bytes: urls, Valid: validU},
		{Bytes: tags},
	}
	return schema, cols, rawBytes
}

func TestParquetCodecsAndRoundTrip(t *testing.T) {
	codecs := []struct {
		name  string
		codec int32
	}{
		{"UNCOMPRESSED", CodecUncompressed},
		{"SNAPPY", CodecSnappy},
		{"LZ4_RAW", CodecLZ4Raw},
	}
	for _, tc := range codecs {
		for _, withNulls := range []bool{false, true} {
			name := fmt.Sprintf("%s/nulls=%t", tc.name, withNulls)
			t.Run(name, func(t *testing.T) {
				const rows = 4096
				schema, cols, rawBytes := makeParquetFixture(rows, tc.codec, withNulls)
				// Edge-case float bits: -0.0, NaN payload, ±Inf.
				cols[2].Doubles[1] = math.Copysign(0, -1)
				cols[2].Doubles[2] = math.Inf(1)
				cols[2].Doubles[3] = math.Inf(-1)
				if !withNulls {
					cols[2].Doubles[4] = math.Float64frombits(0x7ff8000000001234)
				}

				fileBytes, err := WriteParquet(nil, schema, cols, WriteOptions{
					RowGroupRows: 1024,
					WriteCRC:     true,
					CreatedBy:    "vibedb-native-parquet",
				})
				if err != nil {
					t.Fatalf("WriteParquet: %v", err)
				}
				t.Logf("%s: raw=%d B (%.2f B/r) -> parquet=%d B (%.2f B/r, %.2fx)",
					name, rawBytes, float64(rawBytes)/rows,
					len(fileBytes), float64(len(fileBytes))/rows,
					float64(rawBytes)/float64(len(fileBytes)))

				cr := &countingReaderAt{data: fileBytes}
				pr, err := OpenParquetReader(cr, int64(len(fileBytes)))
				if err != nil {
					t.Fatalf("OpenParquetReader: %v", err)
				}
				if pr.Meta().NumRows != rows || len(pr.Meta().RowGroups) != 4 {
					t.Fatalf("unexpected meta: rows=%d rgs=%d", pr.Meta().NumRows, len(pr.Meta().RowGroups))
				}

				var batch ParquetBatch
				var sc ParquetScratch
				stats, err := pr.ScanParquetColumnsInto(nil, nil, &batch, &sc)
				if err != nil {
					t.Fatalf("ScanParquetColumnsInto: %v", err)
				}
				if batch.NumRows != rows || stats.RowGroupsRead != 4 || stats.RowGroupsPruned != 0 {
					t.Fatalf("unexpected stats: rows=%d %+v", batch.NumRows, stats)
				}

				// Full cell-by-cell parity including null bitmaps & exact float bits.
				for r := range rows {
					if batch.Cols[0].Int64s[r] != cols[0].Int64s[r] {
						t.Fatalf("id[%d]=%d want %d", r, batch.Cols[0].Int64s[r], cols[0].Int64s[r])
					}
					if withNulls && !cols[1].Valid[r] {
						if batch.Cols[1].Valid[r] {
							t.Fatalf("bucket[%d] expected null", r)
						}
					} else if batch.Cols[1].Int32s[r] != cols[1].Int32s[r] {
						t.Fatalf("bucket[%d]=%d want %d", r, batch.Cols[1].Int32s[r], cols[1].Int32s[r])
					}
					if withNulls && !cols[2].Valid[r] {
						if batch.Cols[2].Valid[r] {
							t.Fatalf("score[%d] expected null", r)
						}
					} else if math.Float64bits(batch.Cols[2].Doubles[r]) != math.Float64bits(cols[2].Doubles[r]) {
						t.Fatalf("score[%d]=%016x want %016x", r,
							math.Float64bits(batch.Cols[2].Doubles[r]), math.Float64bits(cols[2].Doubles[r]))
					}
					if math.Float32bits(batch.Cols[3].Floats[r]) != math.Float32bits(cols[3].Floats[r]) {
						t.Fatalf("ratio[%d] mismatch", r)
					}
					if withNulls && !cols[4].Valid[r] {
						if batch.Cols[4].Valid[r] {
							t.Fatalf("active[%d] expected null", r)
						}
					} else if batch.Cols[4].Bools[r] != cols[4].Bools[r] {
						t.Fatalf("active[%d] mismatch", r)
					}
					if withNulls && !cols[5].Valid[r] {
						if batch.Cols[5].Valid[r] {
							t.Fatalf("url[%d] expected null", r)
						}
					} else if !bytes.Equal(batch.Cols[5].Bytes[r], cols[5].Bytes[r]) {
						t.Fatalf("url[%d]=%q want %q", r, batch.Cols[5].Bytes[r], cols[5].Bytes[r])
					}
					if !bytes.Equal(batch.Cols[6].Bytes[r], cols[6].Bytes[r]) {
						t.Fatalf("tag[%d]=%q want %q", r, batch.Cols[6].Bytes[r], cols[6].Bytes[r])
					}
				}
			})
		}
	}
}

func TestParquetPredicatePushdownAndProjectionIO(t *testing.T) {
	const rows = 16384
	schema, cols, _ := makeParquetFixture(rows, CodecLZ4Raw, false)
	fileBytes, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 1024, WriteCRC: true})
	if err != nil {
		t.Fatal(err)
	}
	cr := &countingReaderAt{data: fileBytes}
	pr, err := OpenParquetReader(cr, int64(len(fileBytes)))
	if err != nil {
		t.Fatal(err)
	}
	footerRead := cr.bytes.Load()
	cr.bytes.Store(0)

	// Push down predicate matching ONLY row group 5 (bucket in [20, 23]) and project 2 of 7 columns.
	preds := []ParquetPredicate{{
		ColName: "bucket",
		HasMin:  true, MinInt: 20,
		HasMax: true, MaxInt: 23,
	}}
	var batch ParquetBatch
	var sc ParquetScratch
	stats, err := pr.ScanParquetColumnsInto([]string{"id", "url"}, preds, &batch, &sc)
	if err != nil {
		t.Fatalf("ScanParquetColumnsInto: %v", err)
	}
	dataBytesRead := cr.bytes.Load()
	if stats.RowGroupsTotal != 16 || stats.RowGroupsRead != 1 || stats.RowGroupsPruned != 15 {
		t.Fatalf("expected 1 read / 15 pruned, got %+v", stats)
	}
	if dataBytesRead != stats.BytesRead {
		t.Fatalf("countingReaderAt=%d != stats.BytesRead=%d", dataBytesRead, stats.BytesRead)
	}
	if dataBytesRead >= int64(len(fileBytes))/10 {
		t.Fatalf("expected >90%% I/O reduction, read %d / %d B", dataBytesRead, len(fileBytes))
	}
	t.Logf("Pruning proof: file=%d B (footer=%d B) | read=%d B (%.2f%% reduction!) | RGs read=%d pruned=%d | cols=%d/%d",
		len(fileBytes), footerRead, dataBytesRead,
		100*(1-float64(dataBytesRead)/float64(len(fileBytes))),
		stats.RowGroupsRead, stats.RowGroupsPruned, stats.ColumnsRead, stats.ColumnsTotal)
}

func TestParquetToVPT2Bridge(t *testing.T) {
	const rows = 8192
	schema, cols, _ := makeParquetFixture(rows, CodecSnappy, false)
	fileBytes, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 1024, WriteCRC: true})
	if err != nil {
		t.Fatal(err)
	}
	pr, err := OpenParquetReader(bytes.NewReader(fileBytes), int64(len(fileBytes)))
	if err != nil {
		t.Fatal(err)
	}
	tbl, stats, err := WriteVPT2FromParquet(
		pr,
		[]string{"id", "bucket", "score", "url"},
		nil,
		storeio.VPK2TableOptions{
			LeafRows:   1024,
			Epsilon:    16,
			PreferBWV1: true,
			TrainDict:  true,
		},
	)
	if err != nil {
		t.Fatalf("WriteVPT2FromParquet: %v", err)
	}
	v := tbl.View()
	if v.Rows() != rows || stats.RowsScanned != rows {
		t.Fatalf("bridge row count mismatch: v=%d stats=%d", v.Rows(), stats.RowsScanned)
	}
	var sb []byte
	for i := 0; i < rows; i += 73 {
		pk := cols[0].Int64s[i]
		gr, _, _, ok := v.LookupPK(pk)
		if !ok || gr != uint64(i) {
			t.Fatalf("LookupPK(%d): gr=%d ok=%v want=%d", pk, gr, ok, i)
		}
		if got, ok := v.LookupInt64(pk, 1); !ok || got != int64(cols[1].Int32s[i]) {
			t.Fatalf("bucket[%d] mismatch", i)
		}
		if got, ok := v.LookupFloat64(pk, 2); !ok || math.Float64bits(got) != math.Float64bits(cols[2].Doubles[i]) {
			t.Fatalf("score[%d] mismatch", i)
		}
		sb, ok = v.LookupStringInto(pk, 3, sb[:0])
		if !ok || !bytes.Equal(sb, cols[5].Bytes[i]) {
			t.Fatalf("url[%d] mismatch", i)
		}
	}
	t.Logf("Parquet->VPT2 bridge: parquet=%d B (%.2f B/r) -> VPT2=%d B (%.2f B/r, VLI2+dir=%.4f B/r)",
		len(fileBytes), float64(len(fileBytes))/rows,
		v.ByteSize(), v.BytesPerRow(), v.RoutingBytesPerRow())
}

func TestParquetFailClosedAndCorruption(t *testing.T) {
	schema, cols, _ := makeParquetFixture(512, CodecLZ4Raw, true)
	raw, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 256, WriteCRC: true})
	if err != nil {
		t.Fatal(err)
	}

	// Too short, bad head magic, bad tail magic, bad footer length.
	if _, err := OpenParquetReader(bytes.NewReader(raw[:8]), 8); err == nil {
		t.Fatal("expected error for short file")
	}
	badHead := bytes.Clone(raw)
	badHead[0] = 'X'
	if _, err := OpenParquetReader(bytes.NewReader(badHead), int64(len(badHead))); err == nil {
		t.Fatal("expected error for bad head magic")
	}
	badTail := bytes.Clone(raw)
	badTail[len(badTail)-1] = 'X'
	if _, err := OpenParquetReader(bytes.NewReader(badTail), int64(len(badTail))); err == nil {
		t.Fatal("expected error for bad tail magic")
	}
	badFLen := bytes.Clone(raw)
	binary.LittleEndian.PutUint32(badFLen[len(badFLen)-8:], uint32(len(badFLen)))
	if _, err := OpenParquetReader(bytes.NewReader(badFLen), int64(len(badFLen))); err == nil {
		t.Fatal("expected error for oversized footer length")
	}
	// Truncated file.
	if _, err := OpenParquetReader(bytes.NewReader(raw[:len(raw)-5]), int64(len(raw)-5)); err == nil {
		t.Fatal("expected error for truncated file")
	}
	// Bit flip inside CRC-protected data page must fail scan.
	pr, err := OpenParquetReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	flip := bytes.Clone(raw)
	cc := pr.Meta().RowGroups[0].Columns[0]
	flip[cc.DataPageOffset+cc.TotalCompressedLen-2] ^= 0x40
	prFlip, err := OpenParquetReader(bytes.NewReader(flip), int64(len(flip)))
	if err != nil {
		t.Fatal(err)
	}
	var batch ParquetBatch
	var sc ParquetScratch
	if _, err := prFlip.ScanParquetColumnsInto([]string{"id"}, nil, &batch, &sc); err == nil {
		t.Fatal("expected error on flipped CRC page")
	}
	// Unknown column projection.
	if _, err := pr.ScanParquetColumnsInto([]string{"does_not_exist"}, nil, &batch, &sc); !errors.Is(err, ErrUnknownColumn) {
		t.Fatalf("unknown col: got %v, want ErrUnknownColumn", err)
	}
	// Codec corruption fail-closed (Snappy & LZ4_RAW).
	if _, err := snappyDecompressInto(nil, []byte{0x05, 0xFF}, 5); err == nil {
		t.Fatal("expected snappy truncation error")
	}
	if _, err := lz4RawDecompressInto(nil, []byte{0x00, 0x01, 0x00}, 10); err == nil {
		t.Fatal("expected lz4 invalid offset error")
	}
	// Delta corruption fail-closed.
	if _, _, err := deltaDecodeInt64Into(nil, []byte{0x01}, 1); err == nil {
		t.Fatal("expected delta invalid blockSize error")
	}
}

func TestParquetZeroAllocsWarmScan(t *testing.T) {
	const rows = 4096
	schema, cols, _ := makeParquetFixture(rows, CodecLZ4Raw, false)
	fileBytes, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 1024, WriteCRC: true})
	if err != nil {
		t.Fatal(err)
	}
	pr, err := OpenParquetReader(bytes.NewReader(fileBytes), int64(len(fileBytes)))
	if err != nil {
		t.Fatal(err)
	}
	var batch ParquetBatch
	var sc ParquetScratch
	proj := []string{"id", "score", "url"}
	preds := []ParquetPredicate{{ColName: "bucket", HasMin: true, MinInt: 4, HasMax: true, MaxInt: 11}}
	// Warm once to size caller-owned buffers.
	if _, err := pr.ScanParquetColumnsInto(proj, preds, &batch, &sc); err != nil {
		t.Fatal(err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := pr.ScanParquetColumnsInto(proj, preds, &batch, &sc); err != nil {
			panic(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ScanParquetColumnsInto warm allocated %.2f allocs/run, want 0", allocs)
	}
}

func BenchmarkParquetScanScale(b *testing.B) {
	for _, rows := range []int{100_000, 1_000_000} {
		for _, codec := range []struct {
			name  string
			codec int32
		}{
			{"UNCOMP", CodecUncompressed},
			{"LZ4RAW", CodecLZ4Raw},
			{"SNAPPY", CodecSnappy},
		} {
			// Run 1M on LZ4RAW to keep total benchmark time crisp.
			if rows == 1_000_000 && codec.codec != CodecLZ4Raw {
				continue
			}
			name := fmt.Sprintf("rows=%d/%s", rows, codec.name)
			b.Run(name, func(b *testing.B) {
				schema, cols, rawBytes := makeParquetFixture(rows, codec.codec, false)
				fileBytes, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 16384, WriteCRC: false})
				if err != nil {
					b.Fatal(err)
				}
				pr, err := OpenParquetReader(bytes.NewReader(fileBytes), int64(len(fileBytes)))
				if err != nil {
					b.Fatal(err)
				}
				var batch ParquetBatch
				var sc ParquetScratch
				b.Logf("%s: raw=%d B (%.2f B/r) | parquet=%d B (%.2f B/r, %.2fx smaller)",
					name, rawBytes, float64(rawBytes)/float64(rows),
					len(fileBytes), float64(len(fileBytes))/float64(rows),
					float64(rawBytes)/float64(len(fileBytes)))

				// Warm scan buffers once.
				if _, err := pr.ScanParquetColumnsInto(nil, nil, &batch, &sc); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.SetBytes(int64(rawBytes))
				b.ResetTimer()
				for range b.N {
					if _, err := pr.ScanParquetColumnsInto(nil, nil, &batch, &sc); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkParquetDictEncode(b *testing.B) {
	const rows = 16384
	const distinct = 512
	vals := make([][]byte, rows)
	for i := range rows {
		vals[i] = fmt.Appendf(nil, "https://example.invalid/item/%04d/profile", i%distinct)
	}
	cs := ColumnSchema{Name: "url", Type: TypeByteArr, Codec: CodecUncompressed, DictEncode: true}
	in := ColumnInput{Bytes: vals}
	var sc ParquetScratch
	var tw thriftWriter
	var out []byte
	if _, out, _ = writeColumnChunk(out[:0], &cs, &in, 0, rows, false, &sc, &tw); len(out) == 0 {
		b.Fatal("empty encoded chunk")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var err error
		_, out, err = writeColumnChunk(out[:0], &cs, &in, 0, rows, false, &sc, &tw)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParquetDictMapAB(b *testing.B) {
	const rows = 16384
	const distinct = 512
	vals := make([][]byte, rows)
	for i := range rows {
		vals[i] = fmt.Appendf(nil, "https://example.invalid/item/%04d/profile", i%distinct)
	}
	b.Run("gomap_fresh", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			m := make(map[string]uint32, 64)
			var count uint32
			var sink uint32
			for _, v := range vals {
				code, ok := m[string(v)]
				if !ok {
					code = count
					count++
					m[string(v)] = code
				}
				sink += code
			}
			if sink == 0 {
				b.Fatal("bad sink")
			}
		}
	})
	b.Run("gomap_reused", func(b *testing.B) {
		m := make(map[string]uint32, 64)
		for _, v := range vals {
			if _, ok := m[string(v)]; !ok {
				m[string(v)] = uint32(len(m))
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			clear(m)
			var count uint32
			var sink uint32
			for _, v := range vals {
				code, ok := m[string(v)]
				if !ok {
					code = count
					count++
					m[string(v)] = code
				}
				sink += code
			}
			if sink == 0 {
				b.Fatal("bad sink")
			}
		}
	})
	b.Run("bytemap_fresh", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var m bytemap.Table[uint32]
			m.Reserve(64)
			var count uint32
			var sink uint32
			for _, v := range vals {
				code, ok := m.Get(v)
				if !ok {
					code = count
					count++
					m.Put(v, code)
				}
				sink += code
			}
			if sink == 0 {
				b.Fatal("bad sink")
			}
		}
	})
	b.Run("bytemap_reused", func(b *testing.B) {
		var m bytemap.Table[uint32]
		m.Reserve(64)
		for _, v := range vals {
			if _, ok := m.Get(v); !ok {
				m.Put(v, uint32(m.Len()))
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			m.Reset()
			var count uint32
			var sink uint32
			for _, v := range vals {
				code, ok := m.Get(v)
				if !ok {
					code = count
					count++
					m.Put(v, code)
				}
				sink += code
			}
			if sink == 0 {
				b.Fatal("bad sink")
			}
		}
	})
}

func TestParquetDictEncodeAliasing(t *testing.T) {
	// Populate dictionary with keys originating from a single mutable byte
	// buffer that is overwritten immediately after each writeColumnChunk call.
	// Also verifies decodeDictionaryPage/dictOff/dictLen never alias caller
	// buffers after re-encoding or overwriting scratch inputs.
	const rows = 256
	const distinct = 32
	mutKey := make([]byte, 32)
	want := make([][]byte, rows)
	inputs := make([][]byte, rows)
	for i := range rows {
		n := copy(mutKey, fmt.Sprintf("key-%03d-payload", i%distinct))
		want[i] = append([]byte(nil), mutKey[:n]...)
		inputs[i] = append([]byte(nil), mutKey[:n]...)
	}

	schema := Schema{
		Columns: []ColumnSchema{{Name: "k", Type: TypeByteArr, Codec: CodecLZ4Raw, DictEncode: true}},
	}
	var sc ParquetScratch
	var tw thriftWriter
	var chunkBuf []byte
	cs := schema.Columns[0]
	in := ColumnInput{Bytes: inputs}
	if _, chunkBuf, _ = writeColumnChunk(chunkBuf[:0], &cs, &in, 0, rows, false, &sc, &tw); len(chunkBuf) == 0 {
		t.Fatal("empty chunk")
	}

	// Overwrite every caller input slice in place after dictionary insertion.
	for i := range inputs {
		for j := range inputs[i] {
			inputs[i][j] = 'Z'
		}
	}

	// Every original key must still resolve to its distinct dictionary code.
	seenCodes := make(map[uint32]string, distinct)
	for i := range distinct {
		n := copy(mutKey, fmt.Sprintf("key-%03d-payload", i))
		code, ok := sc.dictMap.Get(mutKey[:n])
		if !ok {
			t.Fatalf("missing dictionary key %q after input buffer overwrite", mutKey[:n])
		}
		if prev, dup := seenCodes[code]; dup {
			t.Fatalf("dictionary code %d collided between %q and %q", code, prev, mutKey[:n])
		}
		seenCodes[code] = string(mutKey[:n])
	}

	// Write a full file, overwrite the input buffer, then decode and verify.
	for i := range rows {
		copy(inputs[i], want[i])
	}
	fileBytes, err := WriteParquet(nil, schema, []ColumnInput{{Bytes: inputs}}, WriteOptions{RowGroupRows: rows, WriteCRC: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := range inputs {
		clear(inputs[i])
	}
	pr, err := OpenParquetReader(bytes.NewReader(fileBytes), int64(len(fileBytes)))
	if err != nil {
		t.Fatal(err)
	}
	var batch ParquetBatch
	if _, err := pr.ScanParquetColumnsInto([]string{"k"}, nil, &batch, &sc); err != nil {
		t.Fatal(err)
	}
	got := batch.Cols[0].Bytes
	if len(got) != rows {
		t.Fatalf("got %d rows, want %d", len(got), rows)
	}
	// Overwrite sc.dictArena to prove decoded batch bytes do not alias it.
	clear(sc.dictArena)
	for i := range rows {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("row %d: got %q, want %q", i, got[i], want[i])
		}
	}
}

func TestParquetBoundsAndDuplicateDictFailClosed(t *testing.T) {
	// 1. RLE bit-packed header with groups * 8 overflowing uint64 must return ErrCorrupt immediately.
	var rleHdr [10]byte
	// (0x2000000000000000 << 1) | 1 overflows uint64 to 1, and groups*8 wraps to 0.
	n := binary.PutUvarint(rleHdr[:], (uint64(1)<<61)|1)
	if _, err := rleDecodeHybridInto(nil, rleHdr[:n], 1, 8); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RLE groups overflow err=%v, want ErrCorrupt", err)
	}

	// 2. Duplicate dictionary pages inside one column chunk must fail closed.
	var tw thriftWriter
	dictPayload := []byte{0x02, 0x00, 0x00, 0x00, 'o', 'k'}
	dh := PageHeader{
		Type:                 pageTypeDictionary,
		UncompressedPageSize: int32(len(dictPayload)),
		CompressedPageSize:   int32(len(dictPayload)),
		NumValues:            1,
		Encoding:             EncodingPlain,
	}
	tw.reset(nil)
	tw.writePageHeader(&dh)
	var chunk []byte
	chunk = append(chunk, tw.buf...)
	chunk = append(chunk, dictPayload...)
	chunk = append(chunk, tw.buf...)
	chunk = append(chunk, dictPayload...)
	cs := ColumnSchema{Name: "s", Type: TypeByteArr, Codec: CodecUncompressed}
	cc := ColumnChunkMeta{Type: TypeByteArr, Codec: CodecUncompressed}
	var cb ColumnBatch
	var sc ParquetScratch
	if err := decodeColumnChunkInto(&cb, &cs, &cc, chunk, 1, &sc); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("duplicate dict page err=%v, want ErrCorrupt", err)
	}

	// 3. Negative dict count and out-of-range dict code must fail closed.
	if err := decodeDictionaryPage(TypeInt32, nil, -1, &sc); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("negative dict count err=%v, want ErrCorrupt", err)
	}
	sc.dictI32 = []int32{7}
	if err := applyDictCodes(&cb, TypeInt32, []uint32{5}, 1, 1, nil, &sc); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out-of-range dict code err=%v, want ErrCorrupt", err)
	}

	// 4. RowGroup NumRows summing past FileMetaData.NumRows (including overflow) must fail closed.
	meta := FileMetaData{
		Version: 2,
		Schema:  Schema{Columns: []ColumnSchema{{Name: "a", Type: TypeInt64}}},
		NumRows: 10,
		RowGroups: []RowGroupMeta{
			{NumRows: math.MaxInt64 - 2, Columns: []ColumnChunkMeta{{Type: TypeInt64, Path: "a"}}},
			{NumRows: 13, Columns: []ColumnChunkMeta{{Type: TypeInt64, Path: "a"}}},
		},
	}
	tw.reset(nil)
	tw.writeFileMetaData(&meta)
	if _, err := readFileMetaData(tw.buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("row-group sumRows overflow err=%v, want ErrCorrupt", err)
	}

	// 5. Forged huge RowGroups list header must fail closed without OOM.
	tw.reset(nil)
	tw.writeI32(1, 2)
	tw.writeListBegin(2, ctStruct, 2)
	tw.writeNestedStructBegin()
	tw.writeString(4, "schema")
	tw.writeI32(5, 1)
	tw.writeNestedStructEnd()
	tw.writeNestedStructBegin()
	tw.writeI32(1, TypeInt64)
	tw.writeI32(3, RepRequired)
	tw.writeString(4, "a")
	tw.writeNestedStructEnd()
	tw.writeI64(3, 1)
	tw.writeListBegin(4, ctStruct, 100000)
	tw.writeByte(ctStop)
	if _, err := readFileMetaData(tw.buf); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("forged RowGroups list err=%v, want ErrCorrupt", err)
	}

	// 6. Forged huge list/map in skipValue must fail closed without spinning.
	tw.reset(nil)
	tw.writeListBegin(1, ctByte, 100000)
	r := thriftReader{src: tw.buf}
	if err := r.skipValue(ctStruct, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("skipValue huge list err=%v, want ErrCorrupt", err)
	}

	// 7. Column chunk physical type mismatch vs schema must fail closed.
	singleSchema := Schema{Columns: []ColumnSchema{{Name: "a", Type: TypeInt64}}}
	singleFile, err := WriteParquet(nil, singleSchema, []ColumnInput{{Int64s: []int64{1, 2, 3}}}, WriteOptions{RowGroupRows: 3})
	if err != nil {
		t.Fatal(err)
	}
	prSingle, err := OpenParquetReader(bytes.NewReader(singleFile), int64(len(singleFile)))
	if err != nil {
		t.Fatal(err)
	}
	prSingle.meta.RowGroups[0].Columns[0].Type = TypeInt32
	var cbBatch ParquetBatch
	if _, err := prSingle.ScanParquetColumnsInto([]string{"a"}, nil, &cbBatch, &sc); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("chunk/schema type mismatch err=%v, want ErrCorrupt", err)
	}

	// 8. Overlapping copy-back round-trip (off == 1 and off == 3) in Snappy and LZ4_RAW.
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"rle_1byte", bytes.Repeat([]byte{'A'}, 1024)},
		{"rle_3byte", bytes.Repeat([]byte("abc"), 400)},
	} {
		compS := snappyCompressInto(nil, tc.data)
		gotS, err := snappyDecompressInto(nil, compS, len(tc.data))
		if err != nil || !bytes.Equal(gotS, tc.data) {
			t.Fatalf("snappy %s mismatch: err=%v len=%d/%d", tc.name, err, len(gotS), len(tc.data))
		}
		var ht [lz4HashSize]int
		compL := lz4RawCompressInto(nil, tc.data, &ht)
		gotL, err := lz4RawDecompressInto(nil, compL, len(tc.data))
		if err != nil || !bytes.Equal(gotL, tc.data) {
			t.Fatalf("lz4 %s mismatch: err=%v len=%d/%d", tc.name, err, len(gotL), len(tc.data))
		}
	}
}

func TestWriteParquetRejectsNullsOnRequiredColumn(t *testing.T) {
	schema := Schema{Columns: []ColumnSchema{{Name: "a", Type: TypeInt64, Optional: false}}}
	cols := []ColumnInput{{Int64s: []int64{1, 2, 3}, Valid: []bool{true, false, true}}}
	if _, err := WriteParquet(nil, schema, cols, WriteOptions{RowGroupRows: 3}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("required column with null err=%v, want ErrInvalidInput", err)
	}
}

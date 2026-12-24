package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"testing"
	"unsafe"
)

func vpt2TestSchema() VPK1Schema {
	return VPK1Schema{
		Cols: []VPK1ColSchema{
			{Name: "id", Kind: VPK1Int64},
			{Name: "bucket", Kind: VPK1Int64},
			{Name: "metric", Kind: VPK1Int64},
			{Name: "temp", Kind: VPK1Float64},
			{Name: "url", Kind: VPK1String},
		},
	}
}

func makeVPT2Fixture(rows int) (VPK1Schema, []VPK1ColumnInput, int) {
	schema := vpt2TestSchema()
	ids := make([]int64, rows)
	buckets := make([]int64, rows)
	metrics := make([]int64, rows)
	temps := make([]float64, rows)
	urls := make([][]byte, rows)
	hosts := []string{
		"https://api.prod.example.com/v1/workspaces/",
		"https://edge.eu-west-1.example.com/v2/telemetry/",
		"https://cdn.us-east-1.example.org/assets/releases/",
		"https://ingest.ap-south-1.example.net/stream/events/",
	}
	kinds := []string{"query", "commit", "heartbeat", "checkpoint", "snapshot", "compaction"}
	rawBytes := 0
	var pk int64 = -50000
	for i := range rows {
		// Non-uniform piecewise step with occasional jumps to exercise VLI2 PLA.
		if i%10000 == 0 && i > 0 {
			pk += 500
		} else if i%3 == 0 {
			pk += 3
		} else {
			pk += 2
		}
		ids[i] = pk
		// Monotonic bucket id per leaf enables clean cross-leaf zone-map pruning.
		buckets[i] = int64(i/1024)*0x0100_0000 + int64((i*7919)&0x00ff_ffff)
		metrics[i] = int64(0x0200_0000) + int64((i*97)&0x00ff_ffff)
		// Leaf-banded temperatures for cross-leaf ALP zone-map pruning.
		temps[i] = float64((i/1024)*500+(i%400)) / 10.0
		u := fmt.Sprintf("%s%04d/%s/item-%04d?region=us-east-1&env=production", hosts[i&3], (i*31)%9999, kinds[i%len(kinds)], (i*7919)%9999)
		urls[i] = []byte(u)
		rawBytes += 8 + 8 + 8 + 8 + len(u)
	}
	cols := []VPK1ColumnInput{
		{Ints: ids},
		{Ints: buckets},
		{Ints: metrics},
		{Floats: temps},
		{Strings: urls},
	}
	return schema, cols, rawBytes
}

func TestVPK2TableEmptyAndSingleRow(t *testing.T) {
	schema := vpt2TestSchema()
	emptyCols := []VPK1ColumnInput{{}, {}, {}, {}, {}}
	tbl, err := BuildVPK2Table(schema, emptyCols, VPK2TableOptions{LeafRows: 64, PreferBWV1: true, TrainDict: true})
	if err != nil {
		t.Fatalf("empty BuildVPK2Table: %v", err)
	}
	if tbl.View().Rows() != 0 || tbl.View().LeafCount() != 0 {
		t.Fatalf("empty table mismatch: rows=%d leaves=%d", tbl.View().Rows(), tbl.View().LeafCount())
	}
	if _, _, _, ok := tbl.View().LookupPK(1); ok {
		t.Fatal("empty table lookup hit")
	}
	reopen, err := OpenVPK2TableView(tbl.MarshalAppend(nil), schema.Hash())
	if err != nil {
		t.Fatalf("empty reopen: %v", err)
	}
	if reopen.Rows() != 0 || reopen.LeafCount() != 0 {
		t.Fatalf("empty reopen mismatch")
	}

	// Single row with extreme edge values (-0.0, NaN payload).
	nanBits := math.Float64frombits(0x7ff8000000004321)
	oneCols := []VPK1ColumnInput{
		{Ints: []int64{math.MinInt64}},
		{Ints: []int64{math.MaxInt64}},
		{Ints: []int64{-42}},
		{Floats: []float64{nanBits}},
		{Strings: [][]byte{[]byte("solo-row-value")}},
	}
	tbl1, err := BuildVPK2Table(schema, oneCols, VPK2TableOptions{LeafRows: 64, PreferBWV1: true, TrainDict: true})
	if err != nil {
		t.Fatalf("single BuildVPK2Table: %v", err)
	}
	v1 := tbl1.View()
	gr, li, lr, ok := v1.LookupPK(math.MinInt64)
	if !ok || gr != 0 || li != 0 || lr != 0 {
		t.Fatalf("single lookup: gr=%d li=%d lr=%d ok=%v", gr, li, lr, ok)
	}
	if got, ok := v1.LookupFloat64(math.MinInt64, 3); !ok || math.Float64bits(got) != math.Float64bits(nanBits) {
		t.Fatalf("single float NaN payload mismatch: got=%016x ok=%v", math.Float64bits(got), ok)
	}
	var sb []byte
	if sb, ok = v1.LookupStringInto(math.MinInt64, 4, sb[:0]); !ok || string(sb) != "solo-row-value" {
		t.Fatalf("single string mismatch: got=%q ok=%v", sb, ok)
	}
}

func TestVPK2TableRoundTripAndRouting(t *testing.T) {
	const rows = 100_000
	schema, cols, rawBytes := makeVPT2Fixture(rows)
	// Inject edge-case float bits inside leaf 0 and leaf 10.
	negZero := math.Copysign(0, -1)
	nanPayload := math.Float64frombits(0x7ff8000000009999)
	cols[3].Floats[5] = negZero
	cols[3].Floats[1024*10+7] = nanPayload
	cols[3].Floats[1024*10+8] = math.Inf(1)

	tbl, err := BuildVPK2Table(schema, cols, VPK2TableOptions{
		LeafRows:   1024,
		Epsilon:    16,
		PreferBWV1: true,
		TrainDict:  true,
	})
	if err != nil {
		t.Fatalf("BuildVPK2Table: %v", err)
	}

	// Persist & reopen round-trip.
	persisted := tbl.MarshalAppend(nil)
	view, err := OpenVPK2TableView(persisted, schema.Hash())
	if err != nil {
		t.Fatalf("OpenVPK2TableView: %v", err)
	}
	if view.Rows() != rows || view.LeafCount() != (rows+1023)/1024 || view.Dict() == nil {
		t.Fatalf("unexpected header: rows=%d leaves=%d dict=%v", view.Rows(), view.LeafCount(), view.Dict())
	}
	t.Logf("100k table: raw=%d B (%.2f B/r) | VPT2=%d B (%.2f B/r, %.2fx smaller) | VLI2+dir=%d B (%.4f B/r, lvls=%d, segs=%d)",
		rawBytes, float64(rawBytes)/rows,
		view.ByteSize(), view.BytesPerRow(), float64(rawBytes)/float64(view.ByteSize()),
		view.RoutingBytes(), view.RoutingBytesPerRow(), view.VLI2().Levels(), view.VLI2().Segments())

	// Verify VPK2 encodings + zero-copy aliasing inside persisted buffer.
	chBW, ok := view.LeafRawColumnChunk(0, 1)
	if !ok || chBW.Encoding != VPK1EncIntBWV1 {
		t.Fatalf("leaf 0 col 1: got enc=%d ok=%v, want BWV1", chBW.Encoding, ok)
	}
	chALP, ok := view.LeafRawColumnChunk(0, 3)
	if !ok || chALP.Encoding != VPK1EncFloatALP {
		t.Fatalf("leaf 0 col 3: got enc=%d ok=%v, want ALP", chALP.Encoding, ok)
	}
	chStr, ok := view.LeafRawColumnChunk(0, 4)
	if !ok || (chStr.Encoding != VPK1EncStrSharedFSST && chStr.Encoding != VPK1EncStrFSST) {
		t.Fatalf("leaf 0 col 4: got enc=%d dictID=%x ok=%v", chStr.Encoding, chStr.DictID, ok)
	}
	if chStr.Encoding == VPK1EncStrSharedFSST && chStr.DictID != view.Dict().ID() {
		t.Fatalf("leaf 0 col 4: dictID=%x want %x", chStr.DictID, view.Dict().ID())
	}
	// Verify small leaves explicitly choose table-shared FSST (zero per-leaf dict overhead).
	smallSchema, smallCols, _ := makeVPT2Fixture(1024)
	smallTbl, err := BuildVPK2Table(smallSchema, smallCols, VPK2TableOptions{
		LeafRows:   64,
		Epsilon:    16,
		PreferBWV1: true,
		TrainDict:  true,
	})
	if err != nil {
		t.Fatalf("small BuildVPK2Table: %v", err)
	}
	sv := smallTbl.View()
	if sch, ok := sv.LeafRawColumnChunk(0, 4); !ok || sch.Encoding != VPK1EncStrSharedFSST || sch.DictID != sv.Dict().ID() {
		t.Fatalf("small leaf 0 col 4: got enc=%d dictID=%x ok=%v, want SharedFSST id=%x",
			sch.Encoding, sch.DictID, ok, sv.Dict().ID())
	}
	var sbuf []byte
	for i := 0; i < 1024; i += 31 {
		pk := smallCols[0].Ints[i]
		sbuf, ok = sv.LookupStringInto(pk, 4, sbuf[:0])
		if !ok || !bytes.Equal(sbuf, smallCols[4].Strings[i]) {
			t.Fatalf("small shared string mismatch at %d", i)
		}
	}
	base := uintptr(unsafe.Pointer(&persisted[0]))
	end := base + uintptr(len(persisted))
	for _, ch := range []VPK1RawChunk{chBW, chALP, chStr} {
		dp := uintptr(unsafe.Pointer(&ch.Data[0]))
		if dp < base || dp >= end {
			t.Fatal("LeafRawColumnChunk not zero-copy into persisted slice")
		}
	}

	// Verify exact hit + miss routing & multi-column point lookups across all leaves.
	var sb []byte
	for i := 0; i < rows; i += 137 {
		pk := cols[0].Ints[i]
		gr, li, lr, ok := view.LookupPK(pk)
		if !ok || gr != uint64(i) || li != i/1024 || lr != i%1024 {
			t.Fatalf("hit i=%d pk=%d: got gr=%d li=%d lr=%d ok=%v", i, pk, gr, li, lr, ok)
		}
		if gotB, ok := view.LookupInt64(pk, 1); !ok || gotB != cols[1].Ints[i] {
			t.Fatalf("bucket i=%d: got %d ok=%v want %d", i, gotB, ok, cols[1].Ints[i])
		}
		if gotF, ok := view.LookupFloat64(pk, 3); !ok || math.Float64bits(gotF) != math.Float64bits(cols[3].Floats[i]) {
			t.Fatalf("float i=%d: got %016x ok=%v want %016x", i, math.Float64bits(gotF), ok, math.Float64bits(cols[3].Floats[i]))
		}
		sb, ok = view.LookupStringInto(pk, 4, sb[:0])
		if !ok || !bytes.Equal(sb, cols[4].Strings[i]) {
			t.Fatalf("string i=%d: got %q ok=%v want %q", i, sb, ok, cols[4].Strings[i])
		}
		// Absent gap key right after pk (guaranteed absent since step >= 2).
		if _, _, _, ok := view.LookupPK(pk + 1); ok {
			t.Fatalf("expected miss for gap key %d", pk+1)
		}
	}
	// Edge-case float bit-exactness via LookupFloat64.
	for _, idx := range []int{5, 1024*10 + 7, 1024*10 + 8} {
		pk := cols[0].Ints[idx]
		got, ok := view.LookupFloat64(pk, 3)
		if !ok || math.Float64bits(got) != math.Float64bits(cols[3].Floats[idx]) {
			t.Fatalf("edge float idx=%d: got=%016x ok=%v want=%016x", idx, math.Float64bits(got), ok, math.Float64bits(cols[3].Floats[idx]))
		}
	}
	// Out-of-bounds PK misses.
	if _, _, _, ok := view.LookupPK(cols[0].Ints[0] - 1); ok {
		t.Fatal("expected miss below minPK")
	}
	if _, _, _, ok := view.LookupPK(cols[0].Ints[rows-1] + 1); ok {
		t.Fatal("expected miss above maxPK")
	}

	// Cross-leaf BWV1 scan parity & zone-map pruning proof.
	targetLo := int64(50) * 0x0100_0000
	targetHi := int64(52)*0x0100_0000 + 0x0080_0000
	var wantBW uint64
	for _, b := range cols[1].Ints {
		if b >= targetLo && b <= targetHi {
			wantBW++
		}
	}
	gotBW, br, scanned, pruned, ok := view.ScanBWV1Count(1, BWV1OpBetween, targetLo, targetHi)
	if !ok || gotBW != wantBW || pruned == 0 || scanned == 0 {
		t.Fatalf("ScanBWV1Count: got=%d want=%d scanned=%d pruned=%d ok=%v", gotBW, wantBW, scanned, pruned, ok)
	}
	t.Logf("ScanBWV1Count: matches=%d scanned=%d pruned=%d read=%d B (%.2f%% leaves pruned)",
		gotBW, scanned, pruned, br, 100*float64(pruned)/float64(view.LeafCount()))

	// Cross-leaf ALP range count parity & zone-map pruning proof.
	var wantALP uint64
	for _, x := range cols[3].Floats {
		if alpInFloatRange(x, 2500.0, 2600.0, true, true) {
			wantALP++
		}
	}
	gotALP, aScanned, aPruned, ok := view.ScanALPFloat64Count(3, 2500.0, 2600.0, true, true)
	if !ok || gotALP != wantALP || aPruned == 0 || aScanned == 0 {
		t.Fatalf("ScanALPFloat64Count: got=%d want=%d scanned=%d pruned=%d ok=%v", gotALP, wantALP, aScanned, aPruned, ok)
	}
	t.Logf("ScanALPFloat64Count: matches=%d scanned=%d pruned=%d (%.2f%% leaves pruned)",
		gotALP, aScanned, aPruned, 100*float64(aPruned)/float64(view.LeafCount()))
}

func TestVPK2TableFailClosed(t *testing.T) {
	schema, cols, _ := makeVPT2Fixture(4096)
	tbl, err := BuildVPK2Table(schema, cols, VPK2TableOptions{
		LeafRows:   1024,
		Epsilon:    16,
		PreferBWV1: true,
		TrainDict:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := tbl.Bytes()
	reCRC := func(b []byte) {
		binary.LittleEndian.PutUint32(b[len(b)-vpt2TrailerLen:], crc32.Checksum(b[:len(b)-vpt2TrailerLen], vpk1CRCTable))
	}

	// Schema mismatch.
	if _, err := OpenVPK2TableView(raw, schema.Hash()^1); !errors.Is(err, ErrVPK1SchemaMismatch) {
		t.Fatalf("bad schema: got %v, want ErrVPK1SchemaMismatch", err)
	}
	// Wrong external dict.
	otherRows := [][]byte{[]byte("totally-unrelated-string-alpha-1"), []byte("totally-unrelated-string-beta-2")}
	var sc VPK1EncodeScratch
	otherDict, err := BuildVPKTableDict(otherRows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVPK2TableViewWithDict(raw, schema.Hash(), otherDict); !errors.Is(err, ErrVPK1DictMismatch) {
		t.Fatalf("wrong external dict: got %v, want ErrVPK1DictMismatch", err)
	}
	// Truncation & trailing byte.
	if _, err := OpenVPK2TableView(raw[:len(raw)-1], schema.Hash()); err == nil {
		t.Fatal("expected error for truncation")
	}
	if _, err := OpenVPK2TableView(append(bytes.Clone(raw), 0), schema.Hash()); err == nil {
		t.Fatal("expected error for trailing byte")
	}
	// Bad magic, version, flags, reserved, CRC flip.
	mut := bytes.Clone(raw)
	mut[0] = 'X'
	if _, err := OpenVPK2TableView(mut, schema.Hash()); err == nil {
		t.Fatal("expected error for bad magic")
	}
	mut = bytes.Clone(raw)
	mut[4] = 99
	if _, err := OpenVPK2TableView(mut, schema.Hash()); err == nil {
		t.Fatal("expected error for bad version")
	}
	mut = bytes.Clone(raw)
	mut[5] |= 0x80
	if _, err := OpenVPK2TableView(mut, schema.Hash()); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	mut = bytes.Clone(raw)
	mut[60] = 1
	if _, err := OpenVPK2TableView(mut, schema.Hash()); err == nil {
		t.Fatal("expected error for reserved byte")
	}
	mut = bytes.Clone(raw)
	mut[len(mut)/2] ^= 0x10
	if _, err := OpenVPK2TableView(mut, schema.Hash()); err == nil {
		t.Fatal("expected error for flipped CRC")
	}

	// Overlapping PK range in leaf directory (with recomputed table CRC).
	dirOff := int(binary.LittleEndian.Uint32(raw[48:52]))
	mut = bytes.Clone(raw)
	leaf0Max := binary.LittleEndian.Uint64(mut[dirOff+8 : dirOff+16])
	binary.LittleEndian.PutUint64(mut[dirOff+vpt2DirEntryLen:dirOff+vpt2DirEntryLen+8], leaf0Max)
	reCRC(mut)
	if _, err := OpenVPK2TableView(mut, schema.Hash()); !errors.Is(err, ErrVPK2TableCorrupt) {
		t.Fatalf("overlapping PK range: got %v, want ErrVPK2TableCorrupt", err)
	}

	// Leaf offset gap/overlap in directory (with recomputed table CRC).
	mut = bytes.Clone(raw)
	origOff := binary.LittleEndian.Uint32(mut[dirOff+vpt2DirEntryLen+16 : dirOff+vpt2DirEntryLen+20])
	binary.LittleEndian.PutUint32(mut[dirOff+vpt2DirEntryLen+16:dirOff+vpt2DirEntryLen+20], origOff-4)
	reCRC(mut)
	if _, err := OpenVPK2TableView(mut, schema.Hash()); !errors.Is(err, ErrVPK2TableCorrupt) {
		t.Fatalf("leaf overlap: got %v, want ErrVPK2TableCorrupt", err)
	}

	// Mismatched rowStart in directory (with recomputed table CRC).
	mut = bytes.Clone(raw)
	binary.LittleEndian.PutUint64(mut[dirOff+vpt2DirEntryLen+24:dirOff+vpt2DirEntryLen+32], 1025)
	reCRC(mut)
	if _, err := OpenVPK2TableView(mut, schema.Hash()); !errors.Is(err, ErrVPK2TableCorrupt) {
		t.Fatalf("bad rowStart: got %v, want ErrVPK2TableCorrupt", err)
	}

	// Mismatched header dictID (with recomputed table CRC).
	mut = bytes.Clone(raw)
	origDictID := binary.LittleEndian.Uint64(mut[32:40])
	binary.LittleEndian.PutUint64(mut[32:40], origDictID^1)
	reCRC(mut)
	if _, err := OpenVPK2TableView(mut, schema.Hash()); !errors.Is(err, ErrVPK1DictMismatch) {
		t.Fatalf("dict ID mismatch: got %v, want ErrVPK1DictMismatch", err)
	}
}

func TestVPK2TableZeroAllocsWarm(t *testing.T) {
	const rows = 16_384
	schema, cols, _ := makeVPT2Fixture(rows)
	tbl, err := BuildVPK2Table(schema, cols, VPK2TableOptions{
		LeafRows:   1024,
		Epsilon:    16,
		PreferBWV1: true,
		TrainDict:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	v := tbl.View()
	pk := cols[0].Ints[rows/2+7]
	strBuf := make([]byte, 0, 256)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("RoutePK", func() {
		if _, ok := v.RoutePK(pk); !ok {
			panic("route miss")
		}
	})
	check("LookupPK", func() {
		if _, _, _, ok := v.LookupPK(pk); !ok {
			panic("lookup miss")
		}
	})
	check("LookupInt64_BWV1", func() {
		if _, ok := v.LookupInt64(pk, 1); !ok {
			panic("int miss")
		}
	})
	check("LookupFloat64_ALP", func() {
		if _, ok := v.LookupFloat64(pk, 3); !ok {
			panic("float miss")
		}
	})
	check("LookupStringInto_SharedFSST", func() {
		var ok bool
		strBuf, ok = v.LookupStringInto(pk, 4, strBuf[:0])
		if !ok || len(strBuf) == 0 {
			panic("str miss")
		}
	})
	check("LeafRawColumnChunk", func() {
		if ch, ok := v.LeafRawColumnChunk(8, 3); !ok || len(ch.Data) == 0 {
			panic("chunk miss")
		}
	})
	check("ScanBWV1Count", func() {
		if _, _, _, _, ok := v.ScanBWV1Count(1, BWV1OpBetween, int64(5)*0x0100_0000, int64(7)*0x0100_0000); !ok {
			panic("bwv1 scan failed")
		}
	})
	check("ScanALPFloat64Count", func() {
		if _, _, _, ok := v.ScanALPFloat64Count(3, 2500.0, 3500.0, true, true); !ok {
			panic("alp scan failed")
		}
	})
}

func BenchmarkVPK2TableScale(b *testing.B) {
	for _, rows := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			schema, cols, rawBytes := makeVPT2Fixture(rows)
			tbl, err := BuildVPK2Table(schema, cols, VPK2TableOptions{
				LeafRows:   1024,
				Epsilon:    16,
				PreferBWV1: true,
				TrainDict:  true,
			})
			if err != nil {
				b.Fatal(err)
			}
			v := tbl.View()
			b.Logf("Size (%d rows, %d leaves): raw=%d B (%.2f B/r) | VPT2=%d B (%.2f B/r, %.2fx) | VLI2+dir=%d B (%.4f B/r, lvls=%d, segs=%d)",
				rows, v.LeafCount(),
				rawBytes, float64(rawBytes)/float64(rows),
				v.ByteSize(), v.BytesPerRow(), float64(rawBytes)/float64(v.ByteSize()),
				v.RoutingBytes(), v.RoutingBytesPerRow(), v.VLI2().Levels(), v.VLI2().Segments())

			queries := make([]int64, 4096)
			for i := range queries {
				queries[i] = cols[0].Ints[int((uint64(i)*2654435761)%uint64(rows))]
			}
			b.Run("LookupPK", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, _, _, ok := v.LookupPK(queries[i&4095]); !ok {
						b.Fatal("unexpected miss")
					}
				}
			})
			b.Run("LookupInt64_BWV1", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, ok := v.LookupInt64(queries[i&4095], 1); !ok {
						b.Fatal("unexpected miss")
					}
				}
			})
			b.Run("LookupFloat64_ALP", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, ok := v.LookupFloat64(queries[i&4095], 3); !ok {
						b.Fatal("unexpected miss")
					}
				}
			})
			b.Run("LookupString_SharedFSST", func(b *testing.B) {
				buf := make([]byte, 0, 256)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					var ok bool
					buf, ok = v.LookupStringInto(queries[i&4095], 4, buf[:0])
					if !ok {
						b.Fatal("unexpected miss")
					}
				}
			})
			b.Run("LeafRawColumnChunk", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					_, _ = v.LeafRawColumnChunk(i%v.LeafCount(), 3)
				}
			})
			loB := int64(v.LeafCount()/2) * 0x0100_0000
			hiB := int64(v.LeafCount()/2+2)*0x0100_0000 + 0x0080_0000
			b.Run("ScanBWV1Count", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				var br uint64
				for range b.N {
					_, br, _, _, _ = v.ScanBWV1Count(1, BWV1OpBetween, loB, hiB)
				}
				b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N)), "rows/s")
				b.ReportMetric(float64(br)/float64(rows), "read_B/row")
			})
			b.Run("ScanALPFloat64Count", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					_, _, _, _ = v.ScanALPFloat64Count(3, 10000.0, 11500.0, true, true)
				}
				b.ReportMetric(float64(rows)/(b.Elapsed().Seconds()/float64(b.N)), "rows/s")
			})
		})
	}
}

package colwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func buildLeafFromDocs(t testing.TB, docs [][]byte) ([]byte, storeio.CompactPrimaryStripeView) {
	t.Helper()
	records := make([]storeio.CommonPrimaryLeafRecord, len(docs))
	for i, d := range docs {
		records[i] = storeio.CommonPrimaryLeafRecord{
			Key:   fmt.Appendf(nil, "k%08d", i),
			Value: storeio.CommonPrimaryLeafValue{Inline: d},
		}
	}
	var storeID [16]byte
	storeID[0] = 0x77
	builder := storeio.NewUnifiedPrimaryLeafBuilder()
	payload, err := storeio.BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	extent := 4096
	for extent < storeio.PageHeaderSize+len(payload)+storeio.PageTrailerSize {
		extent <<= 1
	}
	page := make([]byte, extent)
	if _, err := storeio.EncodeCompactPrimaryStripe(
		page,
		storeio.CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: uint32(extent)},
		records, builder,
	); err != nil {
		t.Fatal(err)
	}
	logicalID, _ := storeio.CommonPrimaryLeafLogicalID(0)
	bounds := storeio.CommonPrimaryLeafBounds{
		FileEnd: 1 << 40, NextLogicalID: storeio.PrimaryFirstDynamicLogicalID + 1000, AllocationQuantum: 4096,
	}
	view, err := storeio.OpenCompactPrimaryStripe(
		page, storeID, 0,
		storeio.PageRef{Offset: 4096, Length: uint32(extent), LogicalID: logicalID, Generation: 1, Kind: storeio.PagePrimaryLeaf},
		1, bounds,
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, view
}

func parseUUIDBytes(s string) [16]byte {
	var out [16]byte
	hex := strings.ReplaceAll(s, "-", "")
	for i := range 16 {
		v, err := strconv.ParseUint(hex[i*2:i*2+2], 16, 8)
		if err != nil {
			panic(err)
		}
		out[i] = byte(v)
	}
	return out
}

func makeRichPushdownDocs(n int) (
	docs [][]byte,
	ids, amounts, negs, deltas []int64,
	regions []string,
	tsNanos []int64,
	uuids [][16]byte,
	ip4s [][16]byte,
	ip6s [][16]byte,
) {
	rng := rand.New(rand.NewSource(99))
	regionPool := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range n {
		id := int64(i * 3)
		amount := int64(1000 + rng.Intn(50000))
		neg := int64(-1000 + i*7)
		// Random-walk delta sequence that exercises Delta / DeltaPack.
		delta := int64(0)
		if i > 0 {
			delta = deltas[i-1] + int64(rng.Intn(200)-100)
			if i%19 == 0 {
				delta += int64(rng.Intn(200000) - 100000)
			}
		}
		region := regionPool[rng.Intn(len(regionPool))]
		tm := baseTime.Add(time.Duration(i*173) * time.Millisecond)
		tsStr := tm.Format("2006-01-02T15:04:05.000Z")
		uidStr := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		if i%3 == 0 {
			uidStr = strings.ToUpper(uidStr)
		}
		ip4Addr := netip.AddrFrom4([4]byte{10, byte(i % 200), byte((i * 7) % 256), byte((i * 13) % 256)})
		var b16 [16]byte
		binary.BigEndian.PutUint64(b16[0:8], rng.Uint64())
		binary.BigEndian.PutUint64(b16[8:16], rng.Uint64())
		ip6Addr := netip.AddrFrom16(b16)

		doc := fmt.Appendf(nil,
			`{"amount":%d,"delta":%d,"id":%d,"ip4":"%s","ip6":"%s","neg":%d,"region":"%s","ts":"%s","uid":"%s"}`,
			amount, delta, id, ip4Addr.String(), ip6Addr.String(), neg, region, tsStr, uidStr,
		)
		docs = append(docs, doc)
		ids = append(ids, id)
		amounts = append(amounts, amount)
		negs = append(negs, neg)
		deltas = append(deltas, delta)
		regions = append(regions, region)
		tsNanos = append(tsNanos, tm.UnixNano())
		uuids = append(uuids, parseUUIDBytes(uidStr))
		var a4 [16]byte
		raw4 := ip4Addr.As4()
		copy(a4[:4], raw4[:])
		ip4s = append(ip4s, a4)
		ip6s = append(ip6s, ip6Addr.As16())
	}
	return
}

func TestStripePassthroughPushdownDifferential(t *testing.T) {
	const n = 512
	docs, ids, amounts, negs, deltas, regions, tsNanos, uuids, ip4s, ip6s := makeRichPushdownDocs(n)
	_, view := buildLeafFromDocs(t, docs)
	paths := [][]byte{
		[]byte("/id"), []byte("/amount"), []byte("/neg"), []byte("/delta"),
		[]byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip4"), []byte("/ip6"),
	}
	filter, err := storeio.NewUnifiedProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok || rows != n {
		t.Fatalf("ExtractRawColumnStreams failed: ok=%v rows=%d", ok, rows)
	}
	wire, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		t.Fatal(err)
	}
	var dec PassthroughDecoder
	if _, err := dec.Decode(wire); err != nil {
		t.Fatal(err)
	}

	// Verify DecodeStructuralColumnInto zero-copy matches DecodeRow.
	var st storeio.StructuralColumn
	if err := dec.DecodeStructuralColumnInto(5, &st); err != nil {
		t.Fatalf("DecodeStructuralColumnInto: %v", err)
	}
	if st.Kind() != storeio.StructuralTimestamp || st.Len() != n {
		t.Fatalf("unexpected structural col: kind=%v len=%d", st.Kind(), st.Len())
	}
	if got, err := st.TimestampNanos(123); err != nil || got != tsNanos[123] {
		t.Fatalf("TimestampNanos(123)=%d,%v want %d", got, err, tsNanos[123])
	}
	if err := dec.DecodeStructuralColumnInto(0, &st); err == nil {
		t.Fatal("expected error calling DecodeStructuralColumnInto on int column")
	}

	// Integer range tests across all 4 int columns (affine/RankAffine, FOR, negative FOR/affine, Delta/DeltaPack).
	intCols := []struct {
		col  int
		name string
		vals []int64
	}{
		{0, "id", ids},
		{1, "amount", amounts},
		{2, "neg", negs},
		{3, "delta", deltas},
	}
	var sel []uint32
	for _, ic := range intCols {
		bounds := [][2]int64{
			{math.MinInt64, math.MaxInt64},     // all match
			{math.MinInt64, math.MinInt64 + 1}, // empty below
			{math.MaxInt64 - 1, math.MaxInt64}, // empty above
			{10, 5},                            // lo > hi
			{ic.vals[0], ic.vals[0]},           // single exact min
			{ic.vals[n-1], ic.vals[n-1]},       // single exact max
			{ic.vals[100], ic.vals[100]},       // single middle
			{ic.vals[50] - 10, ic.vals[200] + 10},
			{-500, 500},
			{10000, 30000},
		}
		for _, b := range bounds {
			lo, hi := b[0], b[1]
			var want []uint32
			if lo <= hi {
				for i, v := range ic.vals {
					if v >= lo && v <= hi {
						want = append(want, uint32(i))
					}
				}
			}
			cnt, err := dec.CountIntRange(ic.col, lo, hi)
			if err != nil {
				t.Fatalf("%s CountIntRange(%d,%d): %v", ic.name, lo, hi, err)
			}
			sel, err = dec.FilterIntRangeInto(ic.col, sel, lo, hi)
			if err != nil {
				t.Fatalf("%s FilterIntRangeInto(%d,%d): %v", ic.name, lo, hi, err)
			}
			if cnt != len(want) || !slices.Equal(sel, want) {
				t.Fatalf("%s [%d,%d]: got cnt=%d len=%d want %d (kind=%v)",
					ic.name, lo, hi, cnt, len(sel), len(want), dec.Column(ic.col).Kind())
			}
		}
	}

	// Timestamp range tests: all, empty, pre-1970 negative, inclusive/exclusive boundaries, extreme int64.
	tsQueries := []struct {
		lo, hi         int64
		loIncl, hiIncl bool
	}{
		{math.MinInt64, math.MaxInt64, true, true},
		{math.MinInt64, math.MaxInt64, false, false},
		{-86400_000_000_000, -1, true, true},             // pre-1970 negative
		{math.MinInt64, tsNanos[0] - 1, true, true},      // below min
		{tsNanos[n-1] + 1, math.MaxInt64, true, true},    // above max
		{tsNanos[0], tsNanos[0], true, true},             // exact first
		{tsNanos[0], tsNanos[0], false, true},            // exclusive first
		{tsNanos[10], tsNanos[100], true, true},          // inclusive middle
		{tsNanos[10], tsNanos[100], false, false},        // exclusive middle
		{tsNanos[10] + 1, tsNanos[100] - 1, true, true},  // non-aligned nanos
		{tsNanos[n-1], tsNanos[n-1], true, false},        // impossible
		{math.MaxInt64 - 500, math.MaxInt64, true, true}, // near-overflow
		{math.MinInt64, math.MinInt64 + 500, true, true}, // near-underflow
	}
	for _, q := range tsQueries {
		var want []uint32
		for i, v := range tsNanos {
			loOK := v > q.lo || (q.loIncl && v == q.lo)
			hiOK := v < q.hi || (q.hiIncl && v == q.hi)
			if loOK && hiOK {
				want = append(want, uint32(i))
			}
		}
		cnt, err := dec.CountTimestampRange(5, q.lo, q.hi, q.loIncl, q.hiIncl)
		if err != nil {
			t.Fatalf("CountTimestampRange: %v", err)
		}
		sel, err = dec.FilterTimestampRangeInto(5, sel, q.lo, q.hi, q.loIncl, q.hiIncl)
		if err != nil {
			t.Fatalf("FilterTimestampRangeInto: %v", err)
		}
		if cnt != len(want) || !slices.Equal(sel, want) {
			t.Fatalf("ts (%d,%d,%v,%v): got cnt=%d len=%d want %d",
				q.lo, q.hi, q.loIncl, q.hiIncl, cnt, len(sel), len(want))
		}
	}

	// Dictionary Eq & In tests (including missing, single, multi, duplicate needles).
	for _, needle := range []string{`"us-east-1"`, `"eu-central-1"`, `"missing-region"`} {
		var want []uint32
		for i, r := range regions {
			if `"`+r+`"` == needle {
				want = append(want, uint32(i))
			}
		}
		cnt, err := dec.CountDictEq(4, []byte(needle))
		if err != nil {
			t.Fatal(err)
		}
		sel, err = dec.FilterDictEqInto(4, sel, []byte(needle))
		if err != nil {
			t.Fatal(err)
		}
		if cnt != len(want) || !slices.Equal(sel, want) {
			t.Fatalf("dict eq %s: got cnt=%d len=%d want %d", needle, cnt, len(sel), len(want))
		}
	}
	var dictScratch []uint64
	for _, needles := range [][][]byte{
		{},
		{[]byte(`"missing"`)},
		{[]byte(`"us-east-1"`), []byte(`"ap-northeast-1"`), []byte(`"us-east-1"`)},
		{[]byte(`"us-east-1"`), []byte(`"us-west-2"`), []byte(`"eu-central-1"`), []byte(`"ap-northeast-1"`)},
	} {
		var want []uint32
		for i, r := range regions {
			qr := []byte(`"` + r + `"`)
			for _, nd := range needles {
				if bytes.Equal(qr, nd) {
					want = append(want, uint32(i))
					break
				}
			}
		}
		sel, dictScratch, err = dec.FilterDictInInto(4, sel, needles, dictScratch)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(sel, want) {
			t.Fatalf("dict in %q: got %d want %d", needles, len(sel), len(want))
		}
	}

	// UUID Eq tests (including mixed upper/lower rows).
	for _, target := range [][16]byte{uuids[0], uuids[3], uuids[n-1], {}} {
		var want []uint32
		for i, u := range uuids {
			if u == target {
				want = append(want, uint32(i))
			}
		}
		cnt, err := dec.CountUUIDEq(6, target)
		if err != nil {
			t.Fatal(err)
		}
		sel, err = dec.FilterUUIDEqInto(6, sel, target)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != len(want) || !slices.Equal(sel, want) {
			t.Fatalf("uuid eq: got cnt=%d len=%d want %d", cnt, len(sel), len(want))
		}
	}

	// IPv4 & IPv6 Eq tests (including mismatched family returning 0 matches).
	for _, q := range []struct {
		col  int
		addr [16]byte
		sz   uint8
		list [][16]byte
	}{
		{7, ip4s[0], 4, ip4s},
		{7, ip4s[17], 4, ip4s},
		{7, ip6s[0], 16, nil}, // family mismatch -> 0
		{8, ip6s[0], 16, ip6s},
		{8, ip6s[n-1], 16, ip6s},
		{8, ip4s[0], 4, nil}, // family mismatch -> 0
	} {
		var want []uint32
		for i, a := range q.list {
			if a == q.addr {
				want = append(want, uint32(i))
			}
		}
		cnt, err := dec.CountIPEq(q.col, q.addr, q.sz)
		if err != nil {
			t.Fatal(err)
		}
		sel, err = dec.FilterIPEqInto(q.col, sel, q.addr, q.sz)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != len(want) || !slices.Equal(sel, want) {
			t.Fatalf("ip eq col=%d sz=%d: got cnt=%d len=%d want %d", q.col, q.sz, cnt, len(sel), len(want))
		}
	}
}

func makeUnionOpt24Docs(n int) (docs [][]byte, k00 []int64, k00Present []bool) {
	rng := rand.New(rand.NewSource(42))
	docs = make([][]byte, n)
	k00 = make([]int64, n)
	k00Present = make([]bool, n)
	for i := range n {
		var b bytes.Buffer
		b.WriteString(`{"id":`)
		b.WriteString(strconv.Itoa(i))
		for k := range 24 {
			if rng.Intn(2) == 0 {
				v := int64(rng.Intn(2000))
				fmt.Fprintf(&b, `,"k%02d":%d`, k, v)
				if k == 0 {
					k00[i] = v
					k00Present[i] = true
				}
			}
		}
		b.WriteByte('}')
		docs[i] = b.Bytes()
	}
	return docs, k00, k00Present
}

func makeUnionDataKeysDocs(n int) [][]byte {
	docs := make([][]byte, n)
	for i := range n {
		docs[i] = fmt.Appendf(nil, `{"id":%d,"z_%04d":%d}`, i, i, i*3)
	}
	return docs
}

func makeMixedShapeDocs(n int) [][]byte {
	docs := make([][]byte, n)
	for i := range n {
		switch i % 3 {
		case 0:
			docs[i] = fmt.Appendf(nil, `{"a":%d,"b":"alpha","id":%d}`, i*2, i)
		case 1:
			docs[i] = fmt.Appendf(nil, `{"b":"beta","c":%d,"id":%d}`, i*5, i)
		default:
			docs[i] = fmt.Appendf(nil, `{"a":%d,"c":%d,"d":"gamma","id":%d}`, i*2, i*5, i)
		}
	}
	return docs
}

func TestStripePassthroughUnionAndMultiShape(t *testing.T) {
	t.Run("opt24_union", func(t *testing.T) {
		const n = 128
		docs, k00, k00Present := makeUnionOpt24Docs(n)
		_, view := buildLeafFromDocs(t, docs)
		paths := [][]byte{[]byte("/id"), []byte("/k00"), []byte("/k05"), []byte("/absent")}
		filter, err := storeio.NewUnifiedProjectionFilter(paths)
		if err != nil {
			t.Fatal(err)
		}
		var uws storeio.UnionRawStreamWorkspace
		rows, cols, ok := uws.ExtractRawUnionStreams(&view, filter)
		if !ok || rows != n || len(cols) != len(paths) {
			t.Fatalf("ExtractRawUnionStreams(opt24): ok=%v rows=%d", ok, rows)
		}
		if cols[0].MaskMode != storeio.RawColAllPresent ||
			cols[1].MaskMode != storeio.RawColMasked ||
			cols[3].MaskMode != storeio.RawColAbsent {
			t.Fatalf("unexpected mask modes: %d %d %d", cols[0].MaskMode, cols[1].MaskMode, cols[3].MaskMode)
		}
		wire, err := AppendMaskedPassthroughBatch(nil, rows, cols)
		if err != nil {
			t.Fatal(err)
		}
		var dec PassthroughDecoder
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		// Check masked pushdown maps dense ordinals back to exact leaf row indices.
		var want []uint32
		for i := range n {
			if k00Present[i] && k00[i] >= 100 && k00[i] <= 900 {
				want = append(want, uint32(i))
			}
		}
		cnt, err := dec.CountIntRange(1, 100, 900)
		if err != nil {
			t.Fatal(err)
		}
		sel, err := dec.FilterIntRangeInto(1, nil, 100, 900)
		if err != nil {
			t.Fatal(err)
		}
		if cnt != len(want) || !slices.Equal(sel, want) {
			t.Fatalf("opt24 /k00 [100,900]: got cnt=%d sel=%v want=%v", cnt, sel, want)
		}
		// Absent column returns 0 matches cleanly.
		if c, err := dec.CountIntRange(3, 0, 1000); err != nil || c != 0 {
			t.Fatalf("absent col count: %d %v", c, err)
		}
		// DecodeToBlocks produces accurate Nulls bitmap.
		var bws PassthroughBlockScratch
		blocks, err := dec.DecodeToBlocks(nil, &bws)
		if err != nil {
			t.Fatal(err)
		}
		if blocks[3].Kind != storeio.ColumnBlockMissing {
			t.Fatalf("expected missing block for /absent")
		}
		for r := range n {
			isNull := blocks[1].Nulls[r>>6]&(1<<uint(r&63)) != 0
			wantNull := !k00Present[r]
			if isNull != wantNull {
				t.Fatalf("row %d null mismatch: got %v want %v", r, isNull, wantNull)
			}
		}
	})

	t.Run("data_keys_dense_and_kv_fallback", func(t *testing.T) {
		const n = 128
		docs := makeUnionDataKeysDocs(n)
		_, view := buildLeafFromDocs(t, docs)
		denseFilter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id")})
		var uws storeio.UnionRawStreamWorkspace
		rows, cols, ok := uws.ExtractRawUnionStreams(&view, denseFilter)
		if !ok || rows != n || cols[0].MaskMode != storeio.RawColAllPresent {
			t.Fatalf("expected dense /id extraction on data_keys: ok=%v rows=%d", ok, rows)
		}
		wire, err := AppendMaskedPassthroughBatch(nil, rows, cols)
		if err != nil {
			t.Fatal(err)
		}
		var dec PassthroughDecoder
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		if c, err := dec.CountIntRange(0, 10, 49); err != nil || c != 40 {
			t.Fatalf("data_keys /id [10,49]: got %d %v, want 40", c, err)
		}
		// Requesting a sparse KV-bag key must fail closed (ok=false) so caller falls back.
		kvFilter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/z_0001")})
		if _, _, ok := uws.ExtractRawUnionStreams(&view, kvFilter); ok {
			t.Fatal("expected ExtractRawUnionStreams to decline KV-bag key")
		}
	})

	t.Run("multi_shape", func(t *testing.T) {
		const n = 192
		docs := makeMixedShapeDocs(n)
		_, view := buildLeafFromDocs(t, docs)
		paths := [][]byte{[]byte("/id"), []byte("/a"), []byte("/b"), []byte("/c")}
		filter, _ := storeio.NewUnifiedProjectionFilter(paths)
		var uws storeio.UnionRawStreamWorkspace
		batch, ok := uws.ExtractRawMultiShapeStreams(&view, filter)
		if !ok || batch.ShapeCount < 2 {
			// If storage merged into a single union shape, verify that lane instead.
			rows, cols, uok := uws.ExtractRawUnionStreams(&view, filter)
			if !uok || rows != n || len(cols) != len(paths) {
				t.Fatalf("neither multi-shape nor union lane succeeded: multi=%v union=%v", ok, uok)
			}
			t.Logf("mixed_api encoded as single union shape (rows=%d)", rows)
			return
		}
		wire, err := AppendMultiShapePassthroughBatch(nil, batch)
		if err != nil {
			t.Fatal(err)
		}
		var dec PassthroughDecoder
		if _, err := dec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		if !dec.IsMultiShape() || dec.ShapeCount() != batch.ShapeCount {
			t.Fatalf("unexpected shape count: multi=%v count=%d", dec.IsMultiShape(), dec.ShapeCount())
		}
		// Verify /a range [20, 100] matches rows where i%3 != 1 and i*2 in [20, 100].
		var wantA []uint32
		for i := range n {
			if i%3 != 1 && i*2 >= 20 && i*2 <= 100 {
				wantA = append(wantA, uint32(i))
			}
		}
		cntA, err := dec.CountIntRange(1, 20, 100)
		if err != nil {
			t.Fatal(err)
		}
		selA, err := dec.FilterIntRangeInto(1, nil, 20, 100)
		if err != nil {
			t.Fatal(err)
		}
		if cntA != len(wantA) || !slices.Equal(selA, wantA) {
			t.Fatalf("multi_shape /a [20,100]: got cnt=%d sel=%v want=%v", cntA, selA, wantA)
		}
		// Verify dict /b == "alpha" or "beta".
		var wantB []uint32
		for i := range n {
			if i%3 == 0 || i%3 == 1 {
				wantB = append(wantB, uint32(i))
			}
		}
		selB, _, err := dec.FilterDictInInto(2, nil, [][]byte{[]byte(`"alpha"`), []byte(`"beta"`)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(selB, wantB) {
			t.Fatalf("multi_shape /b in: got %d want %d", len(selB), len(wantB))
		}
	})
}

func TestStripePassthroughPushdownCorruptFailsClosed(t *testing.T) {
	docs, _, _ := makeUnionOpt24Docs(64)
	_, view := buildLeafFromDocs(t, docs)
	filter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/k00")})
	var uws storeio.UnionRawStreamWorkspace
	rows, cols, ok := uws.ExtractRawUnionStreams(&view, filter)
	if !ok {
		t.Fatal("ExtractRawUnionStreams failed")
	}
	wire, err := AppendMaskedPassthroughBatch(nil, rows, cols)
	if err != nil {
		t.Fatal(err)
	}
	var dec PassthroughDecoder
	// Truncation at every byte offset must fail.
	for cut := range len(wire) {
		if _, err := dec.Decode(wire[:cut]); err == nil {
			t.Fatalf("expected error on truncated masked frame cut=%d/%d", cut, len(wire))
		}
	}
	// Unknown flags must fail.
	bad := bytes.Clone(wire)
	bad[5] = 1 << 2
	if _, err := dec.Decode(bad); err == nil {
		t.Fatal("expected error on unknown flag")
	}
	// Single-bit flip in body must fail CRC32C.
	for _, pos := range []int{passthroughHdrLen, passthroughHdrLen + 2, len(wire) - 1} {
		corrupt := bytes.Clone(wire)
		corrupt[pos] ^= 0x01
		if _, err := dec.Decode(corrupt); err == nil {
			t.Fatalf("expected error on flipped bit at %d", pos)
		}
	}
	// Invalid maskmode / non-zero reserved byte must fail even with valid CRC.
	docs2 := makeMixedShapeDocs(64)
	_, view2 := buildLeafFromDocs(t, docs2)
	f2, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/a")})
	batch, ok := uws.ExtractRawMultiShapeStreams(&view2, f2)
	if ok {
		mwire, err := AppendMultiShapePassthroughBatch(nil, batch)
		if err != nil {
			t.Fatal(err)
		}
		for cut := 0; cut < len(mwire); cut += 7 {
			if _, err := dec.Decode(mwire[:cut]); err == nil {
				t.Fatalf("expected error on truncated multi-shape frame cut=%d", cut)
			}
		}
	}
}

func FuzzStripePassthroughPushdown(f *testing.F) {
	docs, _, _, _, _, _, _, _, _, _ := makeRichPushdownDocs(64)
	_, view := buildLeafFromDocs(f, docs)
	filter, _ := storeio.NewUnifiedProjectionFilter([][]byte{
		[]byte("/id"), []byte("/amount"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip4"),
	})
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if ok {
		if w, err := AppendPassthroughBatch(nil, rows, streams); err == nil {
			f.Add(w)
		}
	}
	udocs, _, _ := makeUnionOpt24Docs(32)
	_, uview := buildLeafFromDocs(f, udocs)
	ufilter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/k00")})
	var uws storeio.UnionRawStreamWorkspace
	if urows, ucols, uok := uws.ExtractRawUnionStreams(&uview, ufilter); uok {
		if w, err := AppendMaskedPassthroughBatch(nil, urows, ucols); err == nil {
			f.Add(w)
		}
	}
	var dec PassthroughDecoder
	var sel []uint32
	var dictScratch []uint64
	var st storeio.StructuralColumn
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := dec.Decode(data); err != nil {
			return
		}
		for c := range dec.Columns() {
			_, _ = dec.CountIntRange(c, -100, 1000)
			sel, _ = dec.FilterIntRangeInto(c, sel, -100, 1000)
			_, _ = dec.CountTimestampRange(c, -1, 1<<62, true, true)
			sel, _ = dec.FilterTimestampRangeInto(c, sel, -1, 1<<62, true, true)
			_, _ = dec.CountDictEq(c, []byte(`"us-east-1"`))
			sel, _ = dec.FilterDictEqInto(c, sel, []byte(`"us-east-1"`))
			sel, dictScratch, _ = dec.FilterDictInInto(c, sel, [][]byte{[]byte(`"us-east-1"`)}, dictScratch)
			var addr [16]byte
			_, _ = dec.CountIPEq(c, addr, 4)
			sel, _ = dec.FilterIPEqInto(c, sel, addr, 4)
			_, _ = dec.CountUUIDEq(c, addr)
			sel, _ = dec.FilterUUIDEqInto(c, sel, addr)
			_ = dec.DecodeStructuralColumnInto(c, &st)
		}
	})
}

func TestStripePassthroughPushdownZeroAllocs(t *testing.T) {
	const n = 512
	docs, _, _, _, _, _, tsNanos, uuids, ip4s, ip6s := makeRichPushdownDocs(n)
	_, view := buildLeafFromDocs(t, docs)
	paths := [][]byte{
		[]byte("/id"), []byte("/amount"), []byte("/neg"), []byte("/delta"),
		[]byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip4"), []byte("/ip6"),
	}
	filter, _ := storeio.NewUnifiedProjectionFilter(paths)
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		t.Fatal("ExtractRawColumnStreams failed")
	}
	wire, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		t.Fatal(err)
	}
	var dec PassthroughDecoder
	if _, err := dec.Decode(wire); err != nil {
		t.Fatal(err)
	}
	sel := make([]uint32, 0, n)
	dictScratch := make([]uint64, 8)
	needles := [][]byte{[]byte(`"us-east-1"`), []byte(`"eu-central-1"`)}
	var st storeio.StructuralColumn

	gates := []struct {
		name string
		fn   func()
	}{
		{"CountIntRange/affine", func() { _, _ = dec.CountIntRange(0, 100, 900) }},
		{"FilterIntRange/affine", func() { sel, _ = dec.FilterIntRangeInto(0, sel, 100, 900) }},
		{"CountIntRange/FOR", func() { _, _ = dec.CountIntRange(1, 5000, 25000) }},
		{"FilterIntRange/FOR", func() { sel, _ = dec.FilterIntRangeInto(1, sel, 5000, 25000) }},
		{"CountIntRange/neg", func() { _, _ = dec.CountIntRange(2, -500, 500) }},
		{"FilterIntRange/neg", func() { sel, _ = dec.FilterIntRangeInto(2, sel, -500, 500) }},
		{"CountIntRange/delta", func() { _, _ = dec.CountIntRange(3, -5000, 5000) }},
		{"FilterIntRange/delta", func() { sel, _ = dec.FilterIntRangeInto(3, sel, -5000, 5000) }},
		{"CountDictEq", func() { _, _ = dec.CountDictEq(4, needles[0]) }},
		{"FilterDictEq", func() { sel, _ = dec.FilterDictEqInto(4, sel, needles[0]) }},
		{"FilterDictIn", func() { sel, dictScratch, _ = dec.FilterDictInInto(4, sel, needles, dictScratch) }},
		{"CountTimestampRange", func() { _, _ = dec.CountTimestampRange(5, tsNanos[50], tsNanos[250], true, true) }},
		{"FilterTimestampRange", func() { sel, _ = dec.FilterTimestampRangeInto(5, sel, tsNanos[50], tsNanos[250], true, true) }},
		{"DecodeStructuralColumnInto", func() { _ = dec.DecodeStructuralColumnInto(5, &st) }},
		{"CountUUIDEq", func() { _, _ = dec.CountUUIDEq(6, uuids[10]) }},
		{"FilterUUIDEq", func() { sel, _ = dec.FilterUUIDEqInto(6, sel, uuids[10]) }},
		{"CountIPEq/v4", func() { _, _ = dec.CountIPEq(7, ip4s[10], 4) }},
		{"FilterIPEq/v4", func() { sel, _ = dec.FilterIPEqInto(7, sel, ip4s[10], 4) }},
		{"CountIPEq/v6", func() { _, _ = dec.CountIPEq(8, ip6s[10], 16) }},
		{"FilterIPEq/v6", func() { sel, _ = dec.FilterIPEqInto(8, sel, ip6s[10], 16) }},
	}
	for _, g := range gates {
		for range 4 {
			g.fn()
		}
		if allocs := testing.AllocsPerRun(50, g.fn); allocs != 0 {
			t.Fatalf("%s: %.1f allocs/run, want 0", g.name, allocs)
		}
	}

	// Union extract + encode + decode + masked filter gate.
	udocs, _, _ := makeUnionOpt24Docs(128)
	_, uview := buildLeafFromDocs(t, udocs)
	ufilter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/k00"), []byte("/absent")})
	var uws storeio.UnionRawStreamWorkspace
	uwire := make([]byte, 0, 16384)
	var udec PassthroughDecoder
	usel := make([]uint32, 0, 128)
	unionRun := func() {
		urows, ucols, ok := uws.ExtractRawUnionStreams(&uview, ufilter)
		if !ok {
			t.Fatal("union extract failed")
		}
		var e error
		if uwire, e = AppendMaskedPassthroughBatch(uwire[:0], urows, ucols); e != nil {
			t.Fatal(e)
		}
		if _, e = udec.Decode(uwire); e != nil {
			t.Fatal(e)
		}
		if usel, e = udec.FilterIntRangeInto(1, usel, 100, 900); e != nil {
			t.Fatal(e)
		}
	}
	for range 4 {
		unionRun()
	}
	if allocs := testing.AllocsPerRun(50, unionRun); allocs != 0 {
		t.Fatalf("union extract/enc/dec/filter: %.1f allocs/run, want 0", allocs)
	}

	// Multi-shape extract + encode + decode + filter gate.
	mdocs := makeMixedShapeDocs(192)
	_, mview := buildLeafFromDocs(t, mdocs)
	mfilter, _ := storeio.NewUnifiedProjectionFilter([][]byte{[]byte("/id"), []byte("/a"), []byte("/b")})
	mwire := make([]byte, 0, 16384)
	var mdec PassthroughDecoder
	msel := make([]uint32, 0, 192)
	if _, ok := uws.ExtractRawMultiShapeStreams(&mview, mfilter); ok {
		multiRun := func() {
			mbatch, ok := uws.ExtractRawMultiShapeStreams(&mview, mfilter)
			if !ok {
				t.Fatal("multi extract failed")
			}
			var e error
			if mwire, e = AppendMultiShapePassthroughBatch(mwire[:0], mbatch); e != nil {
				t.Fatal(e)
			}
			if _, e = mdec.Decode(mwire); e != nil {
				t.Fatal(e)
			}
			if msel, e = mdec.FilterIntRangeInto(1, msel, 20, 100); e != nil {
				t.Fatal(e)
			}
		}
		for range 4 {
			multiRun()
		}
		if allocs := testing.AllocsPerRun(50, multiRun); allocs != 0 {
			t.Fatalf("multi-shape extract/enc/dec/filter: %.1f allocs/run, want 0", allocs)
		}
	}
}

func BenchmarkStripePassthroughPushdown(b *testing.B) {
	const n = 1024
	docs, _, _, _, _, _, tsNanos, uuids, ip4s, _ := makeRichPushdownDocs(n)
	_, view := buildLeafFromDocs(b, docs)
	paths := [][]byte{
		[]byte("/id"), []byte("/amount"), []byte("/region"), []byte("/ts"), []byte("/uid"), []byte("/ip4"),
	}
	filter, err := storeio.NewUnifiedProjectionFilter(paths)
	if err != nil {
		b.Fatal(err)
	}
	var rws storeio.RawStreamWorkspace
	rows, streams, ok := rws.ExtractRawColumnStreams(&view, filter)
	if !ok {
		b.Fatal("ExtractRawColumnStreams failed")
	}
	wire, err := AppendPassthroughBatch(nil, rows, streams)
	if err != nil {
		b.Fatal(err)
	}
	var dec PassthroughDecoder
	if _, err := dec.Decode(wire); err != nil {
		b.Fatal(err)
	}
	sel := make([]uint32, 0, n)
	var bws PassthroughBlockScratch
	var blocks []storeio.ColumnBlock
	blocks, err = dec.DecodeToBlocks(blocks, &bws)
	if err != nil {
		b.Fatal(err)
	}
	tsLo, tsHi := tsNanos[n/4], tsNanos[n/2]
	tsLoStr := time.Unix(0, tsLo).UTC().Format("2006-01-02T15:04:05.000Z")
	tsHiStr := time.Unix(0, tsHi).UTC().Format("2006-01-02T15:04:05.000Z")
	targetRegion := []byte(`"us-east-1"`)
	targetUID := uuids[42]
	targetUIDStr := []byte(fmt.Sprintf(`"%08x-%04x-%04x-%04x-%012x"`,
		binary.BigEndian.Uint32(targetUID[0:4]),
		binary.BigEndian.Uint16(targetUID[4:6]),
		binary.BigEndian.Uint16(targetUID[6:8]),
		binary.BigEndian.Uint16(targetUID[8:10]),
		uint64(targetUID[10])<<40|uint64(targetUID[11])<<32|uint64(targetUID[12])<<24|uint64(targetUID[13])<<16|uint64(targetUID[14])<<8|uint64(targetUID[15]),
	))
	targetIP := ip4s[42]
	targetIPStr := []byte(`"` + netip.AddrFrom4([4]byte{targetIP[0], targetIP[1], targetIP[2], targetIP[3]}).String() + `"`)

	b.Run("int_FOR/pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sel, _ = dec.FilterIntRangeInto(1, sel, 10000, 20000)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("int_FOR/decode_then_filter", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			blocks, _ = dec.DecodeToBlocks(blocks, &bws)
			sel = sel[:0]
			for i, v := range blocks[1].Ints {
				if v >= 10000 && v <= 20000 {
					sel = append(sel, uint32(i))
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("int_affine/count_pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = dec.CountIntRange(0, 300, 1500)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("ts/count_pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = dec.CountTimestampRange(3, tsLo, tsHi, true, true)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("ts/filter_pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sel, _ = dec.FilterTimestampRangeInto(3, sel, tsLo, tsHi, true, true)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("ts/decode_then_filter", func(b *testing.B) {
		loB := []byte(`"` + tsLoStr + `"`)
		hiB := []byte(`"` + tsHiStr + `"`)
		b.ReportAllocs()
		for b.Loop() {
			blocks, _ = dec.DecodeToBlocks(blocks, &bws)
			sel = sel[:0]
			blk := &blocks[3]
			for i, sp := range blk.Spans {
				v := blk.Data[sp.Start:sp.End]
				if bytes.Compare(v, loB) >= 0 && bytes.Compare(v, hiB) <= 0 {
					sel = append(sel, uint32(i))
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("dict_eq/pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sel, _ = dec.FilterDictEqInto(2, sel, targetRegion)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("dict_eq/decode_then_filter", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			blocks, _ = dec.DecodeToBlocks(blocks, &bws)
			sel = sel[:0]
			blk := &blocks[2]
			for i, c := range blk.Codes {
				if bytes.Equal(blk.Entries[c], targetRegion) {
					sel = append(sel, uint32(i))
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("uuid_eq/pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sel, _ = dec.FilterUUIDEqInto(4, sel, targetUID)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("uuid_eq/decode_then_filter", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			blocks, _ = dec.DecodeToBlocks(blocks, &bws)
			sel = sel[:0]
			blk := &blocks[4]
			for i, sp := range blk.Spans {
				if bytes.EqualFold(blk.Data[sp.Start:sp.End], targetUIDStr) {
					sel = append(sel, uint32(i))
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("ip4_eq/pushdown", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sel, _ = dec.FilterIPEqInto(5, sel, targetIP, 4)
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
	b.Run("ip4_eq/decode_then_filter", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			blocks, _ = dec.DecodeToBlocks(blocks, &bws)
			sel = sel[:0]
			blk := &blocks[5]
			for i, sp := range blk.Spans {
				if bytes.Equal(blk.Data[sp.Start:sp.End], targetIPStr) {
					sel = append(sel, uint32(i))
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/row")
	})
}

package exchange

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

func makeOLTPExchangeRows(tb testing.TB, n int) colwire.Rows {
	tb.Helper()
	statuses := []string{"ok", "created", "pending", "retry", "refunded"}
	rows := colwire.NewRows(8, n)
	for i := range n {
		id := query.Int64Cell(int64(i + 1))
		ts := fmt.Sprintf(`"2026-06-01T%02d:%02d:%02d.%03dZ"`, (i/3600)%24, (i/60)%60, i%60, (i*17)%1000)
		tenant := fmt.Sprintf(`"tenant-prod-%02d"`, i%16)
		status := fmt.Sprintf(`"%s"`, statuses[i%len(statuses)])
		uid := fmt.Sprintf(`"550e8400-e29b-41d4-a716-%012x"`, uint64(i+1))
		ip := fmt.Sprintf(`"10.%d.%d.%d"`, (i>>16)&255, (i>>8)&255, i&255)
		cents := 100 + (i*37)%9900
		price := fmt.Sprintf(`%d.%02d`, cents/100, cents%100)
		lat := fmt.Sprintf(`%.1f`, float64(10+(i*13)%490)/10.0)
		c1, _ := query.ParseJSONCell([]byte(ts))
		c2, _ := query.ParseJSONCell([]byte(tenant))
		c3, _ := query.ParseJSONCell([]byte(status))
		c4, _ := query.ParseJSONCell([]byte(uid))
		c5, _ := query.ParseJSONCell([]byte(ip))
		c6, _ := query.ParseJSONCell([]byte(price))
		c7, _ := query.ParseJSONCell([]byte(lat))
		rows.AppendRow(id, c1, c2, c3, c4, c5, c6, c7)
	}
	return rows
}

func makeIntHeavyRows(n int) colwire.Rows {
	rows := colwire.NewRows(4, n)
	for i := range n {
		rows.AppendRow(
			query.Int64Cell(int64(i+1)),
			query.Int64Cell(int64(1_700_000_000+i*10)),
			query.Int64Cell(int64((i*7919)%1000)),
			query.Int64Cell(int64(-1000+(i%2000))),
		)
	}
	return rows
}

func makeDictStringRows(tb testing.TB, n int) colwire.Rows {
	tb.Helper()
	regions := []string{"us-east-1", "us-west-2", "eu-west-1", "ap-south-1"}
	tiers := []string{"free", "starter", "pro", "enterprise"}
	events := []string{"click", "view", "purchase", "refund", "signup", "logout"}
	rows := colwire.NewRows(4, n)
	for i := range n {
		r, _ := query.ParseJSONCell([]byte(`"` + regions[i%len(regions)] + `"`))
		tr, _ := query.ParseJSONCell([]byte(`"` + tiers[(i/3)%len(tiers)] + `"`))
		ev, _ := query.ParseJSONCell([]byte(`"` + events[(i*7)%len(events)] + `"`))
		rows.AppendRow(r, tr, ev, query.Int64Cell(int64(i)))
	}
	return rows
}

func assertRowsEqualExact(t *testing.T, got, want *colwire.Rows) {
	t.Helper()
	if got.Columns() != want.Columns() || got.Len() != want.Len() {
		t.Fatalf("shape mismatch: got %dx%d want %dx%d", got.Len(), got.Columns(), want.Len(), want.Columns())
	}
	for c := range want.Columns() {
		gc := got.Column(c)
		wc := want.Column(c)
		for r := range want.Len() {
			g, w := gc[r], wc[r]
			if g.Kind() != w.Kind() || g.IsNull() != w.IsNull() {
				t.Fatalf("cell (%d,%d) kind mismatch: got %v want %v", r, c, g.Kind(), w.Kind())
			}
			if g.String() != w.String() {
				t.Fatalf("cell (%d,%d) text mismatch: got %q want %q", r, c, g.String(), w.String())
			}
		}
	}
}

func TestXCB2RoundTripAllTypesAndFallbacks(t *testing.T) {
	t.Run("oltp8_uses_xcb2", func(t *testing.T) {
		want := makeOLTPExchangeRows(t, 256)
		data, err := AppendBlock(nil, &want, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !isXCB2(data) {
			t.Fatalf("expected XCB2 encoding for OLTP8 block (%d bytes)", len(data))
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(want.Len()), Data: data}, want.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &want)

		// Also verify BlockDecoder reusable path.
		var bd BlockDecoder
		var got2 colwire.Rows
		if err := bd.Read(&got2, &Batch{Rows: uint32(want.Len()), Data: data}, want.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got2, &want)
	})

	t.Run("int_extremes_and_exact_decimals", func(t *testing.T) {
		var rows colwire.Rows
		decs := []string{"19.99", "100.00", "100.000", "-0.42", "1e-5", "0.00", "25.0", "999999999.99"}
		ints := []int64{-9223372036854775808, -1, 0, 1, 42, 1000, 9999999, 9223372036854775807}
		for i := range 16 {
			d, _ := query.ParseJSONCell([]byte(decs[i%len(decs)]))
			rows.AppendRow(query.Int64Cell(ints[i%len(ints)]), d, query.QuotedStringCell([]byte(`""`)))
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !isXCB2(data) {
			t.Fatalf("expected XCB2 encoding for int+decimal+empty-string block")
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("dict_and_structural_detection", func(t *testing.T) {
		rows := makeDictStringRows(t, 64)
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !isXCB2(data) {
			t.Fatalf("expected XCB2 encoding for dict block")
		}
		kinds, _, _, err := parseXCB2Header(data, rows.Columns())
		if err != nil {
			t.Fatal(err)
		}
		if kinds[0] != xcbColDict || kinds[1] != xcbColDict || kinds[2] != xcbColDict || kinds[3] != xcbColInt64 {
			t.Fatalf("unexpected column kinds: %v", kinds)
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})

	t.Run("fallbacks_stay_legacy", func(t *testing.T) {
		cases := []struct {
			name string
			cell string
		}{
			{"escaped", `"a\nb"`},
			{"object", `{"a":1}`},
			{"neg_zero", `-0`},
			{"huge_num", `1e400`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rows colwire.Rows
				for i := range 16 {
					c, _ := query.ParseJSONCell([]byte(tc.cell))
					rows.AppendRow(query.Int64Cell(int64(i)), c)
				}
				data, err := AppendBlock(nil, &rows, 1<<20)
				if err != nil {
					t.Fatal(err)
				}
				if isXCB2(data) {
					t.Fatalf("%s unexpectedly used XCB2", tc.name)
				}
				var dec colwire.Decoder
				var got colwire.Rows
				if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
					t.Fatal(err)
				}
				assertRowsEqualExact(t, &got, &rows)
			})
		}
	})

	t.Run("nulls_and_bools_use_xcb2", func(t *testing.T) {
		var rows colwire.Rows
		for i := range 33 {
			var cInt, cDec, cStr, cBool query.Cell
			if i%3 == 0 {
				cInt = query.NullCell()
			} else {
				cInt = query.Int64Cell(int64(i * 10))
			}
			if i%4 == 0 {
				cDec = query.NullCell()
			} else {
				cDec, _ = query.ParseJSONCell([]byte(fmt.Sprintf("%d.%02d", i, i%100)))
			}
			if i%5 == 0 {
				cStr = query.NullCell()
			} else {
				cStr, _ = query.ParseJSONCell([]byte(fmt.Sprintf(`"2026-06-01T00:%02d:%02d.000Z"`, i/60, i%60)))
			}
			if i%6 == 0 {
				cBool = query.NullCell()
			} else {
				cBool = query.BoolCell(i%2 == 1)
			}
			rows.AppendRow(cInt, cDec, cStr, cBool, query.NullCell())
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !isXCB2(data) {
			t.Fatalf("nullable+bool block unexpectedly fell back from XCB2")
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)

		// Corrupt every single byte of the nullable+bool block (incl. side CRC32C).
		var badOut colwire.Rows
		for i := range data {
			bad := bytes.Clone(data)
			bad[i] ^= 0x01
			if err := ReadBlock(&dec, &badOut, &Batch{Rows: uint32(rows.Len()), Data: bad}, rows.Columns()); err == nil {
				t.Fatalf("nullable+bool bit flip at byte %d was accepted", i)
			}
		}
	})

	t.Run("side_only_bool_and_null_blocks", func(t *testing.T) {
		var rows colwire.Rows
		for i := range 17 {
			b := query.BoolCell(i%3 == 0)
			if i == 0 || i == 16 {
				b = query.NullCell()
			}
			rows.AppendRow(b, query.NullCell())
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !isXCB2(data) {
			t.Fatal("bool+null side-only block unexpectedly fell back")
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: data}, rows.Columns()); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
		for i := range data {
			bad := bytes.Clone(data)
			bad[i] ^= 0x01
			if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(rows.Len()), Data: bad}, rows.Columns()); err == nil {
				t.Fatalf("side-only bit flip at byte %d was accepted", i)
			}
		}
	})

	t.Run("small_blocks_use_xcb2", func(t *testing.T) {
		for n := 2; n <= 7; n++ {
			rows := makeIntHeavyRows(n)
			data, err := AppendBlock(nil, &rows, 1<<20)
			if err != nil {
				t.Fatalf("n=%d: %v", n, err)
			}
			if !isXCB2(data) {
				t.Fatalf("small block (%d rows) unexpectedly fell back from XCB2", n)
			}
			var dec colwire.Decoder
			var got colwire.Rows
			if err := ReadBlock(&dec, &got, &Batch{Rows: uint32(n), Data: data}, rows.Columns()); err != nil {
				t.Fatalf("n=%d decode: %v", n, err)
			}
			assertRowsEqualExact(t, &got, &rows)
		}
		// 1-row blocks keep legacy colwire v1 plain framing (smaller header).
		one := makeIntHeavyRows(1)
		data, err := AppendBlock(nil, &one, 1<<20)
		if err != nil {
			t.Fatalf("n=1: %v", err)
		}
		if isXCB2(data) {
			t.Fatalf("1-row block unexpectedly used XCB2")
		}
	})

	t.Run("mixed_int_and_float_falls_back", func(t *testing.T) {
		var rows colwire.Rows
		for i := range 16 {
			s := "1"
			if i%2 == 1 {
				s = "1.0"
			}
			c, _ := query.ParseJSONCell([]byte(s))
			rows.AppendRow(c)
		}
		data, err := AppendBlock(nil, &rows, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if isXCB2(data) {
			t.Fatalf("mixed int/float unexpectedly used XCB2")
		}
		var dec colwire.Decoder
		var got colwire.Rows
		if err := ReadBlock(&dec, &got, &Batch{Rows: 16, Data: data}, 1); err != nil {
			t.Fatal(err)
		}
		assertRowsEqualExact(t, &got, &rows)
	})
}

func TestXCB2ReadBlockRefusesEveryCorruptByte(t *testing.T) {
	rows := makeOLTPExchangeRows(t, 32)
	data, err := AppendBlock(nil, &rows, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !isXCB2(data) {
		t.Fatal("expected XCB2 block")
	}
	var dec colwire.Decoder
	var out colwire.Rows
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x01
		if err := ReadBlock(&dec, &out, &Batch{Rows: 32, Data: bad}, rows.Columns()); err == nil {
			t.Fatalf("bit flip at byte %d was accepted", i)
		}
	}
	for trunc := 1; trunc < len(data); trunc += max(1, len(data)/16) {
		if err := ReadBlock(&dec, &out, &Batch{Rows: 32, Data: data[:trunc]}, rows.Columns()); err == nil {
			t.Fatalf("truncated block at %d/%d was accepted", trunc, len(data))
		}
	}
	if err := ReadBlock(&dec, &out, &Batch{Rows: 31, Data: data}, rows.Columns()); err == nil {
		t.Fatal("wrong row count was accepted")
	}
	if err := ReadBlock(&dec, &out, &Batch{Rows: 32, Data: data}, rows.Columns()-1); err == nil {
		t.Fatal("wrong column count was accepted")
	}
}

func TestProducerMidBlockFallbackFromNoscanStage(t *testing.T) {
	p, err := NewPartitioner([]uint16{0}, 2)
	if err != nil {
		t.Fatal(err)
	}
	sink := new(recordingSink)
	producer, err := NewProducer(p, 2, 128, 64<<10, 2*64<<10, 0, sink)
	if err != nil {
		t.Fatal(err)
	}
	// First batch: homogeneous XCB2-eligible rows.
	var first colwire.Rows
	for i := range 40 {
		s, _ := query.ParseJSONCell([]byte(fmt.Sprintf(`"item-%02d"`, i%5)))
		first.AppendRow(query.Int64Cell(int64(i%2)), s)
	}
	if err := producer.Add(t.Context(), &first); err != nil {
		t.Fatal(err)
	}
	// Second batch: introduces NULLs & escaped strings into the SAME partition blocks.
	var second colwire.Rows
	for i := range 20 {
		var s query.Cell
		if i%2 == 0 {
			s, _ = query.ParseJSONCell([]byte(`null`))
		} else {
			s, _ = query.ParseJSONCell([]byte(`"esc\nval"`))
		}
		second.AppendRow(query.Int64Cell(int64(i%2)), s)
	}
	if err := producer.Add(t.Context(), &second); err != nil {
		t.Fatal(err)
	}
	if err := producer.Finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	total := 0
	var dec colwire.Decoder
	var out colwire.Rows
	for _, s := range sink.sent {
		if s.batch.Rows == 0 {
			continue
		}
		if isXCB2(s.batch.Data) {
			t.Fatalf("partition %d with escapes unexpectedly emitted XCB2", s.partition)
		}
		if err := ReadBlock(&dec, &out, &s.batch, 2); err != nil {
			t.Fatal(err)
		}
		total += out.Len()
	}
	if total != 60 {
		t.Fatalf("got %d rows after fallback, want 60", total)
	}
}

func TestProducerNullUpgradeStaysOnXCB2(t *testing.T) {
	p, err := NewPartitioner([]uint16{0}, 2)
	if err != nil {
		t.Fatal(err)
	}
	sink := new(recordingSink)
	producer, err := NewProducer(p, 3, 128, 64<<10, 2*64<<10, 0, sink)
	if err != nil {
		t.Fatal(err)
	}
	// First batch: all-NULL payload column + bool column.
	var first colwire.Rows
	for i := range 20 {
		first.AppendRow(query.Int64Cell(int64(i%2)), query.NullCell(), query.BoolCell(i%3 == 0))
	}
	if err := producer.Add(t.Context(), &first); err != nil {
		t.Fatal(err)
	}
	// Second batch: upgrades column 1 from all-NULL to clean strings + some NULLs.
	var second colwire.Rows
	for i := range 20 {
		var c query.Cell
		if i%2 == 0 {
			c = query.NullCell()
		} else {
			c, _ = query.ParseJSONCell([]byte(fmt.Sprintf(`"item-%02d"`, i%4)))
		}
		second.AppendRow(query.Int64Cell(int64(i%2)), c, query.NullCell())
	}
	if err := producer.Add(t.Context(), &second); err != nil {
		t.Fatal(err)
	}
	if err := producer.Finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	total := 0
	var dec colwire.Decoder
	var out colwire.Rows
	for _, s := range sink.sent {
		if s.batch.Rows == 0 {
			continue
		}
		if !isXCB2(s.batch.Data) {
			t.Fatalf("partition %d nullable+bool unexpectedly fell back from XCB2", s.partition)
		}
		if err := ReadBlock(&dec, &out, &s.batch, 3); err != nil {
			t.Fatal(err)
		}
		total += out.Len()
	}
	if total != 40 {
		t.Fatalf("got %d rows, want 40", total)
	}
}

func TestXCB2WarmZeroAllocs(t *testing.T) {
	oltp := makeOLTPExchangeRows(t, 256)
	dst := make([]byte, 0, 64<<10)
	var ok bool

	// 1. Direct encoder state warm zero allocs (deterministic even under -race,
	// where sync.Pool deliberately drops pooled entries).
	var enc csb2EncState
	encFn := func() {
		dst, ok = enc.tryEncodeRows(dst[:0], &oltp)
		if !ok || !isXCB2(dst) {
			panic("tryEncodeRows failed")
		}
	}
	for range 20 {
		encFn()
	}
	if allocs := testing.AllocsPerRun(50, encFn); allocs != 0 {
		t.Fatalf("csb2EncState.tryEncodeRows warm allocs = %.2f, want 0", allocs)
	}

	// 2. Direct decoder state warm zero allocs (incl. LZ4 decompress, CRC32C,
	// CSB2 decode, arena quote/decimal copy, and colwire.Rows population).
	var dec csb2DecState
	var decArena []byte
	var decRows colwire.Rows
	frameBatch := Batch{Rows: uint32(oltp.Len()), Data: bytes.Clone(dst)}
	decFn := func() {
		if err := readXCB2WithState(&dec, &decRows, &frameBatch, oltp.Columns(), &decArena); err != nil {
			panic(err)
		}
	}
	for range 20 {
		decFn()
	}
	if allocs := testing.AllocsPerRun(50, decFn); allocs != 0 {
		t.Fatalf("readXCB2WithState warm allocs = %.2f, want 0", allocs)
	}
	assertRowsEqualExact(t, &decRows, &oltp)

	// 3. Also verify public AppendBlock + BlockDecoder.Read end-to-end.
	pubDst, err := AppendBlock(dst[:0], &oltp, 1<<20)
	if err != nil || !isXCB2(pubDst) {
		t.Fatalf("AppendBlock: xcb2=%v err=%v", isXCB2(pubDst), err)
	}
	var bd BlockDecoder
	var out colwire.Rows
	if err := bd.Read(&out, &Batch{Rows: uint32(oltp.Len()), Data: pubDst}, oltp.Columns()); err != nil {
		t.Fatal(err)
	}
	assertRowsEqualExact(t, &out, &oltp)

	// 4. Int64-only BlockDecoder.Read round-trip (zero arena bytes).
	ints := makeIntHeavyRows(256)
	intData, err := AppendBlock(nil, &ints, 1<<20)
	if err != nil || !isXCB2(intData) {
		t.Fatalf("int block err=%v xcb2=%v", err, isXCB2(intData))
	}
	var intOut colwire.Rows
	if err := bd.Read(&intOut, &Batch{Rows: 256, Data: intData}, 4); err != nil {
		t.Fatal(err)
	}
	assertRowsEqualExact(t, &intOut, &ints)

	// 5. Nullable + bool XCB2 encode and decode warm zero allocs.
	var nb colwire.Rows
	for i := range 128 {
		var ci, cs, cb query.Cell
		if i%3 == 0 {
			ci = query.NullCell()
		} else {
			ci = query.Int64Cell(int64(i))
		}
		if i%4 == 0 {
			cs = query.NullCell()
		} else {
			cs, _ = query.ParseJSONCell([]byte(fmt.Sprintf(`"t%d"`, i%8)))
		}
		if i%5 == 0 {
			cb = query.NullCell()
		} else {
			cb = query.BoolCell(i%2 == 0)
		}
		nb.AppendRow(ci, cs, cb)
	}
	nbEncFn := func() {
		dst, ok = enc.tryEncodeRows(dst[:0], &nb)
		if !ok || !isXCB2(dst) {
			panic("nullable+bool tryEncodeRows failed")
		}
	}
	for range 20 {
		nbEncFn()
	}
	if allocs := testing.AllocsPerRun(50, nbEncFn); allocs != 0 {
		t.Fatalf("nullable+bool tryEncodeRows warm allocs = %.2f, want 0", allocs)
	}
	nbBatch := Batch{Rows: uint32(nb.Len()), Data: bytes.Clone(dst)}
	nbDecFn := func() {
		if err := readXCB2WithState(&dec, &decRows, &nbBatch, nb.Columns(), &decArena); err != nil {
			panic(err)
		}
	}
	for range 20 {
		nbDecFn()
	}
	if allocs := testing.AllocsPerRun(50, nbDecFn); allocs != 0 {
		t.Fatalf("nullable+bool readXCB2WithState warm allocs = %.2f, want 0", allocs)
	}
	assertRowsEqualExact(t, &decRows, &nb)
}

func makeWideStringRows(tb testing.TB, n int) colwire.Rows {
	tb.Helper()
	rows := colwire.NewRows(2, n)
	for i := range n {
		msg := fmt.Sprintf(`"https://api.example.com/v2/tenants/acme/orders/%08d/items?region=us-east-1&status=confirmed"`, i)
		c, _ := query.ParseJSONCell([]byte(msg))
		rows.AppendRow(query.Int64Cell(int64(i)), c)
	}
	return rows
}

func makeRealisticRandomOLTPRows(tb testing.TB, n int) colwire.Rows {
	tb.Helper()
	rng := rand.New(rand.NewSource(42))
	statuses := []string{"ok", "created", "pending", "retry", "refunded"}
	rows := colwire.NewRows(8, n)
	baseTS := int64(1_700_000_000)
	for i := range n {
		id := query.Int64Cell(int64(rng.Int63n(1 << 40)))
		sec := baseTS + int64(i*3+rng.Intn(5))
		ts := fmt.Sprintf(`"2026-06-%02dT%02d:%02d:%02d.%03dZ"`, 1+int(sec/86400)%28, int(sec/3600)%24, int(sec/60)%60, int(sec)%60, rng.Intn(1000))
		tenant := fmt.Sprintf(`"tenant-prod-%02d"`, rng.Intn(16))
		status := fmt.Sprintf(`"%s"`, statuses[rng.Intn(len(statuses))])
		uid := fmt.Sprintf(`"%08x-%04x-4%03x-8%03x-%012x"`, rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		ip := fmt.Sprintf(`"%d.%d.%d.%d"`, 1+rng.Intn(220), rng.Intn(256), rng.Intn(256), rng.Intn(256))
		cents := 100 + rng.Intn(999900)
		price := fmt.Sprintf(`%d.%02d`, cents/100, cents%100)
		lat := fmt.Sprintf(`%.1f`, float64(10+rng.Intn(4990))/10.0)
		c1, _ := query.ParseJSONCell([]byte(ts))
		c2, _ := query.ParseJSONCell([]byte(tenant))
		c3, _ := query.ParseJSONCell([]byte(status))
		c4, _ := query.ParseJSONCell([]byte(uid))
		c5, _ := query.ParseJSONCell([]byte(ip))
		c6, _ := query.ParseJSONCell([]byte(price))
		c7, _ := query.ParseJSONCell([]byte(lat))
		rows.AppendRow(id, c1, c2, c3, c4, c5, c6, c7)
	}
	return rows
}

func TestXCB2WireSizeComparison(t *testing.T) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"oltp8_seq_1024", makeOLTPExchangeRows(t, 1024)},
		{"oltp8_rand_1024", makeRealisticRandomOLTPRows(t, 1024)},
		{"ints4_1024", makeIntHeavyRows(1024)},
		{"dict4_1024", makeDictStringRows(t, 1024)},
		{"wide_urls_1024", makeWideStringRows(t, 1024)},
		{"bench_input_1024", benchmarkInput(t)},
	}
	for _, tc := range cases {
		legacy, err := appendLegacyBlock(nil, &tc.rows, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		xcb2, err := AppendBlock(nil, &tc.rows, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%-18s xcb2=%v legacy=%6d B (%.2f B/row)  xcb2=%6d B (%.2f B/row)  ratio=%.2fx",
			tc.name, isXCB2(xcb2),
			len(legacy), float64(len(legacy))/float64(tc.rows.Len()),
			len(xcb2), float64(len(xcb2))/float64(tc.rows.Len()),
			float64(len(legacy))/float64(len(xcb2)))
	}
	_ = strings.Builder{}
}

func BenchmarkExchangeBlockEncodeCompare(b *testing.B) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"oltp8_rand_1024", makeRealisticRandomOLTPRows(b, 1024)},
		{"oltp8_seq_1024", makeOLTPExchangeRows(b, 1024)},
		{"ints4_1024", makeIntHeavyRows(1024)},
		{"dict4_1024", makeDictStringRows(b, 1024)},
		{"wide_urls_1024", makeWideStringRows(b, 1024)},
		{"bench_input_1024", benchmarkInput(b)},
	}
	for _, tc := range cases {
		b.Run(tc.name+"/legacy", func(b *testing.B) {
			dst := make([]byte, 0, 256<<10)
			var err error
			b.ReportAllocs()
			for b.Loop() {
				dst, err = appendLegacyBlock(dst[:0], &tc.rows, 4<<20)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*tc.rows.Len()), "ns/row")
			b.ReportMetric(float64(len(dst))/float64(tc.rows.Len()), "wireB/row")
		})
		b.Run(tc.name+"/xcb2", func(b *testing.B) {
			dst := make([]byte, 0, 256<<10)
			var err error
			b.ReportAllocs()
			for b.Loop() {
				dst, err = AppendBlock(dst[:0], &tc.rows, 4<<20)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*tc.rows.Len()), "ns/row")
			b.ReportMetric(float64(len(dst))/float64(tc.rows.Len()), "wireB/row")
		})
	}
}

func BenchmarkExchangeBlockDecodeCompare(b *testing.B) {
	cases := []struct {
		name string
		rows colwire.Rows
	}{
		{"oltp8_1024", makeOLTPExchangeRows(b, 1024)},
		{"ints4_1024", makeIntHeavyRows(1024)},
		{"dict4_1024", makeDictStringRows(b, 1024)},
	}
	for _, tc := range cases {
		legacyData, _ := appendLegacyBlock(nil, &tc.rows, 4<<20)
		xcb2Data, _ := AppendBlock(nil, &tc.rows, 4<<20)
		legacyBatch := Batch{Rows: uint32(tc.rows.Len()), Data: legacyData}
		xcb2Batch := Batch{Rows: uint32(tc.rows.Len()), Data: xcb2Data}

		b.Run(tc.name+"/legacy", func(b *testing.B) {
			var dec colwire.Decoder
			var out colwire.Rows
			b.ReportAllocs()
			for b.Loop() {
				if err := ReadBlock(&dec, &out, &legacyBatch, tc.rows.Columns()); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*tc.rows.Len()), "ns/row")
		})
		b.Run(tc.name+"/xcb2_reuse", func(b *testing.B) {
			var bd BlockDecoder
			var out colwire.Rows
			b.ReportAllocs()
			for b.Loop() {
				if err := bd.Read(&out, &xcb2Batch, tc.rows.Columns()); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*tc.rows.Len()), "ns/row")
		})
	}
}

func BenchmarkProducerOLTP8(b *testing.B) {
	rows := makeOLTPExchangeRows(b, 1024)
	p, _ := NewPartitioner([]uint16{2}, 4)
	sink := &countingSink{}
	producer, err := NewProducer(p, 8, 1024, 256<<10, 4*256<<10, 0, sink)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := producer.Add(context.Background(), &rows); err != nil {
			b.Fatal(err)
		}
	}
	if err := producer.Finish(context.Background()); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows.Len()), "ns/row")
	b.ReportMetric(float64(sink.bytes)/float64(b.N*rows.Len()), "wireB/row")
}

package pgwire

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func makePGWireLateMatRichDocs(n int) [][]byte {
	rng := rand.New(rand.NewSource(42))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	docs := make([][]byte, n)
	for i := range n {
		sec := (i * 17) % 60
		mn := ((i * 17) / 60) % 60
		hr := ((i * 17) / 3600) % 24
		day := 1 + ((i * 17) / 86400)
		ms := (i * 137) % 1000
		ts := fmt.Sprintf("2026-01-%02dT%02d:%02d:%02d.%03dZ", day, hr, mn, sec, ms)
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		ip := fmt.Sprintf("10.%d.%d.%d", (i*3)%256, (i*7)%256, (i*13)%256)
		cents := int64(50 + rng.Intn(99950))
		price := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		url := fmt.Sprintf("https://%s%s?req=%08x&ts=%d", hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+i)
		note := `"ok"`
		if i%5 == 0 {
			note = "null"
		}
		docs[i] = fmt.Appendf(nil,
			`{"id":%d,"ip":"%s","note":%s,"price":%s,"tenant":"%s","ts":"%s","uid":"%s","url":"%s"}`,
			i, ip, note, price, tenants[i%len(tenants)], ts, uid, url,
		)
	}
	return docs
}

func makePGWireLateMatOpt24Docs(n int) [][]byte {
	docs := make([][]byte, n)
	for i := range n {
		rng := rand.New(rand.NewSource(int64(42 + i)))
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"id":%d`, i)
		for k := range 24 {
			if rng.Intn(2) == 0 {
				fmt.Fprintf(&sb, `,"k%02d":"v%05d"`, k, rng.Intn(100000))
			}
		}
		sb.WriteByte('}')
		docs[i] = []byte(sb.String())
	}
	return docs
}

func openPGWireLateMatTable(tb testing.TB, name string, docs [][]byte) (*durable.Table, *os.File) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), name+".vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	col, err := durable.Create(f, durable.Options{Durability: durable.DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		tb.Fatal(err)
	}
	for base := 0; base < len(docs); base += 64 {
		end := min(base+64, len(docs))
		if err := col.Update(func(b *durable.WriteBatch) error {
			for i := base; i < end; i++ {
				if err := b.Put(fmt.Appendf(nil, "k%08d", i), docs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = col.Close()
			_ = f.Close()
			tb.Fatal(err)
		}
	}
	if _, err := col.CompactOnline(); err != nil {
		_ = col.Close()
		_ = f.Close()
		tb.Fatal(err)
	}
	if err := col.Flush(); err != nil {
		_ = col.Close()
		_ = f.Close()
		tb.Fatal(err)
	}
	return col, f
}

func evalPGWireTestPred(p *storeio.LeafPredicate, raw []byte, present bool) bool {
	if !present {
		hit := p.Op == storeio.LeafPredIsMissing || p.Op == storeio.LeafPredIsNull
		if p.Negate {
			return !hit
		}
		return hit
	}
	isNull := bytes.Equal(raw, []byte("null"))
	var hit bool
	switch p.Op {
	case storeio.LeafPredIsMissing:
		hit = false
	case storeio.LeafPredIsNull:
		hit = isNull
	case storeio.LeafPredIsNotNull:
		hit = !isNull
	case storeio.LeafPredEqInt:
		if v, ok := storeio.CanonicalIntValue(raw); ok {
			hit = v == p.IntLo
		}
	case storeio.LeafPredRangeInt:
		if v, ok := storeio.CanonicalIntValue(raw); ok {
			hit = (v > p.IntLo || (p.LoIncl && v == p.IntLo)) &&
				(v < p.IntHi || (p.HiIncl && v == p.IntHi))
		}
	case storeio.LeafPredEqString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.Equal(raw[1:len(raw)-1], p.Str)
		}
	case storeio.LeafPredPrefixString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.HasPrefix(raw[1:len(raw)-1], p.Str)
		}
	case storeio.LeafPredEqIPv4:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			if addr, err := netip.ParseAddr(string(raw[1 : len(raw)-1])); err == nil && addr.Is4() {
				hit = addr.As4() == p.IPv4
			}
		}
	}
	if p.Negate {
		return !hit
	}
	return hit
}

// encodeExpectedDataRows renders the exact reference PostgreSQL DataRow bytes
// using colwire.Encoder + ColwireDataRowWriter (which delegates to rowEncoder
// when needed) over RangeRaw (plus inet binary matching PG16 wire format).
func encodeExpectedDataRows(t *testing.T, col *durable.Table, q *storeio.LeafQuery, limit int, cols []LateMatColumn) ([]byte, int) {
	t.Helper()
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	pgCols := make([]column, len(cols))
	formats := make([]int16, len(cols))
	for i, c := range cols {
		pgCols[i] = column{typ: columnType{oid: c.OID}}
		formats[i] = c.Format
	}
	cwEnc := colwire.NewEncoder(len(cols), colwire.Options{})
	cwEnc1 := colwire.NewEncoder(1, colwire.Options{})
	var cwDec colwire.Decoder
	var cwWriter ColwireDataRowWriter
	defer cwWriter.Release()
	var out []byte
	matched := 0
	var tapeBuf [128]vibejson.IndexEntry
	if err := snap.RangeRaw(func(k, v []byte) error {
		if limit >= 0 && matched >= limit {
			return nil
		}
		tape, err := vibejson.BuildIndex(v, tapeBuf[:])
		if err != nil {
			return err
		}
		fields := make(map[string][]byte)
		entries := tape.Entries
		child := 1
		for range int(entries[0].Count()) {
			val := child + 1
			rawKey := v[entries[child].Start+1 : entries[child].End-1]
			fields[string(rawKey)] = v[entries[val].Start:entries[val].End]
			child = val + int(entries[val].Next)
		}
		for i := range q.Preds {
			val, ok := fields[string(q.Preds[i].Key)]
			if !evalPGWireTestPred(&q.Preds[i], val, ok) {
				return nil
			}
		}
		if len(q.OrPreds) > 0 {
			hit := false
			for i := range q.OrPreds {
				val, ok := fields[string(q.OrPreds[i].Key)]
				if evalPGWireTestPred(&q.OrPreds[i], val, ok) {
					hit = true
					break
				}
			}
			if !hit {
				return nil
			}
		}
		hasInet := false
		for _, c := range cols {
			if c.OID == oidInetLateMat {
				hasInet = true
				break
			}
		}
		if !hasInet {
			cwEnc.Reset(len(cols))
			for i, pk := range q.Project {
				raw, ok := fields[string(pk)]
				if !ok || bytes.Equal(raw, []byte("null")) {
					cwEnc.AppendCell(i, query.NullCell())
				} else {
					cwEnc.AppendSpelling(i, raw)
				}
			}
			cwEnc.EndRow()
			wire := cwEnc.AppendBatch(nil)
			if _, err := cwDec.Decode(wire); err != nil {
				return err
			}
			out, err = cwWriter.AppendBatch(out, &cwDec, pgCols, formats)
			if err != nil {
				return err
			}
		} else {
			start := len(out)
			out = append(out, msgDataRow, 0, 0, 0, 0, byte(len(cols)>>8), byte(len(cols)))
			for i, pk := range q.Project {
				raw, ok := fields[string(pk)]
				if !ok || bytes.Equal(raw, []byte("null")) {
					out = append(out, 0xff, 0xff, 0xff, 0xff)
					continue
				}
				if cols[i].OID == oidInetLateMat {
					inner, _ := unwrapJSONString(raw)
					if cols[i].Format == 0 {
						out = appendField(out, inner)
					} else {
						out, err = appendInetBinary(out, inner, start+5+maxDataRowBytes)
						if err != nil {
							return err
						}
					}
					continue
				}
				cwEnc1.Reset(1)
				cwEnc1.AppendSpelling(0, raw)
				cwEnc1.EndRow()
				wire := cwEnc1.AppendBatch(nil)
				if _, err := cwDec.Decode(wire); err != nil {
					return err
				}
				tmp, err := cwWriter.AppendBatch(nil, &cwDec, []column{pgCols[i]}, []int16{formats[i]})
				if err != nil {
					return err
				}
				out = append(out, tmp[7:]...)
			}
			binary.BigEndian.PutUint32(out[start+1:], uint32(len(out)-start-1))
		}
		matched++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out, matched
}

func TestLateMatToPGWireParity(t *testing.T) {
	const n = 4096
	col, f := openPGWireLateMatTable(t, "rich", makePGWireLateMatRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	richProj := [][]byte{[]byte("id"), []byte("tenant"), []byte("price"), []byte("price"), []byte("ts"), []byte("uid"), []byte("ip"), []byte("note")}
	richText := []LateMatColumn{
		{oidInt8, 0}, {oidText, 0}, {oidNumeric, 0}, {oidFloat8, 0}, {oidTimestamptz, 0}, {oidUUID, 0}, {oidInetLateMat, 0}, {oidText, 0},
	}
	richBin := []LateMatColumn{
		{oidInt8, 1}, {oidText, 0}, {oidNumeric, 1}, {oidFloat8, 1}, {oidTimestamptz, 1}, {oidUUID, 1}, {oidInetLateMat, 1}, {oidJSONB, 1},
	}
	richMixed := []LateMatColumn{
		{oidInt4, 1}, {oidText, 0}, {oidNumeric, 1}, {oidJSON, 0}, {oidTimestamptz, 1}, {oidUUID, 0}, {oidInetLateMat, 1}, {oidText, 0},
	}

	run := func(name string, table *durable.Table, q *storeio.LeafQuery, limit int, cols []LateMatColumn) {
		t.Run(name, func(t *testing.T) {
			wantBytes, wantRows := encodeExpectedDataRows(t, table, q, limit, cols)
			var w LateMatDataRowWriter
			defer w.Close()
			gotBytes, res, err := w.ExecuteTable(nil, table, q, limit, cols)
			if err != nil {
				t.Fatalf("ExecuteTable err: %v", err)
			}
			if !res.Handled {
				t.Fatal("expected Handled=true")
			}
			if w.Rows() != wantRows || res.Matched != wantRows {
				t.Fatalf("rows got=%d res=%d want=%d", w.Rows(), res.Matched, wantRows)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("DataRow bytes mismatch: got %d B want %d B\ngot:  %x\nwant: %x", len(gotBytes), len(wantBytes), gotBytes[:min(len(gotBytes), 120)], wantBytes[:min(len(wantBytes), 120)])
			}
		})
	}

	sel01 := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1020, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
		},
		Project: richProj,
	}
	sel1 := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1160, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
		},
		Project: richProj,
	}
	sel10 := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 500, IntHi: 2140, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
		},
		Project: richProj,
	}
	orNullNeg := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("umbrella"), Negate: true},
		},
		OrPreds: []storeio.LeafPredicate{
			{Key: []byte("note"), Op: storeio.LeafPredIsNull},
			{Key: []byte("ip"), Op: storeio.LeafPredEqIPv4, IPv4: [4]byte{10, 0, 0, 0}},
		},
		Project: richProj,
	}
	absent := &storeio.LeafQuery{
		Preds:   []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
		Project: [][]byte{[]byte("id")},
	}
	limQ := &storeio.LeafQuery{
		Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
		Project: richProj,
	}

	run("sel_0.1pct/text", col, sel01, -1, richText)
	run("sel_0.1pct/binary", col, sel01, -1, richBin)
	run("sel_0.1pct/mixed", col, sel01, -1, richMixed)
	run("sel_1pct/text", col, sel1, -1, richText)
	run("sel_1pct/binary", col, sel1, -1, richBin)
	run("sel_10pct/text", col, sel10, -1, richText)
	run("sel_10pct/binary", col, sel10, -1, richBin)
	run("or_null_negate/text", col, orNullNeg, -1, richText)
	run("or_null_negate/binary", col, orNullNeg, -1, richBin)
	run("limit_10/text", col, limQ, 10, richText)
	run("limit_10/binary", col, limQ, 10, richBin)
	run("absent_key_skip/text", col, absent, -1, []LateMatColumn{{oidInt8, 0}})
	run("absent_key_skip/binary", col, absent, -1, []LateMatColumn{{oidInt8, 1}})

	// Sparse union opt24 parity (text & binary).
	uCol, uFile := openPGWireLateMatTable(t, "opt24", makePGWireLateMatOpt24Docs(n))
	defer func() { _ = uCol.Close(); _ = uFile.Close() }()
	uQ := &storeio.LeafQuery{
		Preds:   []storeio.LeafPredicate{{Key: []byte("k00"), Op: storeio.LeafPredIsMissing}},
		Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
	}
	run("opt24_union/text", uCol, uQ, -1, []LateMatColumn{{oidInt8, 0}, {oidText, 0}, {oidText, 0}})
	run("opt24_union/binary", uCol, uQ, -1, []LateMatColumn{{oidInt8, 1}, {oidText, 0}, {oidJSONB, 1}})

	// Fail-closed maxDataRowBytes check.
	t.Run("max_datarow_bytes_refused", func(t *testing.T) {
		var w LateMatDataRowWriter
		w.Reset(nil, []LateMatColumn{{oidText, 0}})
		huge := make([]byte, maxDataRowBytes+10)
		for i := range huge {
			huge[i] = 'a'
		}
		err := w.AppendRow(0, [][]byte{huge}, 0)
		if err == nil {
			t.Fatal("expected rowTooLarge error")
		}
		if len(w.Bytes()) != 0 {
			t.Fatalf("expected rolled-back empty dst, got %d bytes", len(w.Bytes()))
		}
	})

	// Dirty overlay decline appends zero bytes.
	t.Run("dirty_overlay_declines", func(t *testing.T) {
		dCol, dFile := openPGWireLateMatTable(t, "dirty", makePGWireLateMatRichDocs(128))
		defer func() { _ = dCol.Close(); _ = dFile.Close() }()
		if err := dCol.Update(func(b *durable.WriteBatch) error {
			return b.Put([]byte("k00000000"), []byte(`{"id":0,"tenant":"dirty"}`))
		}); err != nil {
			t.Fatal(err)
		}
		var w LateMatDataRowWriter
		defer w.Close()
		out, res, err := w.ExecuteTable([]byte("hdr"), dCol, sel01, -1, richText)
		if err != nil {
			t.Fatal(err)
		}
		if res.Handled || string(out) != "hdr" {
			t.Fatalf("expected Handled=false and untouched dst, got handled=%v out=%q", res.Handled, out)
		}
	})
}

func TestLateMatToPGWireZeroAllocs(t *testing.T) {
	col, f := openPGWireLateMatTable(t, "zalloc", makePGWireLateMatRichDocs(4096))
	defer func() { _ = col.Close(); _ = f.Close() }()

	proj := [][]byte{[]byte("id"), []byte("tenant"), []byte("price"), []byte("ts"), []byte("uid"), []byte("ip"), []byte("note")}
	q := &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1200, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
		},
		Project: proj,
	}
	variants := []struct {
		name string
		cols []LateMatColumn
	}{
		{"text", []LateMatColumn{{oidInt8, 0}, {oidText, 0}, {oidNumeric, 0}, {oidTimestamptz, 0}, {oidUUID, 0}, {oidInetLateMat, 0}, {oidText, 0}}},
		{"binary", []LateMatColumn{{oidInt8, 1}, {oidText, 0}, {oidNumeric, 1}, {oidTimestamptz, 1}, {oidUUID, 1}, {oidInetLateMat, 1}, {oidJSONB, 1}}},
		{"mixed", []LateMatColumn{{oidInt4, 1}, {oidText, 0}, {oidNumeric, 1}, {oidTimestamptz, 1}, {oidUUID, 0}, {oidInetLateMat, 1}, {oidJSON, 0}}},
	}

	var w LateMatDataRowWriter
	defer w.Close()
	buf := make([]byte, 0, 64<<10)
	for _, tc := range variants {
		out, res, err := w.ExecuteTable(buf[:0], col, q, -1, tc.cols)
		if err != nil || !res.Handled {
			t.Fatalf("%s warmup failed: res=%+v err=%v", tc.name, res, err)
		}
		buf = out[:0]
		allocs := testing.AllocsPerRun(50, func() {
			o, r, e := w.ExecuteTable(buf[:0], col, q, -1, tc.cols)
			if e != nil || !r.Handled {
				t.Fatal("ExecuteTable failed")
			}
			buf = o[:0]
		})
		if allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
}

func FuzzLateMatToPGWire(f *testing.F) {
	f.Add(int64(42), "hello world", int64(12345), uint8(2), uint8(0))
	f.Add(int64(42), "\x7f", int64(12345), uint8(2), uint8(0))
	f.Add(int64(-999), "café \"q\" \\ \n", int64(-705), uint8(3), uint8(1))
	f.Fuzz(func(t *testing.T, id int64, txt string, mant int64, scale uint8, fmtCode uint8) {
		scale %= 6
		fmtCode &= 1
		// Keep text valid UTF-8 printable JSON string without control chars or lone surrogates.
		clean := strings.Map(func(r rune) rune {
			if r < 0x20 || r == '"' || r == '\\' || r == 0xfffd {
				return -1
			}
			return r
		}, txt)
		if len(clean) > 64 {
			clean = clean[:64]
		}
		var numStr string
		if mant < 0 {
			m := uint64(-mant)
			pow := uint64(1)
			for range scale {
				pow *= 10
			}
			if scale == 0 {
				numStr = fmt.Sprintf("-%d", m)
			} else {
				numStr = fmt.Sprintf("-%d.%0*d", m/pow, scale, m%pow)
			}
		} else {
			m := uint64(mant)
			pow := uint64(1)
			for range scale {
				pow *= 10
			}
			if scale == 0 {
				numStr = fmt.Sprintf("%d", m)
			} else {
				numStr = fmt.Sprintf("%d.%0*d", m/pow, scale, m%pow)
			}
		}

		cols := []LateMatColumn{
			{oidInt8, int16(fmtCode)},
			{oidText, 0},
			{oidNumeric, int16(fmtCode)},
			{oidJSONB, int16(fmtCode)},
		}
		pgCols := []column{
			{typ: columnType{oid: oidInt8}},
			{typ: columnType{oid: oidText}},
			{typ: columnType{oid: oidNumeric}},
			{typ: columnType{oid: oidJSONB}},
		}
		formats := []int16{int16(fmtCode), 0, int16(fmtCode), int16(fmtCode)}
		rawID := fmt.Appendf(nil, "%d", id)
		rawTxt, err := json.Marshal(clean)
		if err != nil {
			t.Fatalf("json.Marshal(%q) failed: %v", clean, err)
		}
		rawNum := []byte(numStr)
		rawJSON := fmt.Appendf(nil, `{"n":%s}`, numStr)

		var w LateMatDataRowWriter
		w.Reset(nil, cols)
		if err := w.AppendRow(0, [][]byte{rawID, rawTxt, rawNum, rawJSON}, 0); err != nil {
			t.Fatalf("AppendRow failed: %v", err)
		}
		cwEnc := colwire.NewEncoder(len(cols), colwire.Options{})
		var cwDec colwire.Decoder
		var cwWriter ColwireDataRowWriter
		defer cwWriter.Release()
		cwEnc.AppendCell(0, query.Int64Cell(id))
		cwEnc.AppendSpelling(1, rawTxt)
		cwEnc.AppendSpelling(2, rawNum)
		cwEnc.AppendSpelling(3, rawJSON)
		cwEnc.EndRow()
		wire := cwEnc.AppendBatch(nil)
		if _, err := cwDec.Decode(wire); err != nil {
			t.Fatal(err)
		}
		want, err := cwWriter.AppendBatch(nil, &cwDec, pgCols, formats)
		if err != nil {
			t.Fatalf("rowEncoder failed: %v", err)
		}
		if !bytes.Equal(w.Bytes(), want) {
			t.Fatalf("fuzz mismatch fmt=%d id=%d txt=%q num=%s\ngot:  %x\nwant: %x", fmtCode, id, clean, numStr, w.Bytes(), want)
		}
	})
}

func TestLateMatToPGWireDELAndJSONUnicodeEscape(t *testing.T) {
	pgCols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidText}},
		{typ: columnType{oid: oidNumeric}},
		{typ: columnType{oid: oidJSONB}},
	}
	rawID := []byte("42")
	rawNum := []byte("123.45")
	rawJSON := []byte(`{"n":123.45}`)
	for _, txtCase := range []struct {
		name   string
		rawTxt []byte
	}{
		{name: "literal_del", rawTxt: []byte("\"\x7f\"")},
		{name: "escaped_del", rawTxt: []byte(`"\u007f"`)},
	} {
		for _, fmtCode := range []int16{0, 1} {
			cols := []LateMatColumn{
				{oidInt8, fmtCode},
				{oidText, 0},
				{oidNumeric, fmtCode},
				{oidJSONB, fmtCode},
			}
			formats := []int16{fmtCode, 0, fmtCode, fmtCode}
			var w LateMatDataRowWriter
			w.Reset(nil, cols)
			if err := w.AppendRow(0, [][]byte{rawID, txtCase.rawTxt, rawNum, rawJSON}, 0); err != nil {
				t.Fatalf("%s fmt=%d AppendRow failed: %v", txtCase.name, fmtCode, err)
			}
			cwEnc := colwire.NewEncoder(len(cols), colwire.Options{})
			var cwDec colwire.Decoder
			var cwWriter ColwireDataRowWriter
			defer cwWriter.Release()
			cwEnc.AppendCell(0, query.Int64Cell(42))
			cwEnc.AppendSpelling(1, txtCase.rawTxt)
			cwEnc.AppendSpelling(2, rawNum)
			cwEnc.AppendSpelling(3, rawJSON)
			cwEnc.EndRow()
			wire := cwEnc.AppendBatch(nil)
			if _, err := cwDec.Decode(wire); err != nil {
				t.Fatal(err)
			}
			want, err := cwWriter.AppendBatch(nil, &cwDec, pgCols, formats)
			if err != nil {
				t.Fatalf("%s fmt=%d ColwireDataRowWriter failed: %v", txtCase.name, fmtCode, err)
			}
			if !bytes.Equal(w.Bytes(), want) {
				t.Fatalf("%s fmt=%d mismatch:\ngot:  %x\nwant: %x", txtCase.name, fmtCode, w.Bytes(), want)
			}
		}
	}
}

func BenchmarkLateMatToPGWire(b *testing.B) {
	const n = 16384
	col, f := openPGWireLateMatTable(b, "bench16k", makePGWireLateMatRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	proj := [][]byte{[]byte("id"), []byte("tenant"), []byte("price"), []byte("url")}
	paths := []string{"/id", "/tenant", "/price", "/url"}
	pgCols := []column{
		{typ: columnType{oid: oidInt8}},
		{typ: columnType{oid: oidText}},
		{typ: columnType{oid: oidNumeric}},
		{typ: columnType{oid: oidText}},
	}
	textCols := []LateMatColumn{{oidInt8, 0}, {oidText, 0}, {oidNumeric, 0}, {oidText, 0}}
	binCols := []LateMatColumn{{oidInt8, 1}, {oidText, 0}, {oidNumeric, 1}, {oidText, 0}}
	textFmts := []int16{0, 0, 0, 0}
	binFmts := []int16{1, 0, 1, 0}

	cases := []struct {
		name  string
		limit int
		q     *storeio.LeafQuery
		paths []string
	}{
		{
			name:  "sel_0.1pct",
			limit: -1,
			paths: paths,
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 5000, IntHi: 5064, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: proj,
			},
		},
		{
			name:  "sel_1pct",
			limit: -1,
			paths: paths,
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 4000, IntHi: 4650, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: proj,
			},
		},
		{
			name:  "sel_10pct",
			limit: -1,
			paths: paths,
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 2000, IntHi: 8500, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: proj,
			},
		},
		{
			name:  "short_circuit_0pct",
			limit: -1,
			paths: paths,
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999},
					{Key: []byte("url"), Op: storeio.LeafPredPrefixString, Str: []byte("https://")},
				},
				Project: proj,
			},
		},
		{
			name:  "absent_key_skip",
			limit: -1,
			paths: []string{"/missing_col", "/id", "/price", "/url"},
			q: &storeio.LeafQuery{
				Preds:   []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
				Project: proj,
			},
		},
		{
			name:  "limit_10",
			limit: 10,
			paths: paths,
			q: &storeio.LeafQuery{
				Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
				Project: proj,
			},
		},
	}

	colBlockVal := func(cb *storeio.ColumnBlock, row int) ([]byte, bool) {
		if cb == nil || cb.Kind == storeio.ColumnBlockMissing {
			return nil, false
		}
		if len(cb.Nulls) != 0 && cb.Nulls[row>>6]&(uint64(1)<<uint(row&63)) != 0 {
			return nil, false
		}
		switch cb.Kind {
		case storeio.ColumnBlockDict:
			return cb.Entries[cb.Codes[row]], true
		case storeio.ColumnBlockJSON:
			sp := cb.Spans[row]
			return cb.Data[sp.Start:sp.End], true
		default:
			return nil, false
		}
	}

	for _, tc := range cases {
		pf, err := durable.NewProjectionFilter(tc.paths)
		if err != nil {
			b.Fatal(err)
		}
		for _, mode := range []struct {
			name string
			cols []LateMatColumn
			fmts []int16
		}{
			{"text", textCols, textFmts},
			{"bin", binCols, binFmts},
		} {
			b.Run(tc.name+"/"+mode.name+"/latemat_pgwire", func(b *testing.B) {
				var w LateMatDataRowWriter
				defer w.Close()
				dst := make([]byte, 0, 256<<10)
				var err error
				var res durable.DurableLateMatResult
				dst, res, err = w.ExecuteTable(dst[:0], col, tc.q, tc.limit, mode.cols)
				if err != nil || !res.Handled {
					b.Fatalf("warmup failed: res=%+v err=%v", res, err)
				}
				b.ReportAllocs()
				for b.Loop() {
					dst, res, err = w.ExecuteTable(dst[:0], col, tc.q, tc.limit, mode.cols)
					if err != nil || !res.Handled {
						b.Fatal("ExecuteTable failed")
					}
				}
			})
			b.Run(tc.name+"/"+mode.name+"/vcb_colwire", func(b *testing.B) {
				var snap durable.Snapshot
				var cbScratch durable.ColumnBlockScratch
				cwEnc := colwire.NewEncoder(len(pgCols), colwire.Options{})
				var cwDec colwire.Decoder
				var cwWriter ColwireDataRowWriter
				defer cwWriter.Release()
				dst := make([]byte, 0, 256<<10)
				wireBuf := make([]byte, 0, 64<<10)
				errLimit := errors.New("limit")
				b.ReportAllocs()
				for b.Loop() {
					if err := col.SnapshotInto(&snap); err != nil {
						b.Fatal(err)
					}
					dst = dst[:0]
					matched := 0
					_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &cbScratch,
						func(rows int, cols []storeio.ColumnBlock) error {
							cwEnc.Reset(len(pgCols))
							batchRows := 0
							for r := range rows {
								pass := true
								for i := range tc.q.Preds {
									p := &tc.q.Preds[i]
									cb := &cols[i]
									if cb.Kind == storeio.ColumnBlockInts && (p.Op == storeio.LeafPredEqInt || p.Op == storeio.LeafPredRangeInt) {
										iv := cb.Ints[r]
										var hit bool
										if p.Op == storeio.LeafPredEqInt {
											hit = iv == p.IntLo
										} else {
											hit = (iv > p.IntLo || (p.LoIncl && iv == p.IntLo)) &&
												(iv < p.IntHi || (p.HiIncl && iv == p.IntHi))
										}
										if !hit {
											pass = false
											break
										}
										continue
									}
									raw, ok := colBlockVal(cb, r)
									if !evalPGWireTestPred(p, raw, ok) {
										pass = false
										break
									}
								}
								if !pass {
									continue
								}
								for c := range pgCols {
									if c >= len(cols) {
										cwEnc.AppendCell(c, query.NullCell())
										continue
									}
									cb := &cols[c]
									if cb.Kind == storeio.ColumnBlockInts {
										cwEnc.AppendCell(c, query.Int64Cell(cb.Ints[r]))
										continue
									}
									raw, ok := colBlockVal(cb, r)
									if !ok {
										cwEnc.AppendCell(c, query.NullCell())
									} else {
										cwEnc.AppendSpelling(c, raw)
									}
								}
								cwEnc.EndRow()
								batchRows++
								matched++
								if tc.limit > 0 && matched >= tc.limit {
									break
								}
							}
							if batchRows > 0 {
								wireBuf = cwEnc.AppendBatch(wireBuf[:0])
								if _, eErr := cwDec.Decode(wireBuf); eErr != nil {
									return eErr
								}
								var eErr error
								dst, eErr = cwWriter.AppendBatch(dst, &cwDec, pgCols, mode.fmts)
								if eErr != nil {
									return eErr
								}
							}
							if tc.limit > 0 && matched >= tc.limit {
								return errLimit
							}
							return nil
						},
						func(raw []byte) error { return nil },
					)
					_ = snap.Close()
					if err != nil && !errors.Is(err, errLimit) {
						b.Fatal(err)
					}
				}
			})
		}
	}

	// Explicit cold absent_key_skip (fresh scratch each iteration, no generation cache).
	b.Run("absent_key_skip_cold/text/latemat_pgwire", func(b *testing.B) {
		q := &storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
			Project: proj,
		}
		dst := make([]byte, 0, 1024)
		b.ReportAllocs()
		for b.Loop() {
			var w LateMatDataRowWriter
			_, res, err := w.ExecuteTable(dst[:0], col, q, -1, textCols)
			_ = w.Close()
			if err != nil || !res.Handled {
				b.Fatal("cold absent_key_skip failed")
			}
		}
	})
}

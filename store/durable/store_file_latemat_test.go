package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func makeDurableLateMatRichDocs(n int) [][]byte {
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

func makeDurableLateMatOpt24Docs(n int) [][]byte {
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

func makeDurableLateMatMixedAPIDocs(n int) [][]byte {
	docs := make([][]byte, n)
	for i := range n {
		switch i % 3 {
		case 0:
			docs[i] = fmt.Appendf(nil, `{"a":%d,"b":%d,"id":%d}`, i%5, i*3, i)
		case 1:
			docs[i] = fmt.Appendf(nil, `{"b":%d,"c":"s%d","id":%d}`, i*3, i%7, i)
		default:
			docs[i] = fmt.Appendf(nil, `{"a":%d,"d":%t,"id":%d}`, i%5, i%2 == 0, i)
		}
	}
	return docs
}

func openDurableLateMatTable(tb testing.TB, name string, docs [][]byte) (*Table, *os.File) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), name+".vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	col, err := Create(f, Options{Durability: DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		tb.Fatal(err)
	}
	for base := 0; base < len(docs); base += 64 {
		end := min(base+64, len(docs))
		if err := col.Update(func(b *WriteBatch) error {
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

func evalDurablePred(p *storeio.LeafPredicate, raw []byte, present bool) bool {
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
	case storeio.LeafPredEqDecimal, storeio.LeafPredRangeDecimal:
		// Parse simple decimal scaled by 100 for test verification.
		if !isNull && len(raw) > 0 && raw[0] != '"' {
			s := string(raw)
			parts := strings.Split(s, ".")
			var v int64
			for _, ch := range parts[0] {
				v = v*10 + int64(ch-'0')
			}
			sc := uint8(0)
			if len(parts) == 2 {
				for _, ch := range parts[1] {
					v = v*10 + int64(ch-'0')
					sc++
				}
			}
			for sc < p.DecLo.Scale {
				v *= 10
				sc++
			}
			lo, hi, li, hiI := p.DecLo.Mant, p.DecHi.Mant, p.LoIncl, p.HiIncl
			if p.Op == storeio.LeafPredEqDecimal {
				hi, li, hiI = lo, true, true
			}
			hit = (v > lo || (li && v == lo)) && (v < hi || (hiI && v == hi))
		}
	case storeio.LeafPredEqString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.Equal(raw[1:len(raw)-1], p.Str)
		}
	case storeio.LeafPredPrefixString:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			hit = bytes.HasPrefix(raw[1:len(raw)-1], p.Str)
		}
	case storeio.LeafPredInStrings:
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
			inner := raw[1 : len(raw)-1]
			for _, nd := range p.Strs {
				if bytes.Equal(inner, nd) {
					hit = true
					break
				}
			}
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

func columnBlockValue(cb *storeio.ColumnBlock, row int) (raw []byte, present bool) {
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

func bruteDurableColumnBlocks(t *testing.T, snap *Snapshot, q *storeio.LeafQuery, limit int) ([][]string, []uint64) {
	t.Helper()
	var gotVals [][]string
	var gotMasks []uint64
	var tapeBuf [128]vibejson.IndexEntry
	if err := snap.RangeRaw(func(k, v []byte) error {
		if limit >= 0 && len(gotVals) >= limit {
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
			if !evalDurablePred(&q.Preds[i], val, ok) {
				return nil
			}
		}
		if len(q.OrPreds) > 0 {
			hit := false
			for i := range q.OrPreds {
				val, ok := fields[string(q.OrPreds[i].Key)]
				if evalDurablePred(&q.OrPreds[i], val, ok) {
					hit = true
					break
				}
			}
			if !hit {
				return nil
			}
		}
		rowVals := make([]string, len(q.Project))
		var mm uint64
		for c, pk := range q.Project {
			if val, ok := fields[string(pk)]; ok {
				rowVals[c] = string(val)
			} else {
				mm |= uint64(1) << uint(c)
			}
		}
		gotVals = append(gotVals, rowVals)
		gotMasks = append(gotMasks, mm)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return gotVals, gotMasks
}

func assertDurableLateMatParity(t *testing.T, name string, col *Table, q *storeio.LeafQuery, limit int) DurableLateMatResult {
	t.Helper()
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	wantVals, wantMasks := bruteDurableColumnBlocks(t, snap, q, limit)

	var sc DurableLateMatScratch
	defer sc.Close()
	var gotVals [][]string
	var gotMasks []uint64
	res, err := col.ExecuteLateMat(q, limit, &sc, func(row int, vals [][]byte, missingMask uint64) error {
		out := make([]string, len(vals))
		for c, v := range vals {
			if missingMask&(uint64(1)<<uint(c)) == 0 {
				out[c] = string(v)
			}
		}
		gotVals = append(gotVals, out)
		gotMasks = append(gotMasks, missingMask)
		return nil
	})
	if err != nil {
		t.Fatalf("%s: unexpected err: %v", name, err)
	}
	if !res.Handled {
		t.Fatalf("%s: expected Handled=true", name)
	}
	if res.Matched != len(wantVals) || len(gotVals) != len(wantVals) {
		t.Fatalf("%s: matched=%d got=%d want=%d (leaves=%d skipped=%d sc=%d)",
			name, res.Matched, len(gotVals), len(wantVals), res.Leaves, res.SkippedLeaves, res.ShortCircuitLeaves)
	}
	for i := range wantVals {
		if gotMasks[i] != wantMasks[i] || !slices.Equal(gotVals[i], wantVals[i]) {
			t.Fatalf("%s: row %d mismatch got=%v(0x%x) want=%v(0x%x)", name, i, gotVals[i], gotMasks[i], wantVals[i], wantMasks[i])
		}
	}
	return res
}

func TestDurableLateMatParity(t *testing.T) {
	const n = 4096

	// 1. Rich all-codec multi-leaf .vjc table.
	col, f := openDurableLateMatTable(t, "rich", makeDurableLateMatRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	t.Run("rich_compound_and_proj", func(t *testing.T) {
		assertDurableLateMatParity(t, "rich_compound_and_proj", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 500, IntHi: 2500, LoIncl: true, HiIncl: true},
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				{Key: []byte("price"), Op: storeio.LeafPredRangeDecimal, DecLo: storeio.ALPDecimal{Mant: 10000, Scale: 2}, DecHi: storeio.ALPDecimal{Mant: 60000, Scale: 2}, LoIncl: true, HiIncl: true},
				{Key: []byte("url"), Op: storeio.LeafPredPrefixString, Str: []byte("https://api.example.com/")},
			},
			Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
		}, -1)
	})

	t.Run("rich_or_null_negate", func(t *testing.T) {
		assertDurableLateMatParity(t, "rich_or_null_negate", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("umbrella"), Negate: true},
			},
			OrPreds: []storeio.LeafPredicate{
				{Key: []byte("note"), Op: storeio.LeafPredIsNull},
				{Key: []byte("ip"), Op: storeio.LeafPredEqIPv4, IPv4: [4]byte{10, 0, 0, 0}},
			},
			Project: [][]byte{[]byte("id"), []byte("note"), []byte("ip")},
		}, -1)
	})

	t.Run("rich_short_circuit_0pct", func(t *testing.T) {
		res := assertDurableLateMatParity(t, "rich_short_circuit_0pct", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999},
				{Key: []byte("url"), Op: storeio.LeafPredPrefixString, Str: []byte("https://")},
			},
			Project: [][]byte{[]byte("id")},
		}, -1)
		if res.ShortCircuitLeaves != res.Leaves || res.Leaves < 2 {
			t.Fatalf("expected all %d leaves short-circuited, got %+v", res.Leaves, res)
		}
	})

	t.Run("rich_absent_key_skip", func(t *testing.T) {
		res := assertDurableLateMatParity(t, "rich_absent_key_skip", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1},
			},
			Project: [][]byte{[]byte("id")},
		}, -1)
		if res.SkippedLeaves != res.Leaves || res.Leaves < 2 {
			t.Fatalf("expected all %d leaves skipped by template, got %+v", res.Leaves, res)
		}
	})

	t.Run("rich_limit_early_stop", func(t *testing.T) {
		full := assertDurableLateMatParity(t, "rich_full", col, &storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
			Project: [][]byte{[]byte("id"), []byte("tenant")},
		}, -1)
		lim := assertDurableLateMatParity(t, "rich_limit_5", col, &storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
			Project: [][]byte{[]byte("id"), []byte("tenant")},
		}, 5)
		if lim.Matched != 5 || lim.Leaves >= full.Leaves {
			t.Fatalf("expected early leaf stop (lim=%+v full=%+v)", lim, full)
		}
		var sc DurableLateMatScratch
		zero, err := col.ExecuteLateMat(&storeio.LeafQuery{Project: [][]byte{[]byte("id")}}, 0, &sc, nil)
		if err != nil || !zero.Handled || zero.Matched != 0 || zero.Leaves != 0 {
			t.Fatalf("limit=0 got %+v err=%v", zero, err)
		}
	})

	// 2. Sparse union opt24 multi-leaf .vjc table.
	t.Run("opt24_union", func(t *testing.T) {
		uCol, uFile := openDurableLateMatTable(t, "opt24", makeDurableLateMatOpt24Docs(n))
		defer func() { _ = uCol.Close(); _ = uFile.Close() }()
		assertDurableLateMatParity(t, "opt24_missing", uCol, &storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("k00"), Op: storeio.LeafPredIsMissing}},
			Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
		}, -1)
		assertDurableLateMatParity(t, "opt24_present_or", uCol, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("k00"), Op: storeio.LeafPredIsNotNull}},
			OrPreds: []storeio.LeafPredicate{
				{Key: []byte("k01"), Op: storeio.LeafPredPrefixString, Str: []byte("v1")},
				{Key: []byte("k02"), Op: storeio.LeafPredIsNotNull},
			},
			Project: [][]byte{[]byte("id"), []byte("k00"), []byte("k01")},
		}, -1)
	})

	// 3. Multi-shape mixed_api .vjc table.
	t.Run("mixed_api", func(t *testing.T) {
		mCol, mFile := openDurableLateMatTable(t, "mixed_api", makeDurableLateMatMixedAPIDocs(n))
		defer func() { _ = mCol.Close(); _ = mFile.Close() }()
		assertDurableLateMatParity(t, "mixed_api_range", mCol, &storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("b"), Op: storeio.LeafPredRangeInt, IntLo: 100, IntHi: 900, LoIncl: true, HiIncl: true}},
			Project: [][]byte{[]byte("id"), []byte("a"), []byte("b")},
		}, -1)
	})

	// 4. Dirty primaryUnifiedOverlay cleanly declines (Handled=false, err=nil).
	t.Run("dirty_overlay_declines", func(t *testing.T) {
		dCol, dFile := openDurableLateMatTable(t, "dirty", makeDurableLateMatRichDocs(256))
		defer func() { _ = dCol.Close(); _ = dFile.Close() }()
		if err := dCol.Update(func(b *WriteBatch) error {
			return b.Put([]byte("k00000000"), []byte(`{"id":0,"tenant":"dirty"}`))
		}); err != nil {
			t.Fatal(err)
		}
		if !dCol.primaryUnifiedOverlay.hasPending() {
			t.Skip("buffered write folded immediately; overlay already clean")
		}
		var sc DurableLateMatScratch
		defer sc.Close()
		calls := 0
		res, err := dCol.ExecuteLateMat(&storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 0}},
			Project: [][]byte{[]byte("id")},
		}, -1, &sc, func(row int, vals [][]byte, missingMask uint64) error {
			calls++
			return nil
		})
		if err != nil || res.Handled || calls != 0 {
			t.Fatalf("dirty overlay expected Handled=false err=nil calls=0, got res=%+v err=%v calls=%d", res, err, calls)
		}
	})

	// 5. Overflow rows cleanly decline (Handled=false, err=nil).
	t.Run("overflow_declines", func(t *testing.T) {
		big := fmt.Appendf(nil, `{"id":0,"blob":"%s"}`, strings.Repeat("x", 8192))
		oCol, oFile := openDurableLateMatTable(t, "overflow", [][]byte{big})
		defer func() { _ = oCol.Close(); _ = oFile.Close() }()
		var sc DurableLateMatScratch
		defer sc.Close()
		calls := 0
		res, err := oCol.ExecuteLateMat(&storeio.LeafQuery{
			Preds:   []storeio.LeafPredicate{{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 0}},
			Project: [][]byte{[]byte("id")},
		}, -1, &sc, func(row int, vals [][]byte, missingMask uint64) error {
			calls++
			return nil
		})
		if err != nil || res.Handled || calls != 0 {
			t.Fatalf("overflow expected Handled=false err=nil calls=0, got res=%+v err=%v calls=%d", res, err, calls)
		}
	})
}

func TestDurableLateMatZeroAllocs(t *testing.T) {
	col, f := openDurableLateMatTable(t, "zalloc", makeDurableLateMatRichDocs(4096))
	defer func() { _ = col.Close(); _ = f.Close() }()
	var sc DurableLateMatScratch
	defer sc.Close()
	visit := func(row int, vals [][]byte, missingMask uint64) error { return nil }

	check := func(name string, q *storeio.LeafQuery, limit int) {
		t.Helper()
		res, err := col.ExecuteLateMat(q, limit, &sc, visit)
		if err != nil || !res.Handled {
			t.Fatalf("%s warmup failed: res=%+v err=%v", name, res, err)
		}
		if allocs := alloctest.PerRun(50, func() {
			r, err := col.ExecuteLateMat(q, limit, &sc, visit)
			if err != nil || !r.Handled {
				t.Fatal("ExecuteLateMat failed")
			}
		}); allocs != 0 {
			t.Fatalf("%s table allocs/run = %.2f, want 0", name, allocs)
		}
		snap, err := col.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		if allocs := alloctest.PerRun(50, func() {
			r, err := snap.ExecuteLateMat(q, limit, &sc, visit)
			if err != nil || !r.Handled {
				t.Fatal("snap ExecuteLateMat failed")
			}
		}); allocs != 0 {
			t.Fatalf("%s snapshot allocs/run = %.2f, want 0", name, allocs)
		}
	}

	check("sel_1pct", &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1200, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
		},
		Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
	}, -1)
	check("short_circuit_0pct", &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999},
			{Key: []byte("url"), Op: storeio.LeafPredPrefixString, Str: []byte("https://")},
		},
		Project: [][]byte{[]byte("id")},
	}, -1)
	check("absent_key_skip", &storeio.LeafQuery{
		Preds:   []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
		Project: [][]byte{[]byte("id")},
	}, -1)
	check("limit_10", &storeio.LeafQuery{
		Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
		Project: [][]byte{[]byte("id"), []byte("price")},
	}, 10)
}

func BenchmarkDurableLateMat(b *testing.B) {
	const n = 16384
	col, f := openDurableLateMatTable(b, "bench16k", makeDurableLateMatRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	cases := []struct {
		name  string
		limit int
		q     *storeio.LeafQuery
		paths []string
	}{
		{
			name:  "sel_0.1pct",
			limit: -1,
			paths: []string{"/id", "/tenant", "/price", "/url"},
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 5000, IntHi: 5064, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
			},
		},
		{
			name:  "sel_1pct",
			limit: -1,
			paths: []string{"/id", "/tenant", "/price", "/url"},
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 4000, IntHi: 4650, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
			},
		},
		{
			name:  "sel_10pct",
			limit: -1,
			paths: []string{"/id", "/tenant", "/price", "/url"},
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 2000, IntHi: 8500, LoIncl: true, HiIncl: true},
					{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
				},
				Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
			},
		},
		{
			name:  "sel_50pct",
			limit: -1,
			paths: []string{"/id", "/tenant", "/price", "/url"},
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 0, IntHi: 8191, LoIncl: true, HiIncl: true},
				},
				Project: [][]byte{[]byte("id"), []byte("price"), []byte("url")},
			},
		},
		{
			name:  "short_circuit_0pct",
			limit: -1,
			paths: []string{"/id", "/url"},
			q: &storeio.LeafQuery{
				Preds: []storeio.LeafPredicate{
					{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999},
					{Key: []byte("url"), Op: storeio.LeafPredPrefixString, Str: []byte("https://")},
				},
				Project: [][]byte{[]byte("id")},
			},
		},
		{
			name:  "absent_key_skip",
			limit: -1,
			paths: []string{"/missing_col", "/id"},
			q: &storeio.LeafQuery{
				Preds:   []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
				Project: [][]byte{[]byte("id")},
			},
		},
		{
			name:  "limit_10",
			limit: 10,
			paths: []string{"/id", "/tenant", "/price"},
			q: &storeio.LeafQuery{
				Preds:   []storeio.LeafPredicate{{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")}},
				Project: [][]byte{[]byte("id"), []byte("price")},
			},
		},
	}

	visit := func(row int, vals [][]byte, missingMask uint64) error { return nil }
	for _, tc := range cases {
		pf, err := NewProjectionFilter(tc.paths)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name+"/late_mat", func(b *testing.B) {
			var sc DurableLateMatScratch
			defer sc.Close()
			if _, err := col.ExecuteLateMat(tc.q, tc.limit, &sc, visit); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				res, err := col.ExecuteLateMat(tc.q, tc.limit, &sc, visit)
				if err != nil || !res.Handled {
					b.Fatal("ExecuteLateMat failed")
				}
			}
		})
		b.Run(tc.name+"/visit_col_blocks", func(b *testing.B) {
			var snap Snapshot
			var cbScratch ColumnBlockScratch
			errLimit := errors.New("limit")
			b.ReportAllocs()
			for b.Loop() {
				if err := col.SnapshotInto(&snap); err != nil {
					b.Fatal(err)
				}
				matched := 0
				_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &cbScratch,
					func(rows int, cols []storeio.ColumnBlock) error {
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
								raw, ok := columnBlockValue(cb, r)
								if !evalDurablePred(p, raw, ok) {
									pass = false
									break
								}
							}
							if pass {
								for c := range tc.q.Project {
									if c < len(cols) {
										_, _ = columnBlockValue(&cols[c], r)
									}
								}
								matched++
								if tc.limit > 0 && matched >= tc.limit {
									return errLimit
								}
							}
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

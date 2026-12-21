package colwire

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson"
)

var (
	eventTypes = []string{"view", "click", "scroll", "purchase", "signup"}
	countries  = []string{"PT", "DE", "FR", "US", "BR", "JP"}
)

func jsonDocsRow(r *rand.Rand, i int) string {
	return fmt.Sprintf(`{"user":%d,"name":%q,"active":%t,"score":%d,"tags":[%q,%q],"city":%q}`,
		r.IntN(100000), benchText(r, 6, 14), r.IntN(2) == 0, r.IntN(1000),
		statuses[r.IntN(5)], statuses[r.IntN(5)], []string{"Lisbon", "Porto", "Berlin", "Paris"}[r.IntN(4)])
}

func jsonEventsRow(r *rand.Rand, i int) string {
	ref := ""
	if r.IntN(5) != 0 {
		ref = fmt.Sprintf(`,"ref":%q`, "https://example.com/p/"+strconv.Itoa(r.IntN(500)))
	}
	return fmt.Sprintf(`{"ts":%q,"type":%q,"user_id":%d,"session":%d,"duration_ms":%d,"amount":%s,"geo":{"country":%q,"lat":%s,"lon":%s}%s}`,
		benchTS(i, r), eventTypes[r.IntN(len(eventTypes))], 10000+r.IntN(5000), 900000+i/7, r.IntN(30000),
		strconv.FormatFloat(float64(r.IntN(100000))/100+0.01, 'f', -1, 64),
		countries[r.IntN(len(countries))],
		strconv.FormatFloat(float64(r.IntN(18000000)-9000000)/1e5+0.00001, 'f', -1, 64),
		strconv.FormatFloat(float64(r.IntN(36000000)-18000000)/1e5+0.00001, 'f', -1, 64), ref)
}

func jsonHeteroRow(r *rand.Rand, i int) string {
	switch i % 3 {
	case 0:
		return fmt.Sprintf(`{"kind":"click","x":%d,"y":%d,"target":%q}`, r.IntN(1920), r.IntN(1080), "#btn-"+strconv.Itoa(r.IntN(40)))
	case 1:
		return fmt.Sprintf(`{"kind":"purchase","order":%d,"total":%s,"currency":%q,"items":%d}`,
			5000000+i, strconv.FormatFloat(float64(r.IntN(99900)+100)/100, 'f', -1, 64), []string{"EUR", "USD"}[r.IntN(2)], 1+r.IntN(9))
	default:
		return fmt.Sprintf(`{"kind":"error","code":%d,"message":%q,"retry":%t}`, 400+r.IntN(4)*100+r.IntN(4), benchText(r, 10, 40), r.IntN(2) == 0)
	}
}

func jsonArraysRow(r *rand.Rand, i int) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"id":%d,"scores":[`, i)
	for k, n := 0, r.IntN(6); k < n; k++ {
		if k > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(r.IntN(100)))
	}
	b.WriteString(`],"dims":[`)
	for k := 0; k < 3; k++ {
		if k > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(r.IntN(4096)))
	}
	fmt.Fprintf(&b, `],"label":%q}`, statuses[r.IntN(5)])
	return b.String()
}

// jsonEdgeRow mixes every irregularity the SHAPED encoding must keep
// byte-exact.
func jsonEdgeRow(r *rand.Rand, i int) string {
	nums := []string{"0", "-0", "1e5", "1.50", "1E+2", "123456789012345678901234", "0.1", "-12.25",
		"9223372036854775807", "-9223372036854775808", "9223372036854775808", "-0.0", "0.000001", "12345678901234567.8", "1.0"}
	strs := []string{`"plain"`, `"a\nb"`, `"\u00e9t\u00e9"`, `"é"`, `"q\"uote"`, `""`, `"\/"`, `"tab\there"`}
	switch i % 9 {
	case 0:
		return fmt.Sprintf("{ \"a\" : %s ,\n \"b\": [1, 2] }", nums[r.IntN(len(nums))])
	case 1:
		return fmt.Sprintf(`{"k\"ey":%s,"n":%s,"s":%s}`, strs[r.IntN(len(strs))], nums[r.IntN(len(nums))], strs[r.IntN(len(strs))])
	case 2:
		return fmt.Sprintf(`{"a":%d,"a":%d,"a":{"a":%s}}`, r.IntN(10), r.IntN(10), nums[r.IntN(len(nums))])
	case 3:
		return strings.Repeat(`{"d":`, 20) + strconv.Itoa(r.IntN(9)) + strings.Repeat("}", 20)
	case 4:
		vals := []string{"1", `"x"`, "null", "true", "false", `{"z":1}`, "[1,2]", "[]", "{}", `[{"a":1}]`, "2.5", "[1, 2]", `["a","b",null,1.5]`}
		return fmt.Sprintf(`{"v":%s,"w":%s}`, vals[r.IntN(len(vals))], vals[r.IntN(len(vals))])
	case 5:
		return []string{"[1,2,3]", "[]", `[{"a":1}]`, `["x"]`, "[ 1 ]", "{}", `[[1],[2]]`}[r.IntN(7)]
	case 6:
		return fmt.Sprintf(`{"rand_%d":%d}`, r.IntN(1000), r.IntN(1000))
	case 7:
		return fmt.Sprintf(`{"list":[%s,%s,%s],"e":[]}`, nums[r.IntN(len(nums))], strs[r.IntN(len(strs))], nums[r.IntN(len(nums))])
	default:
		return fmt.Sprintf(`{"t":%q,"m":%q}`, benchTS(i, r), "ü\u2028"+strconv.Itoa(r.IntN(50)))
	}
}

func addJSONGenerators(t testing.TB, m map[string]gen) {
	m["json_docs"] = jsonGen(t, jsonDocsRow)
	m["json_events"] = jsonGen(t, jsonEventsRow)
	m["json_hetero"] = jsonGen(t, jsonHeteroRow)
	m["json_arrays"] = jsonGen(t, jsonArraysRow)
	m["json_edge"] = jsonGen(t, jsonEdgeRow)
	m["json_edge_mixed"] = jsonGen(t, func(r *rand.Rand, i int) string {
		if r.IntN(4) == 0 {
			return jsonEdgeRow(r, r.IntN(9))
		}
		return jsonEventsRow(r, i)
	})
}

func jsonColumn(t testing.TB, rows int, row func(*rand.Rand, int) string) []query.Cell {
	r := rand.New(rand.NewPCG(uint64(rows), 3))
	src := make([]query.Cell, rows)
	for i := range src {
		src[i] = mustCell(t, row(r, i))
	}
	return src
}

// shapedEnc reports whether column col of buf parsed as a SHAPED vector.
func shapedEnc(t *testing.T, buf []byte, col int) bool {
	var ws Workspace
	bt, err := ParseBatch(buf, &ws)
	if err != nil {
		t.Fatal(err)
	}
	c := &bt.cols[col]
	for i := 0; i < c.nchild; i++ {
		if c.child[i].kind == kindJSON && c.child[i].shaped != nil {
			return true
		}
	}
	return false
}

func TestShapedJSONRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  func(*rand.Rand, int) string
	}{{"docs", jsonDocsRow}, {"events", jsonEventsRow}, {"hetero", jsonHeteroRow}, {"arrays", jsonArraysRow}, {"edge", jsonEdgeRow}} {
		for _, rows := range []int{2, 9, 100, 4096} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, rows), func(t *testing.T) {
				src := jsonColumn(t, rows, tc.row)
				for _, opts := range []Options{{forceBytesEnc: encShaped}, {}, {CompressThreshold: 1, MinCompressSavingPct: 1}} {
					buf := roundTrip(t, src, rows, 1, opts)
					if opts.forceBytesEnc == encShaped && !shapedEnc(t, buf, 0) {
						t.Fatalf("forced SHAPED not used")
					}
					checkPaths(t, buf, src)
					checkLazy(t, buf, src)
				}
			})
		}
	}
}

func TestShapedJSONChosen(t *testing.T) {
	for _, row := range []func(*rand.Rand, int) string{jsonDocsRow, jsonEventsRow, jsonHeteroRow, jsonArraysRow} {
		src := jsonColumn(t, 4096, row)
		var b Builder
		b.Reset(1)
		for _, c := range src {
			b.Append(0, c)
		}
		for _, opts := range []Options{{Compression: CompressNone}, {CompressThreshold: 1, MinCompressSavingPct: 1}} {
			buf, err := b.AppendBatch(nil, opts)
			if err != nil {
				t.Fatal(err)
			}
			if !shapedEnc(t, buf, 0) {
				t.Fatalf("SHAPED not chosen for %q", src[0].String())
			}
		}
	}
}

// checkPaths compares JSONPath answers against vibejson on the source text.
func checkPaths(t *testing.T, buf []byte, src []query.Cell) {
	t.Helper()
	var ws Workspace
	bt, err := ParseBatch(buf, &ws)
	if err != nil {
		t.Fatal(err)
	}
	paths := [][]string{{}, {"a"}, {"user"}, {"tags"}, {"geo"}, {"geo", "lat"}, {"ref"}, {"kind"}, {"total"},
		{"scores"}, {"a", "a"}, {"k\"ey"}, {"v"}, {"v", "z"}, {"w", "z"}, {"d", "d", "d"}, {"list"}, {"missing"}, {"t"}, {"b"}}
	var p JSONPath
	var got []byte
	for _, keys := range paths {
		bt.CompileJSONPath(0, keys, &p)
		ptr := ""
		for _, k := range keys {
			ptr += "/" + strings.ReplaceAll(strings.ReplaceAll(k, "~", "~0"), "/", "~1")
		}
		for r := range src {
			var ok bool
			got, ok = p.Append(r, got[:0])
			var want []byte
			wok := false
			if src[r].Kind() == query.TypeJSON {
				v, found, err := vibejson.GetRaw(src[r].Payload(), ptr)
				if err == nil && found {
					want, wok = v.Bytes(), true
				}
			}
			if ok != wok || !bytes.Equal(got, want) {
				t.Fatalf("path %q row %d doc %s: got %q,%v want %q,%v", keys, r, src[r].Payload(), got, ok, want, wok)
			}
		}
	}
}

func TestShapedJSONCorruption(t *testing.T) {
	src := jsonColumn(t, 300, jsonEdgeRow)
	var b Builder
	b.Reset(1)
	for _, c := range src {
		b.Append(0, c)
	}
	buf, err := b.AppendBatch(nil, Options{forceBytesEnc: encShaped})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(5, 5))
	ws := &Workspace{Limits: DecodeLimits{MaxBodyBytes: 1 << 20}}
	var dst []query.Cell
	var p JSONPath
	mut := make([]byte, len(buf))
	for i := 0; i < 20000; i++ {
		copy(mut, buf)
		for k := 1 + r.IntN(3); k > 0; k-- {
			mut[headerSize+r.IntN(len(mut)-headerSize)] ^= byte(1 + r.IntN(255))
		}
		ws.Validate = i&1 == 0
		bt, err := ParseBatch(mut[:len(mut)-r.IntN(2)], ws)
		if err != nil {
			continue
		}
		dst = bt.DecodeRowMajor(dst)
		bt.CompileJSONPath(0, []string{"a"}, &p)
		for row := 0; row < bt.Rows(); row++ {
			p.Append(row, nil)
		}
	}
}

func TestShapedJSONZeroAlloc(t *testing.T) {
	src := jsonColumn(t, 4096, jsonEventsRow)
	var b Builder
	var out []byte
	enc := func() {
		b.Reset(1)
		for _, c := range src {
			b.Append(0, c)
		}
		var err error
		out, err = b.AppendBatch(out[:0], Options{Compression: CompressNone})
		if err != nil {
			t.Fatal(err)
		}
	}
	enc()
	if a := testing.AllocsPerRun(5, enc); a != 0 {
		t.Fatalf("encode allocs %v", a)
	}
	var ws Workspace
	var dst []query.Cell
	var p JSONPath
	var got []byte
	keys := []string{"geo", "lat"}
	dec := func() {
		bt, err := ParseBatch(out, &ws)
		if err != nil {
			t.Fatal(err)
		}
		dst = bt.DecodeRowMajor(dst)
		bt.CompileJSONPath(0, keys, &p)
		for r := 0; r < bt.Rows(); r++ {
			got, _ = p.Append(r, got[:0])
		}
	}
	dec()
	if a := testing.AllocsPerRun(5, dec); a != 0 {
		t.Fatalf("decode allocs %v", a)
	}
}

func TestPutNumbersU(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 9))
	var buf, buf2 [64]byte
	for i := 0; i < 200000; i++ {
		x := int64(r.Uint64()) >> (r.IntN(64))
		if i < 3000 {
			x = int64(i) - 1500
		}
		ob := unsafe.Pointer(&buf[0])
		n := putIntU(ob, 0, x)
		if string(buf[:n]) != strconv.FormatInt(x, 10) {
			t.Fatalf("putIntU(%d) = %q", x, buf[:n])
		}
		s := 1 + r.IntN(18)
		f := int64(r.Uint64() % pow10u[s])
		ip := x % 1000000
		if ip < 0 {
			f = -f
		}
		n = putDecU(ob, 0, ip, f, s)
		m := putDec(buf2[:], 0, ip, f, s)
		if string(buf[:n]) != string(buf2[:m]) {
			t.Fatalf("putDecU %q vs putDec %q", buf[:n], buf2[:m])
		}
	}
}

// checkLazy checks LazyJSON: AppendJSON before and Cell after
// materialization both reproduce the source.
func checkLazy(t *testing.T, buf []byte, src []query.Cell) {
	t.Helper()
	ws := &Workspace{LazyJSON: true}
	bt, err := ParseBatch(buf, ws)
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for r := range src {
		got = bt.AppendJSON(r, 0, got[:0])
		if want := src[r].AppendJSON(nil); !bytes.Equal(got, want) {
			t.Fatalf("lazy AppendJSON row %d: %q want %q", r, got, want)
		}
	}
	rm := bt.DecodeRowMajor(nil)
	for r := range src {
		checkCell(t, "lazy rowmajor", rm[r], src[r])
		if g := bt.AppendJSON(r, 0, nil); !bytes.Equal(g, src[r].AppendJSON(nil)) {
			t.Fatalf("materialized AppendJSON row %d", r)
		}
	}
}

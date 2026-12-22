package tableaccess

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

// pushDocs covers every kind a pushed comparison meets: integers, decimal
// and exponent spellings, int64 overflow, strings with and without escapes,
// bools, explicit null, absence, containers and duplicate keys.
func pushDocs() map[string]string {
	cells := []string{
		`0`, `1`, `-1`, `5`, `7`, `42`, `9223372036854775807`, `-9223372036854775808`,
		`99999999999999999999`, `5.0`, `4.5`, `5e0`, `0.5e1`, `-0`, `1e400`,
		`"a"`, `"abc"`, `"ab\u0063"`, `"b"`, `""`, `"5"`, `"\u00e9"`,
		`true`, `false`, `null`, `[1]`, `{"x":1}`,
	}
	rows := map[string]string{}
	i := 0
	for _, n := range append(cells, "") {
		for _, s := range []string{`"abc"`, `5`, `null`, ""} {
			var members []string
			if n != "" {
				members = append(members, `"n":`+n)
			}
			if s != "" {
				members = append(members, `"s":`+s)
			}
			members = append(members, `"b":`+[]string{"true", "false", "null"}[i%3])
			if i%7 == 0 && n != "" {
				members = append([]string{`"n":"shadowed"`}, members...) // duplicate key: last wins
			}
			key := fmt.Sprintf("k%04d", i)
			rows[key] = "{" + strings.Join(members, ",") + "}"
			i++
		}
	}
	return rows
}

// The WHERE clauses the differential test runs. Each is either pushed whole
// or, where the engine evaluates something the source cannot, not at all.
var pushWheres = []string{
	`n > 5`, `n >= 5`, `n < 5`, `n <= 5`, `n = 5`, `n <> 5`, `n != 5`,
	`n > -1`, `n = 0`, `n < 9223372036854775807`, `n > 4.5`, `n = 5.0`, `n >= 1e1`,
	`s = 'abc'`, `s > 'ab'`, `s < 'b'`, `s <> 'abc'`, `s = ''`, `s >= 'é'`,
	`b = true`, `b = false`, `b <> true`,
	`n IS NULL`, `n IS NOT NULL`, `s IS NULL`, `b IS NOT NULL`,
	`n > 1 AND s = 'abc'`, `n >= 0 AND n <= 42 AND b = true`, `n IS NOT NULL AND s <> 'abc'`,
	`n > 5 OR s = 'abc'`, `NOT (n > 5)`, `n + 1 > 6`, `s LIKE 'a%'`, `n IN (1, 5)`,
}

func queryFilterKeys(t *testing.T, where string, rows map[string]string, args ...any) ([]string, error) {
	t.Helper()
	d, err := query.PrepareDML("DELETE FROM t WHERE " + where)
	if err != nil {
		return nil, err
	}
	exec := &query.Exec{}
	defer exec.Release()
	var keys []string
	f, err := d.Filter(exec, args, func(key, _ []byte) error {
		keys = append(keys, string(key))
		return nil
	})
	if err != nil {
		return nil, err
	}
	sorted := make([]string, 0, len(rows))
	for k := range rows {
		sorted = append(sorted, k)
	}
	slices.Sort(sorted)
	for _, k := range sorted {
		if err := f.Add([]byte(k), []byte(rows[k])); err != nil {
			return nil, err
		}
	}
	if err := f.Done(); err != nil {
		return nil, err
	}
	slices.Sort(keys)
	return keys, nil
}

// A pushed-down WHERE keeps exactly the rows the query engine's own filter
// keeps, on every backend.
func TestPushdownMatchesQueryFilter(t *testing.T) {
	rows := pushDocs()
	pushed := 0
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, _, closeFn := be.open(t, rows)
			defer closeFn()
			r := reader()
			// The backend's own spelling of each row: the file engine stores a
			// canonical form.
			stored := map[string]string{}
			if err := r.Scan(context.Background(), Span{}, nil, 0, func(b *RowBatch) error {
				for i := 0; i < b.Len(); i++ {
					stored[string(b.Key(i))] = string(b.Doc(i))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			for _, where := range pushWheres {
				d, err := query.PrepareDML("DELETE FROM t WHERE " + where)
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				terms, complete, err := d.FilterTerms(nil, nil)
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				if !complete {
					if len(terms) != 0 {
						t.Fatalf("%s: incomplete conjunction reported %d terms", where, len(terms))
					}
					continue
				}
				pushed++
				push, err := PushdownFromFilter(terms, nil)
				if err != nil {
					t.Fatalf("%s: %v", where, err)
				}
				want, err := queryFilterKeys(t, where, rows)
				if err != nil {
					t.Fatalf("%s: query filter: %v", where, err)
				}
				var got []string
				for _, batchRows := range []int{0, 3} {
					got = got[:0]
					if err := r.Scan(context.Background(), Span{}, push, batchRows, func(b *RowBatch) error {
						if b.Len() == 0 {
							t.Fatal("empty batch delivered")
						}
						for i := 0; i < b.Len(); i++ {
							got = append(got, string(b.Key(i)))
							if string(b.Doc(i)) != stored[string(b.Key(i))] {
								t.Fatalf("%s: row %s doc %s, stored %s", where, b.Key(i), b.Doc(i), stored[string(b.Key(i))])
							}
						}
						return nil
					}); err != nil {
						t.Fatalf("%s: %v", where, err)
					}
					slices.Sort(got)
					if !slices.Equal(got, want) {
						t.Fatalf("%s [%s]: pushdown kept %d rows %v\nquery kept %d rows %v", where, push, len(got), got, len(want), want)
					}
				}
			}
		})
	}
	if pushed == 0 {
		t.Fatal("no WHERE clause was pushed")
	}
	for _, where := range []string{`n > 5 OR s = 'abc'`, `n + 1 > 6`} {
		d, _ := query.PrepareDML("DELETE FROM t WHERE " + where)
		if _, complete, _ := d.FilterTerms(nil, nil); complete {
			t.Fatalf("%s: reported pushable", where)
		}
	}
	for _, where := range []string{`n > 5`, `n IS NULL`, `s = 'abc' AND b = true`} {
		d, _ := query.PrepareDML("DELETE FROM t WHERE " + where)
		if _, complete, _ := d.FilterTerms(nil, nil); !complete {
			t.Fatalf("%s: not pushable", where)
		}
	}
}

// Random conjunctions over random documents agree with the query engine.
func TestPushdownRandomConjunctions(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	rows := pushDocs()
	reader, _, closeFn := openHeap(t, rows)
	defer closeFn()
	r := reader()
	leaves := pushWheres[:26]
	for i := 0; i < 200; i++ {
		n := 1 + rng.Intn(3)
		parts := make([]string, n)
		for j := range parts {
			parts[j] = leaves[rng.Intn(len(leaves))]
		}
		where := strings.Join(parts, " AND ")
		d, err := query.PrepareDML("DELETE FROM t WHERE " + where)
		if err != nil {
			t.Fatal(err)
		}
		terms, complete, err := d.FilterTerms(nil, nil)
		if err != nil || !complete {
			t.Fatalf("%s: complete=%v err=%v", where, complete, err)
		}
		push, err := PushdownFromFilter(terms, nil)
		if err != nil {
			t.Fatal(err)
		}
		want, err := queryFilterKeys(t, where, rows)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		if err := r.Scan(context.Background(), Span{}, push, 0, func(b *RowBatch) error {
			for i := 0; i < b.Len(); i++ {
				got = append(got, string(b.Key(i)))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("%s: pushdown kept %v, query kept %v", where, got, want)
		}
	}
}

func TestPushdownProjection(t *testing.T) {
	rows := map[string]string{
		"a": `{"id":"a","n":1,"big":"xxxxxxxxxxxxxxxx","s":"keep"}`,
		"b": `{"id":"b","n":9,"big":"yyyyyyyyyyyyyyyy"}`,
		"c": `{ "s" : "x\"y" , "n" : 3 , "id":"c"}`,
	}
	push, err := NewPushdown([]string{"n", "s", "id"},
		[]Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte("5")}}, []int{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": `{"s":"keep","n":1}`, "c": `{"s":"x\"y","n":3}`}
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, _, closeFn := be.open(t, rows)
			defer closeFn()
			got := map[string]string{}
			if err := reader().Scan(context.Background(), Span{}, push, 0, func(b *RowBatch) error {
				for i := 0; i < b.Len(); i++ {
					got[string(b.Key(i))] = string(b.Doc(i))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("projected %v, want %v", got, want)
			}
		})
	}
}

// A transaction's staged rows pass through the same pushdown as the base's.
func TestPushdownOverStagedWrites(t *testing.T) {
	rows := seedRows(50)
	push, err := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("40")}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, be := range backends() {
		t.Run(be.name, func(t *testing.T) {
			reader, publisher, closeFn := be.open(t, rows)
			defer closeFn()
			txn := NewLocalTxn(map[string]LocalTable{"t": {Reader: reader(), Publisher: publisher}}, false)
			w, _ := txn.Writer("t")
			ctx := context.Background()
			_ = storeRow(ctx, w, []byte("k0001"), []byte(`{"n":100}`)) // now qualifies
			_ = storeRow(ctx, w, []byte("k0045"), []byte(`{"n":1}`))   // no longer qualifies
			_ = deleteRow(ctx, w, []byte("k0046"))
			_ = storeRow(ctx, w, []byte("zz"), []byte(`{"n":41}`))
			view, _ := txn.Reader("t")
			got := scanKeys(t, view, push)
			want := []string{"k0001", "k0040", "k0041", "k0042", "k0043", "k0044", "k0047", "k0048", "k0049", "zz"}
			if !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func scanKeys(t *testing.T, r Reader, push *Pushdown) []string {
	t.Helper()
	var got []string
	if err := r.Scan(context.Background(), Span{}, push, 4, func(b *RowBatch) error {
		for i := 0; i < b.Len(); i++ {
			got = append(got, string(b.Key(i)))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	return got
}

func TestPushdownCodecRoundTrip(t *testing.T) {
	push, err := NewPushdown([]string{"n", "s", "b", "x/y~"},
		[]Term{
			{Column: 0, Op: OpGT, Kind: LitNumber, Lit: []byte("-12.5e3")},
			{Column: 1, Op: OpEQ, Kind: LitString, Lit: []byte("a\"b")},
			{Column: 2, Op: OpNE, Kind: LitBool, Lit: []byte("true")},
			{Column: 3, Op: OpIsNull},
			{Column: 0, Op: OpLT, Kind: LitNull},
		}, []int{3, 1})
	if err != nil {
		t.Fatal(err)
	}
	wire := push.AppendBinary([]byte("prefix"))[len("prefix"):]
	back, n, err := DecodePushdown(append(wire, "trailer"...))
	if err != nil {
		t.Fatal(err)
	}
	if n != len(wire) || back.String() != push.String() || !bytes.Equal(back.AppendBinary(nil), wire) {
		t.Fatalf("round trip: %d of %d bytes, %s vs %s", n, len(wire), back, push)
	}
	whole, _ := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpGT, Kind: LitNumber, Lit: []byte("5")}}, nil)
	t.Logf("wire: %d bytes for %s; %d bytes for %s", len(wire), push, len(whole.AppendBinary(nil)), whole)
	for i := 0; i < len(wire); i++ {
		if _, _, err := DecodePushdown(wire[:i]); err == nil {
			t.Fatalf("truncated spec of %d bytes decoded", i)
		}
	}
}

func FuzzDecodePushdown(f *testing.F) {
	push, _ := NewPushdown([]string{"n", "s"},
		[]Term{{Column: 0, Op: OpGE, Kind: LitNumber, Lit: []byte("5")}, {Column: 1, Op: OpNotNull}}, []int{1})
	f.Add(push.AppendBinary(nil))
	f.Add([]byte{})
	f.Add([]byte{1, 1, 'n', 1, 0, 1, 2, 1, '5', 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		p, n, err := DecodePushdown(data)
		if err != nil {
			return
		}
		if n > len(data) {
			t.Fatalf("consumed %d of %d bytes", n, len(data))
		}
		// A decoded spec re-encodes to the bytes it came from, and runs.
		if !bytes.Equal(p.AppendBinary(nil), data[:n]) {
			t.Fatalf("re-encoding differs")
		}
		var b RowBatch
		b.Append([]byte("k"), []byte(`{"n":5,"s":"x","b":null}`))
		var e PushEval
		_ = e.Apply(p, &b, 0)
	})
}

// BenchmarkScanPushdown scans 64Ki rows keeping 10% (n < 6554). above-scan
// is the filter as the statement layer runs it today: every row goes to the
// sink and through the query engine's filter, which copies it again.
// pushdown evaluates the same WHERE at the source; project also cuts each
// kept document to one column. delivered-B/row is the key and document
// bytes the sink receives per scanned row; batch-B is the batch buffer the
// scan retains, its peak memory.
func BenchmarkScanPushdown(b *testing.B) {
	rows := seedRows(64 << 10)
	const where = `n < 6554`
	d, err := query.PrepareDML("DELETE FROM t WHERE " + where)
	if err != nil {
		b.Fatal(err)
	}
	terms, complete, err := d.FilterTerms(nil, nil)
	if err != nil || !complete {
		b.Fatalf("not pushable: %v", err)
	}
	push, _ := PushdownFromFilter(terms, nil)
	project, _ := PushdownFromFilter(terms, []string{"n"})
	for _, be := range backends() {
		reader, _, closeFn := be.open(b, rows)
		r := reader()
		ctx := context.Background()
		run := func(b *testing.B, push *Pushdown, above bool) {
			var scanned, kept, delivered int
			exec := &query.Exec{}
			defer exec.Release()
			visit := func(key, doc []byte) error { kept++; return nil }
			var f *query.Filter
			sink := func(batch *RowBatch) error {
				for i := 0; i < batch.Len(); i++ {
					delivered += len(batch.Key(i)) + len(batch.Doc(i))
					if above {
						if err := f.Add(batch.Key(i), batch.Doc(i)); err != nil {
							return err
						}
					}
				}
				if !above {
					kept += batch.Len()
				}
				return nil
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if above {
					if f, err = d.Filter(exec, nil, visit); err != nil {
						b.Fatal(err)
					}
				}
				if err := r.Scan(ctx, Span{}, push, 0, sink); err != nil {
					b.Fatal(err)
				}
				if above {
					if err := f.Done(); err != nil {
						b.Fatal(err)
					}
				}
				scanned += len(rows)
			}
			if kept != b.N*6554 {
				b.Fatalf("kept %d rows, want %d", kept, b.N*6554)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(scanned), "ns/row")
			b.ReportMetric(float64(delivered)/float64(scanned), "delivered-B/row")
			var batchBytes int
			switch r := r.(type) {
			case *HeapReader:
				batchBytes = cap(r.batch.views)*24 + cap(r.eval.proj)
			case *DurableReader:
				batchBytes = cap(r.batch.data) + cap(r.batch.off)*4
			}
			b.ReportMetric(float64(batchBytes), "batch-B")
		}
		b.Run(be.name+"/above-scan", func(b *testing.B) { run(b, nil, true) })
		b.Run(be.name+"/pushdown", func(b *testing.B) { run(b, push, false) })
		b.Run(be.name+"/pushdown-project", func(b *testing.B) { run(b, project, false) })
		closeFn()
	}
}

// topField agrees with the validating pointer lookup on every document it
// accepts, including last-occurrence duplicates and nested strings.
func TestTopFieldMatchesPointer(t *testing.T) {
	docs := []string{
		`{}`, ` { "a" : 1 , "b":"x\"}" ,"a":[1,{"a":2}],"c":{"d":"]"}} `, `{"a":"\\"}`,
		`{"a":null,"b":true}`, `{"a\u0062":1}`, `[1]`, `{"a":-1.5e3}`, `{"x":"\\\"","a":"y"}`,
	}
	for _, d := range docs {
		for _, name := range []string{"a", "b", "c", "ab", "z"} {
			val, found, ok := topField([]byte(d), name)
			if !ok {
				continue
			}
			ptr, _ := NewPushdown([]string{name}, nil, nil)
			raw, has, err := ptr.columns[0].pointer.GetRaw([]byte(d))
			if err != nil || has != found || string(raw.Src) != string(val) {
				t.Fatalf("%s %s: topField %q %v, pointer %q %v %v", d, name, val, found, raw.Src, has, err)
			}
		}
	}
}

// BenchmarkPushEval isolates the evaluator on one cache-resident batch of
// 1024 lent rows: an integer comparison keeping 10%.
func BenchmarkPushEval(b *testing.B) {
	docs := make([][]byte, 1024)
	keys := make([][]byte, 1024)
	for i := range docs {
		keys[i] = []byte(fmt.Sprintf("k%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"id":"k%04d","n":%d}`, i, i))
	}
	push, _ := NewPushdown([]string{"n"}, []Term{{Column: 0, Op: OpLT, Kind: LitNumber, Lit: []byte("103")}}, nil)
	var batch RowBatch
	var e PushEval
	b.ReportAllocs()
	for b.Loop() {
		batch.Reset()
		for i := range docs {
			batch.appendBorrowed(keys[i], docs[i])
		}
		if err := e.Apply(push, &batch, 0); err != nil {
			b.Fatal(err)
		}
		if batch.Len() != 103 {
			b.Fatalf("kept %d", batch.Len())
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(docs)), "ns/row")
}

// The keys PostgreSQL 16 selects for each WHERE from
//
//	t(id text, n bigint, d numeric, s text COLLATE "C", b boolean)
//
// holding pgRows. A pushed WHERE must select the same ones; a WHERE marked
// above must not be pushed at all.
func TestPushdownMatchesPostgres(t *testing.T) {
	pgRows := map[string]string{
		"a": `{"n":5,"d":5.0,"s":"abc","b":true}`,
		"b": `{"n":-1,"d":4.50,"s":"ab","b":false}`,
		"c": `{"n":null,"s":null,"b":null}`,
		"d": `{"n":9223372036854775807,"d":1e20,"s":"","b":true}`,
		"e": `{"n":-9223372036854775808,"d":-0.0,"s":"\u00e9","b":null}`,
		"f": `{"n":0,"d":5.000000000000000000001,"s":"b","b":false}`,
		"g": `{"n":42,"d":null,"s":"5","b":true}`,
		"h": `{"d":5,"s":"a\"b\\c","b":false}`,
	}
	cases := []struct {
		where, keys string
		above       bool
	}{
		{"n > 5", "dg", false}, {"n >= 5", "adg", false}, {"n < 5", "bef", false}, {"n <= 5", "abef", false},
		{"n = 5", "a", false}, {"n <> 5", "bdefg", false}, {"n <> 5 AND b = true", "dg", false},
		{"n > 4.5", "adg", false}, {"n = 5.0", "a", false}, {"n < 9223372036854775807", "abefg", false},
		{"d = 5", "ah", false}, {"d > 5", "df", false}, {"d <= 5.0", "abeh", false}, {"d = 0", "e", false},
		{"d < 1e20", "abefh", false},
		{"s = 'abc'", "a", false}, {"s > 'ab'", "aef", false}, {"s < 'b'", "abdgh", false},
		{"s <> ''", "abefgh", false}, {"s >= 'é'", "e", false}, {`s = 'a"b\c'`, "h", false},
		{"b = true", "adg", false}, {"b <> true", "bfh", false}, {"b = false", "bfh", false},
		{"n IS NULL", "ch", false}, {"n IS NOT NULL AND s <> 'abc'", "bdefg", false},
		{"n IS NULL AND s IS NULL", "c", false}, {"n > 1 AND s = 'abc'", "a", false},
		{"n > 5 OR s = 'abc'", "adg", true}, {"n + 1 > 6", "", true}, {"n / 0 > 1 AND s = 'zz'", "", true},
	}
	for _, be := range backends() {
		reader, _, closeFn := be.open(t, pgRows)
		r := reader()
		for _, c := range cases {
			d, err := query.PrepareDML("DELETE FROM t WHERE " + c.where)
			if err != nil {
				t.Fatalf("%s: %v", c.where, err)
			}
			terms, complete, err := d.FilterTerms(nil, nil)
			if err != nil {
				t.Fatalf("%s: %v", c.where, err)
			}
			if complete == c.above {
				t.Fatalf("%s: pushed=%v", c.where, complete)
			}
			if c.above {
				continue
			}
			push, err := PushdownFromFilter(terms, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(scanKeys(t, r, push), ""); got != c.keys {
				t.Errorf("%s %s: kept %q, PostgreSQL %q", be.name, c.where, got, c.keys)
			}
		}
		closeFn()
	}
}

// NULL literals and literals of another kind than the column. route says
// where each WHERE is evaluated, so no case passes by being skipped. A
// pushed WHERE keeps what the query engine keeps; engine is set where the
// engine itself differs from PostgreSQL, which reads a quoted literal as the
// column's type while a document field has none to read it as.
func TestPushdownNullAndMixedKindLiterals(t *testing.T) {
	const (
		pushed  = "pushed"
		above   = "above"
		refused = "refused"
	)
	rows := map[string]string{
		"a": `{"n":5,"d":5.0,"b":true}`, "b": `{"n":-1,"d":4.50,"b":false}`, "c": `{"n":null}`,
		"g": `{"n":42,"d":null,"b":true}`, "h": `{"d":5,"b":false}`,
	}
	same := "same"
	for _, c := range []struct {
		where    string
		args     []any
		route    string
		postgres string
		engine   string
	}{
		{"n = ?", []any{nil}, above, "", same}, {"n <> ?", []any{nil}, above, "", same},
		{"n > ?", []any{nil}, above, "", same}, {"n <= ?", []any{nil}, above, "", same},
		{"n > 1 AND d = ?", []any{nil}, above, "", same},
		{"n = NULL", nil, refused, "", same}, {"n <> NULL", nil, refused, "", same},
		{"n < '5'", nil, pushed, "b", "abg"}, {"n = '5'", nil, pushed, "a", ""},
		{"n <> '5'", nil, pushed, "bg", "abg"}, {"d = '5'", nil, pushed, "ah", ""},
		{"b > false", nil, pushed, "ag", same}, {"NOT (n > 5)", nil, above, "ab", same},
		{"NOT (n IS NULL)", nil, pushed, "abg", same},
	} {
		kept, err := queryFilterKeys(t, c.where, rows, c.args...)
		if (err != nil) != (c.route == refused) {
			t.Errorf("%s %v: engine error %v, want route %s", c.where, c.args, err, c.route)
		}
		if err != nil {
			continue
		}
		want := c.postgres
		if c.engine != same {
			want = c.engine
		}
		if got := strings.Join(kept, ""); got != want {
			t.Errorf("%s %v: engine kept %q, want %q", c.where, c.args, got, want)
		}
		d, err := query.PrepareDML("DELETE FROM t WHERE " + c.where)
		if err != nil {
			t.Fatal(err)
		}
		terms, complete, err := d.FilterTerms(c.args, nil)
		if err != nil {
			t.Fatal(err)
		}
		if complete != (c.route == pushed) {
			t.Errorf("%s %v: pushed=%v, want route %s", c.where, c.args, complete, c.route)
		}
		if !complete {
			continue
		}
		push, err := PushdownFromFilter(terms, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, be := range backends() {
			reader, _, closeFn := be.open(t, rows)
			if got := strings.Join(scanKeys(t, reader(), push), ""); got != want {
				t.Errorf("%s %s %v: pushed kept %q, want %q", be.name, c.where, c.args, got, want)
			}
			closeFn()
		}
	}
}

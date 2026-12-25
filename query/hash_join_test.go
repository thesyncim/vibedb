package query

import (
	"errors"
	"fmt"
	"hash/maphash"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

// A hash join returns the rows of the whole-relation executor whether the
// build side fits, takes partitions, or holds more rows of one key than fit.
func TestHashJoinMatchesWholeRelations(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	table := func(n int, key func(i int) string) []string {
		docs := make([]string, n)
		for i := range docs {
			docs[i] = fmt.Sprintf(`{"id":%d,"k":%s,"pad":%q}`, i, key(i), strings.Repeat("p", rng.IntN(60)))
		}
		return docs
	}
	random := func(i int) string {
		switch rng.IntN(10) {
		case 0:
			return "null"
		case 1:
			return "7"
		case 2:
			return fmt.Sprintf("%d.0", rng.IntN(100))
		}
		return fmt.Sprint(rng.IntN(100))
	}
	hot := func(i int) string {
		if i%50 == 49 {
			return fmt.Sprint(i)
		}
		return "1"
	}
	inputs := []struct {
		name string
		a, b []string
	}{
		{"random", table(300, random), table(400, random)},
		{"hot", table(150, hot), table(200, hot)},
		{"hotbuild", table(5, hot), table(700, hot)},
		{"hotprobe", table(700, hot), table(5, hot)},
		{"nulls", table(300, func(int) string { return "null" }), table(300, random)},
		{"empty", nil, table(300, random)},
		{"emptybuild", table(300, random), nil},
		{"both", nil, nil},
	}
	defer func() { hashJoinClosed = nil }()
	for _, kind := range []string{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"} {
		for _, rest := range []string{
			"b ON a.k=b.k", "b ON b.k=a.k AND a.id<b.id", "b ON a.k=b.k WHERE a.id IS NULL OR b.id IS NULL OR b.id>20",
		} {
			text := "SELECT a.id,b.id FROM a " + kind + " " + rest
			for _, in := range inputs {
				s, err := PrepareStatement(text)
				if err != nil {
					t.Fatal(text, err)
				}
				want, err := wholeRows(s, namedDocs(t, map[string][]string{"a": in.a, "b": in.b}))
				if err != nil {
					t.Fatal(text, err)
				}
				dir := t.TempDir()
				for _, memory := range []int64{0, 64 << 10, 8 << 10, 600, 1} {
					var e Exec
					e.Options = ExecOptions{IntermediateBytes: memory, SpillDirectory: dir}
					spills, splits, closed := false, 0, 0
					hashJoinClosed = func(s bool, n int) { spills, splits, closed = s, n, closed+1 }
					for _, src := range []memoryPages{{}, {whole: true}} {
						src.inputs = [][]string{in.a, in.b}
						got, err := drainPages(t, s, &e, &src, nil)
						if err != nil || !maps.Equal(got, want) {
							t.Fatalf("%s %s memory=%d whole=%t: %v\ngot  %d %v\nwant %d %v", text, in.name, memory, src.whole, err, len(got), got, len(want), want)
						}
					}
					if closed != 2 || memory == 0 && spills || in.name == "hot" && memory == 600 && (!spills || splits == 0) {
						t.Fatalf("%s %s memory=%d closed=%d spilled=%t splits=%d", text, in.name, memory, closed, spills, splits)
					}
					e.Release()
				}
				if files, _ := os.ReadDir(dir); len(files) != 0 {
					t.Fatalf("%s left %d scratch files", text, len(files))
				}
				s.Release()
			}
		}
	}
}

// More matches than one run may hold divide the probe rows, not the answer.
func TestHashJoinManyMatches(t *testing.T) {
	docs := make([]string, 600)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"id":%d,"k":1}`, i)
	}
	for _, kind := range []string{"JOIN", "LEFT JOIN", "FULL JOIN"} {
		s, err := PrepareStatement("SELECT a.id,b.id FROM a " + kind + " b ON a.k=b.k AND a.id<>b.id")
		if err != nil {
			t.Fatal(err)
		}
		e := Exec{Options: ExecOptions{IntermediateBytes: 256 << 10, ResultRows: -1}}
		src := memoryPages{inputs: [][]string{docs, docs}}
		got, err := drainPages(t, s, &e, &src, nil)
		if err != nil || len(got) != 600*599 {
			t.Fatal(kind, len(got), err)
		}
		e.Release()
		s.Release()
	}
}

// A comparison without an operator fails alike in memory and on disk, where
// the rows that show it are in different partitions.
func TestHashJoinKeyDomains(t *testing.T) {
	var a, b []string
	for i := range 200 {
		a = append(a, fmt.Sprintf(`{"id":%d,"k":%d}`, i, i))
		b = append(b, fmt.Sprintf(`{"id":%d,"k":%d}`, i, i))
	}
	b = append(b, `{"id":200,"k":"x"}`)
	for _, text := range []string{
		"SELECT a.id,b.id FROM a JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a LEFT JOIN b ON b.k=a.k",
		"SELECT a.id,b.id FROM a RIGHT JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a FULL JOIN b ON a.k=b.k",
	} {
		s, err := PrepareStatement(text)
		if err != nil {
			t.Fatal(err)
		}
		_, want := wholeRows(s, namedDocs(t, map[string][]string{"a": a, "b": b}))
		for _, memory := range []int64{0, 2 << 10} {
			e := Exec{Options: ExecOptions{IntermediateBytes: memory}}
			src := memoryPages{inputs: [][]string{a, b}}
			_, got := drainPages(t, s, &e, &src, nil)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s memory=%d: %v, want %v", text, memory, got, want)
			}
			e.Release()
		}
		s.Release()
	}
}

func TestHashJoinSpillFailures(t *testing.T) {
	s, err := PrepareStatement("SELECT a.id,b.id FROM a FULL JOIN b ON a.k=b.k")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	docs := joinDocs("a", 400, 2, "padding")
	dir := t.TempDir()
	e := Exec{Options: ExecOptions{IntermediateBytes: 4 << 10, SpillDirectory: dir, SpillBytes: 1 << 10}}
	defer e.Release()
	src := memoryPages{inputs: [][]string{docs, docs}}
	if _, err := drainPages(t, s, &e, &src, nil); !errors.Is(err, ErrSpillBudget) {
		t.Fatal(err)
	}
	e.Options.SpillBytes = 0
	for fail := 1; fail < 4; fail++ {
		src := memoryPages{inputs: [][]string{docs, docs}, fail: fail}
		if _, err := drainPages(t, s, &e, &src, nil); src.reads >= fail && !errors.Is(err, errTestPage) {
			t.Fatal(fail, err)
		}
	}
	// A client that stops reading closes the driver between two pages.
	var d PageDriver
	if err := d.Open(s, &e, nil, PageLimits{Input: 64, Output: 64}); err != nil {
		t.Fatal(err)
	}
	src = memoryPages{inputs: [][]string{docs, docs}}
	if _, ok, err := d.Next(&src); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("%d scratch files", len(files))
	}
	src = memoryPages{inputs: [][]string{docs, docs}}
	got, err := drainPages(t, s, &e, &src, nil)
	want, wholeErr := wholeRows(s, namedDocs(t, map[string][]string{"a": docs, "b": docs}))
	if err != nil || wholeErr != nil || !maps.Equal(got, want) {
		t.Fatal(len(got), len(want), err, wholeErr)
	}
}

func TestHashJoinWarmAllocations(t *testing.T) {
	for _, text := range []string{
		"SELECT x.id,y.id FROM a x JOIN a y ON x.id=y.k",
		"SELECT x.id,y.id FROM a x LEFT JOIN a y ON x.id=y.k",
		"SELECT x.id,y.id FROM a x FULL JOIN a y ON x.id=y.k",
	} {
		s, err := PrepareStatement(text)
		if err != nil {
			t.Fatal(err)
		}
		docs := make([][]byte, 200)
		for i, doc := range joinDocs("a", len(docs), 2, "") {
			docs[i] = []byte(doc)
		}
		src := bytePages{docs: docs}
		var e Exec
		var d PageDriver
		run := func() {
			src.at = [2]int{}
			if err := d.Open(s, &e, nil, PageLimits{Input: 64, Output: 64, Retain: 256 << 10}); err != nil {
				t.Fatal(err)
			}
			for {
				if _, ok, err := d.Next(&src); err != nil {
					t.Fatal(err)
				} else if !ok {
					break
				}
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
		}
		for range 3 {
			run()
		}
		if n := alloctest.PerRun(50, run); n != 0 {
			t.Errorf("%s: %v allocations", text, n)
		}
		s.Release()
		e.Release()
	}
}

type bytePages struct {
	docs [][]byte
	at   [2]int
}

func (p *bytePages) Rewind(int) bool { return false }

func (p *bytePages) ReadPage(i, rows int, sink *PageSink) (bool, error) {
	for ; p.at[i] < len(p.docs) && sink.Rows() < rows; p.at[i]++ {
		if err := sink.Append(p.docs[p.at[i]]); err != nil {
			return false, err
		}
	}
	return p.at[i] < len(p.docs), nil
}

func TestHashJoinEscapedKeys(t *testing.T) {
	var h hashJoin
	h.seeds[0] = maphash.MakeSeed()
	for _, path := range []string{"/a", "/b"} {
		p, err := vibejson.CompilePointer(path)
		if err != nil {
			t.Fatal(err)
		}
		h.keys[0], h.kinds[0] = append(h.keys[0], p), append(h.kinds[0], 0)
	}
	var want uint64
	for i, doc := range []string{`{"a":"café","b":123}`, `{"a":"caf\u00e9","b":"\u003123"}`, `{"a":"café","b":"123"}`} {
		got, ok, err := h.hash(0, []byte(doc))
		if err != nil || !ok || i != 0 && got != want {
			t.Fatal(doc, got, ok, err)
		}
		want = got
	}
}

func TestParseFastIntFloat64MatchesStrconv(t *testing.T) {
	cases := []string{
		"", "-", "0", "-0", "1", "-1", "42", "-999999999999999",
		"999999999999999", "1000000000000000", "9007199254740993",
		"1.0", "1e5", "+1", " 1", "abc", "12a",
	}
	for _, s := range cases {
		got, ok := parseFastIntFloat64([]byte(s))
		if !ok {
			continue
		}
		want, err := strconv.ParseFloat(s, 64)
		if err != nil || got != want || math.Signbit(got) != math.Signbit(want) {
			t.Fatalf("parseFastIntFloat64(%q) = %v, want %v (err=%v)", s, got, want, err)
		}
	}
}

func TestHashJoinBatchHashZeroAllocs(t *testing.T) {
	var h hashJoin
	h.seeds[0] = maphash.MakeSeed()
	p, err := vibejson.CompilePointer("/k")
	if err != nil {
		t.Fatal(err)
	}
	h.keys[0], h.kinds[0] = append(h.keys[0], p), append(h.kinds[0], 0)
	docs := make([][]byte, 64)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"id":%d,"k":%d}`, i, i*3-17)
	}
	hashes := make([]uint64, len(docs))
	oks := make([]bool, len(docs))
	if n := alloctest.PerRun(50, func() {
		if err := h.hashBatch(0, docs, hashes, oks); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("hashBatch allocated %.2f times per run, want 0", n)
	}
}

// BenchmarkHashJoin joins 5,000 rows in memory, through partitions, and as
// the pairs of small pages that the hash join replaces.
func BenchmarkHashJoin(b *testing.B) {
	docs := make([][]byte, 5000)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"id":%d,"k":%d}`, i, i%2500)
	}
	for _, mode := range []struct {
		name   string
		memory int64
		off    bool
	}{{"memory", 0, false}, {"partitioned", 128 << 10, false}, {"pagepairs", 0, true}} {
		b.Run(mode.name, func(b *testing.B) {
			defer func(v bool) { hashJoinDisabled = v }(hashJoinDisabled)
			hashJoinDisabled = mode.off
			s, err := PrepareStatement("SELECT x.id,y.id FROM a x JOIN a y ON x.k=y.id")
			if err != nil {
				b.Fatal(err)
			}
			defer s.Release()
			e := Exec{Options: ExecOptions{IntermediateBytes: mode.memory}}
			defer e.Release()
			b.ReportAllocs()
			for b.Loop() {
				src := bytePages{docs: docs}
				var d PageDriver
				if err := d.Open(s, &e, nil, PageLimits{Input: 1024, Output: 32, Retain: 256 << 10}); err != nil {
					b.Fatal(err)
				}
				n := 0
				for {
					c, ok, err := d.Next(&src)
					if err != nil {
						b.Fatal(err)
					}
					if !ok {
						break
					}
					for c.Next() {
						n++
					}
				}
				if err := d.Close(); err != nil || n != len(docs) {
					b.Fatal(n, err)
				}
			}
		})
	}
}

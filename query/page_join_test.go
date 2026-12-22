package query

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// memoryPages is a page source over in-memory tables. With rewinds unset it
// behaves like a remote scan, which can be read only once.
type memoryPages struct {
	inputs  [][]string
	at      []int
	rewinds bool
	whole   bool // deliver an input at once, as a scan that cannot pause
	reads   int
	fail    int // fail the read with this number
}

var errTestPage = errors.New("test page")

func (m *memoryPages) Rewind(i int) bool {
	if len(m.at) < len(m.inputs) {
		m.at = make([]int, len(m.inputs))
	}
	m.at[i] = 0
	return m.rewinds
}

func (m *memoryPages) ReadPage(i, rows int, sink *PageSink) (bool, error) {
	if len(m.at) < len(m.inputs) {
		m.at = make([]int, len(m.inputs))
	}
	m.reads++
	if m.reads == m.fail {
		return false, errTestPage
	}
	in := m.inputs[i]
	for m.at[i] < len(in) && (m.whole || sink.Rows() < rows) {
		if err := sink.Append([]byte(in[m.at[i]])); err != nil {
			return false, err
		}
		m.at[i]++
	}
	return m.at[i] < len(in), nil
}

func drainPages(t testing.TB, s *Statement, e *Exec, src PageSource, args []any) (map[string]int, error) {
	t.Helper()
	var d PageDriver
	defer d.Close()
	if err := d.Open(s, e, args, PageLimits{Input: 1024, Output: 32, Retain: 256 << 10}); err != nil {
		return nil, err
	}
	got := map[string]int{}
	for {
		c, ok, err := d.Next(src)
		if err != nil || !ok {
			return got, err
		}
		for c.Next() {
			var row strings.Builder
			for i := range s.Columns() {
				row.Write(c.Cell(i).AppendJSON(nil))
				row.WriteByte('|')
			}
			got[row.String()]++
		}
	}
}

// wholeRows runs the statement once over whole relations.
func wholeRows(s *Statement, named []NamedSnapshot) (map[string]int, error) {
	var e Exec
	defer e.Release()
	c, err := s.RunInto(&e, FromNamedSnapshots(named, s.Table()), nil)
	if err != nil {
		return nil, err
	}
	rows := map[string]int{}
	for c.Next() {
		var row strings.Builder
		for i := range s.Columns() {
			row.Write(c.Cell(i).AppendJSON(nil))
			row.WriteByte('|')
		}
		rows[row.String()]++
	}
	return rows, nil
}

func namedDocs(t testing.TB, tables map[string][]string) []NamedSnapshot {
	t.Helper()
	var named []NamedSnapshot
	for name, docs := range tables {
		b := new(store.ScanBatch)
		for _, doc := range docs {
			if _, err := b.Append([]byte(doc)); err != nil {
				t.Fatal(err)
			}
		}
		named = append(named, NamedSnapshot{Name: name, Snapshot: b.Snapshot()})
	}
	return named
}

func joinDocs(table string, n, repeat int, pad string) []string {
	docs := make([]string, n)
	for i := range docs {
		k := fmt.Sprint(i / repeat)
		if i%11 == 10 {
			k = "null"
		}
		docs[i] = fmt.Sprintf(`{"id":%d,"k":%s,"t":%q,"pad":%q}`, i, k, table, pad)
	}
	return docs
}

// Paged joins return exactly the rows of the whole-relation executor for
// every join kind, size and kind of source, with logs in memory and on disk.
func TestPageJoinMatchesWholeRelations(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("pagepairs=%t", disabled), func(t *testing.T) {
			defer func(v bool) { hashJoinDisabled = v }(hashJoinDisabled)
			hashJoinDisabled = disabled
			testPageJoinMatchesWholeRelations(t)
		})
	}
}

func testPageJoinMatchesWholeRelations(t *testing.T) {
	statements := []string{
		"SELECT a.id,b.id FROM a JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a LEFT JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a RIGHT JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a FULL JOIN b ON a.k=b.k",
		"SELECT a.id,b.id FROM a FULL JOIN b ON a.k=b.k AND a.id>7 WHERE b.id IS NULL OR a.id IS NULL",
		"SELECT a.id,b.id FROM a LEFT JOIN b ON a.k<b.k AND b.id<3",
		"SELECT a.id,b.id FROM a RIGHT JOIN b ON a.k<b.k AND a.id<3",
		"SELECT x.id,y.id FROM a x FULL JOIN a y ON x.id=y.k",
		"SELECT x.id,y.id FROM a x RIGHT JOIN a y ON x.id=y.k",
		"SELECT a.id,b.id,c.id FROM a JOIN b ON a.k=b.id JOIN c ON b.id=c.id",
		"SELECT a.id,b.id,c.id FROM a FULL JOIN b ON a.id=b.id AND a.id>=5 LEFT JOIN c ON b.id=c.id AND b.id<10",
		"SELECT a.id,b.id,c.id FROM a LEFT JOIN b ON a.id=b.id AND a.id<10 RIGHT JOIN c ON b.id=c.id",
		"SELECT x.id,y.id,c.id FROM a x JOIN a y ON x.id=y.id AND x.id<0 FULL JOIN c ON y.id=c.id",
	}
	pad := strings.Repeat("p", 6000)
	for _, sizes := range [][3]int{{0, 0, 0}, {0, 5, 5}, {5, 0, 5}, {1, 1, 1}, {31, 64, 65}, {64, 32, 64}, {70, 130, 90}} {
		for _, text := range statements {
			s, err := PrepareStatement(text)
			if err != nil {
				t.Fatal(text, err)
			}
			tables := map[string][]string{"a": joinDocs("a", sizes[0], 2, pad), "b": joinDocs("b", sizes[1], 3, pad), "c": joinDocs("c", sizes[2], 1, "")}
			named := namedDocs(t, tables)
			want, err := wholeRows(s, named)
			if err != nil {
				t.Fatal(text, err)
			}
			var e Exec
			for _, src := range []memoryPages{{}, {rewinds: true}, {whole: true}} {
				for i := range s.tree.From {
					src.inputs = append(src.inputs, tables[s.tree.From[i].Name])
				}
				for range 2 {
					src.at = nil
					got, err := drainPages(t, s, &e, &src, nil)
					if err != nil || !maps.Equal(got, want) {
						t.Fatalf("%s sizes=%v rewinds=%t whole=%t: %v\ngot  %d %v\nwant %d %v", text, sizes, src.rewinds, src.whole, err, len(got), got, len(want), want)
					}
				}
			}
			s.Release()
			e.Release()
		}
	}
}

// A read that fails after some rows surfaces its error, and the driver
// opens again.
func TestPageJoinReadError(t *testing.T) {
	s, err := PrepareStatement("SELECT a.id,b.id FROM a FULL JOIN b ON a.id=b.id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	docs := joinDocs("a", 300, 1, "")
	var e Exec
	defer e.Release()
	for fail := 1; fail < 9; fail++ {
		src := memoryPages{inputs: [][]string{docs, docs}, fail: fail}
		if _, err := drainPages(t, s, &e, &src, nil); src.reads >= fail && !errors.Is(err, errTestPage) {
			t.Fatal(fail, err)
		}
	}
	src := memoryPages{inputs: [][]string{docs, docs}}
	if got, err := drainPages(t, s, &e, &src, nil); err != nil || len(got) != 300 {
		t.Fatal(len(got), err)
	}
}

// The scratch file of a repeated input counts against the temporary file
// limit.
func TestPageJoinSpillLimit(t *testing.T) {
	s, err := PrepareStatement("SELECT a.id,b.id FROM a JOIN b ON a.id<b.id")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Release()
	docs := joinDocs("a", 200, 1, strings.Repeat("p", 6000))
	e := Exec{Options: ExecOptions{SpillBytes: 1 << 10}}
	defer e.Release()
	src := memoryPages{inputs: [][]string{docs, docs}}
	if _, err := drainPages(t, s, &e, &src, nil); !errors.Is(err, ErrSpillBudget) {
		t.Fatal(err)
	}
}

func TestPageLogReplay(t *testing.T) {
	budget := scratchBudget{limit: -1}
	l := pageLog{budget: &budget, keep: true}
	var want []string
	for i := range 90 {
		want = append(want, strings.Repeat(string(rune('a'+i%26)), i*i*3))
	}
	src := memoryPages{inputs: [][]string{want}}
	for !l.ended {
		if err := l.fill(&src, 0, 20); err != nil {
			t.Fatal(err)
		}
	}
	if !l.spilled || l.docs != len(want) {
		t.Fatal(l.spilled, l.docs)
	}
	for range 2 {
		var r pageLogReader
		for i := range want {
			doc, err := r.next(&l)
			if err != nil || string(doc) != want[i] {
				t.Fatal(i, len(doc), err)
			}
		}
		if r.at != l.end {
			t.Fatal(r.at, l.end)
		}
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}
}

func TestPageMasks(t *testing.T) {
	budget := scratchBudget{limit: -1}
	var m pageMasks
	defer m.close()
	for _, i := range []int{0, pageMaskWords - 1, pageMaskWords + 4, pageMaskWords} {
		if _, err := m.mask(&budget, i, 1); err != nil {
			t.Fatal(err)
		}
		if v, err := m.mask(&budget, i, 4); err != nil || v != 5 {
			t.Fatal(v, err)
		}
	}
	if v, err := m.mask(&budget, pageMaskWords+2, 0); v != 0 || err != nil {
		t.Fatal(v, err)
	}
	if !m.spilled {
		t.Fatal("expected spill")
	}
	if err := m.close(); err != nil {
		t.Fatal(err)
	}
	if v, err := m.mask(&budget, 0, 0); v != 0 || err != nil {
		t.Fatal(v, err)
	}
}

func TestPageJoinWidths(t *testing.T) {
	prev := hashJoinDisabled
	hashJoinDisabled = true
	defer func() { hashJoinDisabled = prev }()
	for _, on := range []string{" ON a0.k<a%d.k", " ON a0.k=a%d.k"} {
		for n := 2; n <= 16; n++ {
			text := "SELECT a0.k FROM t a0"
			for i := 1; i < n; i++ {
				text += fmt.Sprintf(" JOIN t a%d"+on, i, i)
			}
			s, err := PrepareStatement(text)
			if err != nil {
				t.Fatal(err)
			}
			var e Exec
			d := PageDriver{}
			if err := d.Open(s, &e, nil, PageLimits{Input: 64, Output: 64}); err != nil {
				t.Fatal(err)
			}
			if err := d.join.start(&d, &memoryPages{inputs: make([][]string, n)}); err != nil {
				t.Fatal(err)
			}
			product := 1
			for i := range d.join.inputs {
				if w := d.join.inputs[i].width; w < 1 || w > 64 {
					t.Fatal("width", w)
				}
				product *= d.join.inputs[i].width
			}
			if product > 4096 {
				t.Fatalf("%d tables join %d rows at once", n, product)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			s.Release()
		}
	}
}

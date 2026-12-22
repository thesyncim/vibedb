package durable

import (
	"fmt"
	"math/rand"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// blockValues renders every row of column b, "" for a row without a value.
func blockValues(dst []string, rows int, b *storeio.ColumnBlock) []string {
	next := make([]int, len(b.Shapes))
	var render func(b *storeio.ColumnBlock, i int) string
	render = func(b *storeio.ColumnBlock, i int) string {
		switch b.Kind {
		case storeio.ColumnBlockInts:
			return fmt.Sprint(b.Ints[i])
		case storeio.ColumnBlockDict:
			return string(b.Entries[b.Codes[i]])
		case storeio.ColumnBlockDigits:
			return fmt.Sprintf("%s%0*d%s", b.Prefix, b.Width, b.Ints[i], b.Suffix)
		case storeio.ColumnBlockJSON:
			return string(b.Data[b.Spans[i].Start:b.Spans[i].End])
		}
		shape := &b.Shapes[b.Codes[i]]
		var out strings.Builder
		at := uint32(0)
		for h, end := range shape.Holes {
			out.Write(shape.Static[at:end])
			out.WriteString(render(&shape.Columns[h], next[b.Codes[i]]))
			at = end
		}
		out.Write(shape.Static[at:])
		next[b.Codes[i]]++
		return out.String()
	}
	value := 0
	for r := range rows {
		if b.Kind == storeio.ColumnBlockMissing || b.Present != nil && b.Present[r>>6]>>(r&63)&1 == 0 {
			dst = append(dst, "")
			continue
		}
		dst = append(dst, render(b, value))
		value++
	}
	return dst
}

// TestColumnBlockShapes compares split columns with the rendered ones.
func TestColumnBlockShapes(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "blocks-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	table, err := Create(file, Options{ResidentBytes: 64 << 20, Backend: BackendPortable, MaxBatchDocuments: 128})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	const rows = 4000
	rng := rand.New(rand.NewSource(4))
	document := func(i int) []byte {
		if i%997 == 3 {
			return fmt.Appendf(nil, `{"id":%d,"j":{"long":"%s"}}`, i, strings.Repeat("wide ", 4000)) // out of line
		}
		j := []string{
			fmt.Sprintf(`"j":{"a":%d,"t":"2024-01-%02d","in":{"k":"v%d","n":1.50}},`, i, 1+i%28, i%7),
			fmt.Sprintf(`"j":{"a":null,"list":[%d,{"x":%d}],"e":{},"f":[]},`, i, rng.Intn(9)),
			fmt.Sprintf(`"j":{"\u00e9 \"q":%d,"s":"x\ny"},`, rng.Uint32()),
			fmt.Sprintf(`"j":%d,`, i),
			`"j":"text",`,
			`"j":[],`,
			``,
		}[rng.Intn(1+i/600%7)]
		return fmt.Appendf(nil, `{"id":%d,%s"flat":%d}`, i, j, i%5)
	}
	for at := 0; at < rows; at += 100 {
		if err := table.Update(func(batch *WriteBatch) error {
			for i := at; i < at+100; i++ {
				if err := batch.Put(fmt.Appendf(nil, "k-%06d", i), document(i)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	paths := []string{"/flat", "/j", "/j/in", "/j/list", "/j/a"}
	filter, err := NewProjectionFilter(paths)
	if err != nil {
		t.Fatal(err)
	}
	split := 0
	read := func(shapes bool, lower, upper string) []string {
		var scratch ColumnBlockScratch
		scratch.SplitShapes(shapes)
		var out []string
		if _, err := snapshot.VisitColumnBlocks(filter, []byte(lower), []byte(upper), false, -1, &scratch,
			func(n int, columns []storeio.ColumnBlock) error {
				for c := range columns {
					if columns[c].Kind == storeio.ColumnBlockShapes {
						split++
						if !shapes {
							t.Fatal("split without being asked")
						}
					}
					out = blockValues(append(out, paths[c]), n, &columns[c])
				}
				return nil
			}, func(raw []byte) error {
				out = append(out, string(raw))
				return nil
			}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for range 60 {
		lo := rng.Intn(rows)
		lower, upper := fmt.Sprintf("k-%06d", lo), fmt.Sprintf("k-%06d", lo+1+rng.Intn(1200))
		want, got := read(false, lower, upper), read(true, lower, upper)
		if len(got) != len(want) {
			t.Fatalf("[%s, %s): %d values, want %d", lower, upper, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("[%s, %s) value %d = %s, want %s", lower, upper, i, got[i], want[i])
			}
		}
	}
	if split == 0 {
		t.Fatal("no column was split")
	}
	var scratch ColumnBlockScratch
	scratch.SplitShapes(true)
	visit := func(int, []storeio.ColumnBlock) error { return nil }
	row := func([]byte) error { return nil }
	run := func() {
		if _, err := snapshot.VisitColumnBlocks(filter, nil, nil, false, 900, &scratch, visit, row); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if n := testing.AllocsPerRun(20, run); n != 0 {
		t.Errorf("%v allocs per scan", n)
	}
}

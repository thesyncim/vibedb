package stmt

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
)

var errGone = errors.New("gone")

type emitFunc func() error

func (emitFunc) Mark() (tableaccess.Mark, error) { return tableaccess.Mark{}, nil }
func (f emitFunc) Emit() error                   { return f() }

// rowReader is a table of rows in memory.
type rowReader map[string]string

func (r rowReader) Get(_ context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, key := range keys {
		doc, ok := r[string(key)]
		if found[i] = ok; ok {
			dst.Append(key, []byte(doc))
		}
	}
	return nil
}

func (rowReader) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return tableaccess.ErrUnsupported
}

func (rowReader) Ordered() bool { return false }

func targetTable(n, width int) (rowReader, []string) {
	rows, keys := rowReader{}, make([]string, n)
	for i := range n {
		keys[i] = fmt.Sprintf("%05d", i)
		rows[keys[i]] = keys[i] + strings.Repeat("x", width)
	}
	return rows, keys
}

// Every selected row comes once and in order, whatever the batches are.
func TestRowsReadEveryKeyOnceInOrder(t *testing.T) {
	for _, test := range []struct{ rows, width int }{{0, 0}, {1, 0}, {64, 0}, {65, 0}, {3000, 0}, {300, 40 << 10}} {
		table, keys := targetTable(test.rows, test.width)
		for _, keysOnly := range []bool{false, true} {
			d := Delete{Rows: Rows{Reader: table, Keys: keys, Gone: errGone}, KeysOnly: keysOnly}
			var c tableaccess.Changes
			var got []string
			largest := 0
			err := d.Each(t.Context(), &c, emitFunc(func() error {
				bytes := 0
				for i := range c.Len() {
					key, doc := c.Old(i)
					if want := table[string(key)]; !keysOnly && string(doc) != want {
						t.Fatalf("row %s came with another row's document", key)
					}
					got = append(got, string(key))
					bytes += len(doc)
				}
				largest = max(largest, bytes)
				c.Reset()
				return nil
			}))
			if err != nil || !slices.Equal(got, keys) {
				t.Fatalf("%d rows of %d bytes: got %d, %v", test.rows, test.width, len(got), err)
			}
			if largest > 3*targetBytes {
				t.Fatalf("a batch held %d bytes", largest)
			}
		}
	}
}

func TestRowsReportAMissingRow(t *testing.T) {
	table, keys := targetTable(100, 0)
	delete(table, keys[70])
	d := Delete{Rows: Rows{Reader: table, Keys: keys, Gone: errGone}}
	var c tableaccess.Changes
	if err := d.Each(t.Context(), &c, emitFunc(func() error { c.Reset(); return nil })); !errors.Is(err, errGone) {
		t.Fatalf("got %v", err)
	}
}

// refuseRow stores every row unchanged and refuses one.
type refuseRow struct{ row int }

func (r *refuseRow) UpdateRow(_ context.Context, row int, key, old []byte) ([]byte, []byte, error) {
	if row == r.row {
		return nil, nil, errGone
	}
	return key, old, nil
}
func (*refuseRow) Reset() {}

// The rows before a refused one are handed on, so their own errors come first.
func TestUpdateHandsOnTheRowsBeforeARefusedOne(t *testing.T) {
	for _, width := range []int{0, 40 << 10} {
		table, keys := targetTable(300, width)
		for _, refused := range []int{0, 1, 63, 64, 299} {
			u := Update{Rows: Rows{Reader: table, Keys: keys, Gone: errGone}, Table: &refuseRow{refused}}
			var c, out tableaccess.Changes
			written := 0
			err := u.Each(t.Context(), &c, emitFunc(func() error {
				for from := 0; from < c.Len(); {
					out.Reset()
					n, err := u.Apply(t.Context(), &c, from, &out)
					if out.Len() != n {
						t.Fatalf("took %d rows and handed on %d", n, out.Len())
					}
					written += n
					if err != nil {
						return err
					}
					from += n
				}
				c.Reset()
				return nil
			}))
			if !errors.Is(err, errGone) || written != refused {
				t.Fatalf("wrote %d rows before row %d, %v", written, refused, err)
			}
		}
	}
}

// splitRow appends to every row and refuses one. Its rows are shared.
type splitRow struct {
	refused int
	docs    []byte
	lanes   []*splitRow
}

func (r *splitRow) UpdateRow(_ context.Context, row int, key, old []byte) ([]byte, []byte, error) {
	if row == r.refused {
		return nil, nil, errGone
	}
	start := len(r.docs)
	r.docs = fmt.Appendf(append(r.docs, old...), "+%d", row)
	return key, r.docs[start:len(r.docs):len(r.docs)], nil
}
func (r *splitRow) Reset() { r.docs = r.docs[:0] }
func (r *splitRow) Split(i int) RowUpdater {
	for len(r.lanes) <= i {
		r.lanes = append(r.lanes, &splitRow{refused: r.refused})
	}
	return r.lanes[i]
}

// Rows that goroutines share come out in order, up to a refused one.
func TestUpdateSharesRowsInOrder(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	for _, width := range []int{0, 2 << 10} {
		table, keys := targetTable(9000, width)
		for _, refused := range []int{-1, 0, 700, 4999, 8999} {
			u := Update{Rows: Rows{Reader: table, Keys: keys, Gone: errGone}, Table: &splitRow{refused: refused}}
			var c, out tableaccess.Changes
			written := 0
			err := u.Each(t.Context(), &c, emitFunc(func() error {
				for from := 0; from < c.Len(); {
					out.Reset()
					n, err := u.Apply(t.Context(), &c, from, &out)
					if out.Len() != n {
						t.Fatalf("took %d rows and handed on %d", n, out.Len())
					}
					for i := range n {
						key, doc := out.New(i)
						if want := fmt.Sprintf("%s+%d", table[keys[written]], written); string(key) != keys[written] || string(doc) != want {
							t.Fatalf("row %d came as %s", written, key)
						}
						written++
					}
					if err != nil {
						return err
					}
					from += n
				}
				c.Reset()
				return nil
			}))
			if refused < 0 {
				if err != nil || written != len(keys) {
					t.Fatalf("wrote %d rows, %v", written, err)
				}
			} else if !errors.Is(err, errGone) || written != refused {
				t.Fatalf("wrote %d rows before row %d, %v", written, refused, err)
			}
		}
	}
}

func TestRowsEndDropsReslicedInlineBuffers(t *testing.T) {
	var r Rows
	r.Keys = []string{"a"}
	r.size = 1
	r.fill()
	// Reslice to len=0 while cap=1 still points into oneKey/oneFound.
	r.keys, r.found = r.keys[:0], r.found[:0]
	r.end()
	if r.keys != nil || r.found != nil {
		t.Fatalf("end retained inline backing slice: keys cap=%d found cap=%d", cap(r.keys), cap(r.found))
	}
}

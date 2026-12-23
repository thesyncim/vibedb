//go:build !race

package stmt

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

type noopTxn struct{}

func (noopTxn) Reader(string) (tableaccess.Reader, error)       { return nil, nil }
func (noopTxn) Writer(string) (tableaccess.Writer, error)       { return nil, nil }
func (noopTxn) Mark(context.Context) (tableaccess.Mark, error)  { return tableaccess.Mark{}, nil }
func (noopTxn) Release(context.Context, tableaccess.Mark) error { return nil }
func (noopTxn) RollbackTo(context.Context, tableaccess.Mark) error {
	return nil
}
func (noopTxn) Commit(context.Context) error { return nil }
func (noopTxn) Rollback() error              { return nil }

type zeroAllocUpsertSource struct {
	key, doc []byte
}

func (s zeroAllocUpsertSource) Each(_ context.Context, c *tableaccess.Changes, emit func() error) error {
	c.Insert(s.key, s.doc)
	return emit()
}

type zeroAllocUpsertTable struct {
	oldKey, oldDoc []byte
	hit            bool
}

func (t *zeroAllocUpsertTable) Get(context.Context, [][]byte, *tableaccess.RowBatch, []bool) error {
	return nil
}
func (t *zeroAllocUpsertTable) Ordered() bool { return false }
func (t *zeroAllocUpsertTable) Scan(context.Context, tableaccess.Span, *tableaccess.Pushdown, int, tableaccess.Sink) error {
	return nil
}

func (t *zeroAllocUpsertTable) Holders(_ context.Context, _ string, _, _ [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	found[0] = t.hit
	if t.hit && dst != nil {
		dst.Append(t.oldKey, t.oldDoc)
	}
	return nil
}

func (t *zeroAllocUpsertTable) Tuples(dst []uint64, _ string, _, _ []byte) ([]uint64, error) {
	return append(dst, 1), nil
}

func (t *zeroAllocUpsertTable) Apply(_ context.Context, c *tableaccess.Changes) (int, error) {
	return c.Len(), nil
}

func (t *zeroAllocUpsertTable) Touched(_ context.Context, _ tableaccess.Mark, _ [][]byte, touched []bool) error {
	clear(touched)
	return nil
}

type zeroAllocConflictAction struct{}

func (zeroAllocConflictAction) Update(_ context.Context, dst, _, excluded []byte) ([]byte, int, bool, error) {
	return append(dst, excluded...), 0, true, nil
}

// A warmed Upsert allocates nothing per statement for DO NOTHING or DO UPDATE.
func TestUpsertAllocatesNothingWarm(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name   string
		hit    bool
		action ConflictAction
	}{
		{"nothing-hit", true, nil},
		{"nothing-miss", false, nil},
		{"update-hit", true, zeroAllocConflictAction{}},
		{"update-miss", false, zeroAllocConflictAction{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := zeroAllocUpsertSource{key: []byte("1"), doc: []byte(`{"id":1,"v":2}`)}
			tbl := &zeroAllocUpsertTable{oldKey: []byte("1"), oldDoc: []byte(`{"id":1,"v":1}`), hit: tc.hit}
			u := Upsert{Rows: src, Table: tbl, Writer: tbl, Action: tc.action}
			target := Target{Txn: noopTxn{}, Writer: tbl}
			var w Write
			allocs := testing.AllocsPerRun(50, func() {
				if _, err := w.Run(ctx, &u, target); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("warm Upsert %s allocated %.2f times per run, want 0", tc.name, allocs)
			}
		})
	}
}

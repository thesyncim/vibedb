//go:build !race

package driver

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
)

// Warm memoryAccess Holders, Tuples, and Touched allocate nothing.
func TestMemoryAccessUpsertHotPathsZeroAlloc(t *testing.T) {
	ctx := t.Context()
	tbl := &tempTable{
		name: "t",
		meta: &tableMeta{
			PrimaryKey: "/id",
			Indexes:    []indexMeta{{Name: "u_code", Paths: []string{"/code"}, Unique: true}},
		},
	}
	var keyBuf []byte
	keyBuf, _ = orderedkey.AppendNumber(keyBuf, []byte("1"), orderedkey.Ascending)
	doc := []byte(`{"id":1,"code":"a"}`)
	tbl.rows.insert(string(keyBuf), doc)
	if _, err := tbl.rows.openUnique(ctx, tbl.meta.Indexes); err != nil {
		t.Fatal(err)
	}
	a := &memoryAccess{table: tbl}
	keys := [][]byte{keyBuf}
	docs := [][]byte{doc}
	found := []bool{false}
	touched := []bool{false}
	var dst tableaccess.RowBatch
	var tuples []uint64

	for _, tc := range []struct {
		name  string
		index string
	}{
		{"primary", ""},
		{"unique", "u_code"},
		{"any", tableaccess.AnyIndex},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(50, func() {
				dst.Reset()
				found[0] = false
				if err := a.Holders(ctx, tc.index, keys, docs, &dst, found); err != nil {
					t.Fatal(err)
				}
				if !found[0] {
					t.Fatal("expected hit")
				}
				var err error
				if tuples, err = a.Tuples(tuples[:0], tc.index, keyBuf, doc); err != nil {
					t.Fatal(err)
				}
				if err := a.Touched(ctx, tableaccess.Mark{}, keys, touched); err != nil {
					t.Fatal(err)
				}
			})
			if allocs != 0 {
				t.Fatalf("warm memoryAccess %s allocated %.2f times per run, want 0", tc.name, allocs)
			}
		})
	}
}

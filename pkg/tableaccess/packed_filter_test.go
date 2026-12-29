package tableaccess

import (
	"fmt"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestDurableReaderPackedFilterZeroAllocs(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "packed-filter-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	tbl, err := durable.Create(f, durable.Options{
		ResidentBytes: 64 << 20, Backend: durable.BackendPortable,
		Table: store.Options{ChunkDocuments: 64},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	const rows = 512
	for lo := 0; lo < rows; lo += 64 {
		if err := tbl.Update(func(b *durable.WriteBatch) error {
			for i := lo; i < lo+64; i++ {
				doc := fmt.Appendf(nil, `{"n":%d,"label":"lbl-%d"}`, i, i%7)
				if err := b.Put(fmt.Appendf(nil, "k-%04d", i), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Nil snapshot declines cleanly.
	nilReader := NewDurableReader(nil)
	eqF, err := durable.NewEqFilter("/label", []byte(`"lbl-3"`))
	if err != nil {
		t.Fatal(err)
	}
	ordF, err := durable.NewIntegerOrderFilter("/n", 256, durable.IntegerLess)
	if err != nil {
		t.Fatal(err)
	}
	intF, err := durable.NewIntegerIntervalFilter("/n", durable.IntegerInterval{Lower: 100, Upper: 300})
	if err != nil {
		t.Fatal(err)
	}
	extF, err := durable.NewIntegerExtremaFilter("/n")
	if err != nil {
		t.Fatal(err)
	}
	if res, err := nilReader.CountEq(eqF); err != nil || res.Supported {
		t.Fatalf("nil CountEq: %+v %v", res, err)
	}
	if res, err := nilReader.CountIntegerOrder(ordF); err != nil || res.Supported {
		t.Fatalf("nil CountIntegerOrder: %+v %v", res, err)
	}
	if res, err := nilReader.CountIntegerInterval(intF); err != nil || res.Supported {
		t.Fatalf("nil CountIntegerInterval: %+v %v", res, err)
	}
	if res, err := nilReader.IntegerExtrema(extF); err != nil || res.Supported {
		t.Fatalf("nil IntegerExtrema: %+v %v", res, err)
	}

	var reader DurableReader
	reader.Reset(snap)
	var pr PackedFilterReader = &reader
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"eq", func() {
			res, err := pr.CountEq(eqF)
			if err != nil || !res.Supported || res.Scanned != rows || res.Matched != (rows+3)/7 {
				t.Fatalf("eq: %+v %v", res, err)
			}
		}},
		{"order", func() {
			res, err := pr.CountIntegerOrder(ordF)
			if err != nil || !res.Supported || res.Scanned != rows || res.Matched != 256 {
				t.Fatalf("order: %+v %v", res, err)
			}
		}},
		{"interval", func() {
			res, err := pr.CountIntegerInterval(intF)
			if err != nil || !res.Supported || res.Scanned != rows || res.Matched != 200 {
				t.Fatalf("interval: %+v %v", res, err)
			}
		}},
		{"extrema", func() {
			res, err := pr.IntegerExtrema(extF)
			if err != nil || !res.Supported || res.Scanned != rows || !res.Found || res.Min != 0 || res.Max != rows-1 {
				t.Fatalf("extrema: %+v %v", res, err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.fn()
			if n := testing.AllocsPerRun(20, tc.fn); n != 0 {
				t.Fatalf("%s expected 0 warm allocs, got %.2f", tc.name, n)
			}
		})
	}
}

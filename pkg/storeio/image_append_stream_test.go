package storeio

import (
	"bytes"
	"errors"
	"testing"
)

func TestImageRangeReuse(t *testing.T) {
	for _, mode := range []string{"packed", "append", "recycle", "close", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			r, p, _ := imageBatchFixture(t, 1)
			for range 200 {
				if _, err := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: []byte("value")}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := r.Sync(false); err != nil {
				t.Fatal(err)
			}
			end := r.Position()
			var want ImageDelta
			if err := r.AppendImage(&want, "items", p); err != nil {
				t.Fatal(err)
			}
			var got []byte
			var view ImageRange
			collect := func(raw []byte) error { got = append(got, raw...); return nil }
			if err := r.FreezeAppend("items", p, collect, &view); err != nil {
				t.Fatal(err)
			}
			if mode == "packed" {
				size, err := view.SizePacked(p, end, got)
				if err != nil || size >= end.Offset-p.Offset {
					t.Fatal(size, err)
				}
				if err = view.Stream(p, end, collect); err != nil {
					t.Fatal(err)
				}
				d := ImageDelta(got)
				var z ImageInflater
				name, off, _, raw, err := z.Take(&d)
				if err != nil || string(name) != "items" || off != p.FileOffset() || len(d) != 0 || !bytes.Equal(raw, want[21+len(name):]) {
					t.Fatal("packed replay mismatch", err)
				}
				return
			}
			calls := 0
			err := view.Stream(p, end, func(raw []byte) error {
				calls++
				if calls == 1 {
					switch mode {
					case "append":
						if _, e := r.AppendBatch(r.LiveEndGeneration()+1, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("next")}}); e != nil {
							t.Fatal(e)
						}
						if e := r.Sync(false); e != nil {
							t.Fatal(e)
						}
					case "recycle":
						if e := r.Recycle(r.LiveEndGeneration(), false); e != nil {
							t.Fatal(e)
						}
					case "close":
						if e := r.Close(); e != nil {
							t.Fatal(e)
						}
					case "corrupt":
						if _, e := r.file.WriteAt([]byte{0}, int64(p.FileOffset())+int64(len(raw))); e != nil {
							t.Fatal(e)
						}
					}
				}
				return collect(raw)
			})
			if mode == "append" {
				if err != nil || !bytes.Equal(got, want) || calls != 2 {
					t.Fatal(err, calls, len(got), len(want))
				}
			} else if err == nil || (mode != "corrupt") != errors.Is(err, ErrImageReused) {
				t.Fatal(mode, err)
			}
		})
	}
}

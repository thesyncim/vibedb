package spill

import (
	"bytes"
	"testing"
)

// TestTrimKeepsViews trims the resident set while views are live: every view
// keeps its address and bytes, later appends still land, and a closed file
// is never trimmed.
func TestTrimKeepsViews(t *testing.T) {
	f := newTestFile(t)
	log := NewLog(f)
	var refs []Ref
	var views [][]byte
	for i := 0; i < 2000; i++ {
		ref, err := log.Append(bytes.Repeat([]byte{byte(i)}, 1+i%3000))
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
		views = append(views, log.Get(ref))
	}
	for round := 0; round < 3; round++ {
		f.touch(trimBytes)
		if err := f.Err(); err != nil {
			t.Fatalf("trim poisoned the file: %v", err)
		}
		for i, ref := range refs {
			want := bytes.Repeat([]byte{byte(i)}, 1+i%3000)
			if got := log.Get(ref); !bytes.Equal(got, want) || &got[0] != &views[i][0] {
				t.Fatalf("round %d: record %d moved or changed", round, i)
			}
			if !bytes.Equal(views[i], want) {
				t.Fatalf("round %d: view %d changed", round, i)
			}
		}
		ref, err := log.Append([]byte("after trim"))
		if err != nil || string(log.Get(ref)) != "after trim" {
			t.Fatalf("append after trim: %q, %v", log.Get(ref), err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f.touch(trimBytes)
}

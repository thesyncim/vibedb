package store

import (
	"strconv"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestScanBatch(t *testing.T) {
	var b ScanBatch
	for _, n := range []int{0, 1100, 1, 128, 64, 0} {
		b.Reset()
		var scratch [32]byte
		for i := range n {
			src := strconv.AppendInt(scratch[:0], int64(i), 10)
			if _, err := b.Append(src); err != nil {
				t.Fatal(err)
			}
			clear(src)
		}
		if _, err := b.Append([]byte("{")); err == nil {
			t.Fatal("invalid document accepted")
		}
		s := b.Snapshot()
		if s.Len() != n || s.Chunks() != (n+MaxChunkDocuments-1)/MaxChunkDocuments {
			t.Fatal(n, s.Len(), s.Chunks())
		}
		if _, ok := s.GetRaw(nil); ok {
			t.Fatal("unkeyed snapshot returned a key")
		}
		seen := 0
		s.Range(func(key []byte, doc vibejson.RawValue) bool {
			if len(key) != 0 || string(doc.Bytes()) != strconv.Itoa(seen) {
				t.Fatalf("row %d: %s %s", seen, key, doc.Bytes())
			}
			seen++
			return true
		})
		if seen != n {
			t.Fatal(n, seen)
		}
	}
}

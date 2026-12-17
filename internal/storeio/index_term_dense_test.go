package storeio

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestDenseLeafSingletons(t *testing.T) {
	for _, step := range []int{1, 3, 101} {
		f := makeIndexTermLeafFixture(t, 64, 1)
		var live [TermPostingTileChunks]uint64
		live[0] = ^uint64(0)
		for i := range f.terms {
			pos := uint32(51 + i*step)
			mask := [TermPostingTileChunks]uint64{1 << (pos % 64)}
			f.terms[i].Postings[0] = buildIndexTermLeafPosting(t, pos/64, &mask, &live)
			f.live[pos/64] = &live
		}
		id := indexTermLeafTestStoreID()
		raw, err := AppendIndexTermLeaf(nil, id, f.terms)
		if err != nil || string(raw[:4]) != denseLeafMagic || len(raw) > 64*6 {
			t.Fatalf("step %d: size %d err %v", step, len(raw), err)
		}
		if raw[22] == 0 {
			t.Fatal("expected implicit key sequence")
		}
		v, err := OpenIndexTermLeaf(raw, id, f.lookup)
		if err != nil {
			t.Fatal(err)
		}
		iter := v.Range(f.terms[2].Key.Canonical, f.terms[62].Key.Canonical)
		for i, term := range f.terms {
			pos := uint32(51 + i*step)
			mask := [TermPostingTileChunks]uint64{1 << (pos % 64)}
			match, ok := v.LookupRecord(term.Key)
			if !ok {
				t.Fatal(i)
			}
			assertIndexTermLeafMatch(t, term.Key.Canonical, match, map[uint32][TermPostingTileChunks]uint64{pos / 64: mask})
			if i >= 2 && i < 62 {
				key, m, ok := iter.Next()
				if !ok || !bytes.Equal(key, term.Key.Canonical) {
					t.Fatal(i)
				}
				it := m.MaskIterator()
				tile, got, ok := it.Next()
				if !ok || tile != pos/64 || got.Bits != mask[0] || got.Chunk != 0 {
					t.Fatal(i)
				}
			}
			if _, ok := v.LookupDirectBlock(term.Key); !ok {
				t.Fatal(i)
			}
		}
		if _, _, ok := iter.Next(); ok {
			t.Fatal("range end")
		}
		if alloc := testing.AllocsPerRun(100, func() {
			if _, ok := v.LookupRecord(f.terms[8].Key); !ok {
				panic("lookup")
			}
		}); alloc != 0 {
			t.Fatal(alloc)
		}
		if _, err := OpenIndexTermLeaf(raw, id, func(uint32) *[TermPostingTileChunks]uint64 { return nil }); err == nil {
			t.Fatal("dead posting accepted")
		}
		for _, off := range []int{5, 6, 9, 10, 12, 19, 23} {
			broken := bytes.Clone(raw)
			broken[off] = 0xff
			binary.LittleEndian.PutUint32(broken[28:], indexTermLeafChecksum(broken))
			if _, err := OpenIndexTermLeaf(broken, id, f.lookup); err == nil {
				t.Fatalf("accepted corruption at %d", off)
			}
		}
	}
}

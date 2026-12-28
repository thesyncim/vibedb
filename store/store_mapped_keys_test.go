package store

import (
	"fmt"
	"hash/maphash"
	"testing"

	"github.com/thesyncim/vibedb/internal/storemem"
)

func TestStoreMappedKeysGroupProbeCollisionDifferential(t *testing.T) {
	const count = 257
	source := make([]byte, 0, count*12)
	mapped, err := newStoreMappedKeysLayout(nil, count, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer mapped.release()
	seed := maphash.MakeSeed()
	want := make(map[string]Location, count)
	for i := range count {
		key := fmt.Sprintf("collision-key-%03d", i)
		off := len(source)
		source = append(source, key...)
		loc := Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
		mapped.refs[i] = storeMappedKeyRef{off: uint64(off), length: uint32(len(key))}
		mapped.setLocation(uint64(i), loc)
		want[key] = loc
	}
	mapped.source = source
	for i := range count {
		key := fmt.Sprintf("collision-key-%03d", i)
		// Retain only three initial hash bits to force long, wrapping clusters;
		// exact spelling must still distinguish every key.
		hash := maphash.String(seed, key) & 7
		if !mapped.insert(hash, uint64(i)) {
			t.Fatalf("insert %q reported duplicate", key)
		}
	}
	for key, loc := range want {
		keyBytes := []byte(key)
		hash := maphash.Bytes(seed, keyBytes) & 7
		if got, ok := mapped.lookup(hash, keyBytes); !ok || got != loc {
			t.Fatalf("lookup %q = (%+v, %v), want %+v", key, got, ok, loc)
		}
	}
	if _, ok := mapped.lookup(0, []byte("absent")); ok {
		t.Fatal("absent collision lookup hit")
	}
	if mapped.insert(maphash.String(seed, "collision-key-100")&7, 100) {
		t.Fatal("duplicate insertion succeeded")
	}
}

func TestStoreMappedKeysReleaseClosesSourceBlockWithoutMainBlock(t *testing.T) {
	sourceBlock, err := storemem.Allocate(64)
	if err != nil {
		t.Fatal(err)
	}
	m := &storeMappedKeys{
		source:      sourceBlock.Bytes(),
		sourceBlock: sourceBlock,
	}
	m.release()
	if m.sourceBlock != nil {
		t.Fatal("expected sourceBlock to be cleared on release")
	}
	if m.source != nil {
		t.Fatal("expected source to be cleared on release")
	}
	if got := m.externalBytes(); got != 0 {
		t.Fatalf("externalBytes = %d, want 0", got)
	}
	if _, ok := m.lookup(0, []byte("k")); ok {
		t.Fatal("lookup succeeded after release")
	}
	// Double release and nil release must be safe.
	m.release()
	(*storeMappedKeys)(nil).release()
}

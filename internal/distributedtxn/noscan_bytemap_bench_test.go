package distributedtxn

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func TestNoscanMVCCKeysScanArenaAndGCCompaction(t *testing.T) {
	store := NewMemoryParticipantStore()
	ctx := context.Background()
	keyBuf := make([]byte, 32)
	valBuf := []byte("val")

	for i := range 64 {
		k := fmt.Sprintf("item-%04d", i)
		n := copy(keyBuf, k)
		store.DirectPut(1, keyBuf[:n], valBuf, hlc.Timestamp{WallTime: 10, Logical: int32(i)})
		// Overwrite caller key buffer immediately.
		for j := range n {
			keyBuf[j] = 'Z'
		}
	}
	if got := store.KeyCount(1); got != 64 {
		t.Fatalf("KeyCount = %d, want 64", got)
	}

	// Delete odd keys at ts=20, then GC at ts=25 to exercise scanKeyArena compaction.
	for i := 1; i < 64; i += 2 {
		k := fmt.Sprintf("item-%04d", i)
		n := copy(keyBuf, k)
		store.DirectDelete(1, keyBuf[:n], hlc.Timestamp{WallTime: 20, Logical: int32(i)})
		for j := range n {
			keyBuf[j] = 'X'
		}
	}
	store.GC(1, hlc.Timestamp{WallTime: 25})
	if got := store.KeyCount(1); got != 32 {
		t.Fatalf("KeyCount after GC = %d, want 32", got)
	}

	// Scan remaining keys and verify every even key survived intact without aliasing.
	var scratch ScanScratch
	keys, next, err := store.ScanKeyPageInto(ctx, 1, []byte("item-"), nil, 100, &scratch)
	if err != nil || next != nil {
		t.Fatalf("ScanKeyPageInto: next=%v err=%v", next, err)
	}
	if len(keys) != 32 {
		t.Fatalf("scanned %d keys, want 32", len(keys))
	}
	for i, k := range keys {
		want := []byte(fmt.Sprintf("item-%04d", i*2))
		if !bytes.Equal(k, want) {
			t.Fatalf("keys[%d] = %q, want %q", i, k, want)
		}
	}
}

func BenchmarkNoscanDistributedTxnMaps(b *testing.B) {
	const n = 256
	keys := make([][]byte, n)
	keyStrs := make([]string, n)
	for i := range n {
		keyStrs[i] = fmt.Sprintf("dtxn-key-%06d", i)
		keys[i] = []byte(keyStrs[i])
	}
	b.Run("lockMap/map_string", func(b *testing.B) {
		m := make(map[string]int, n)
		for i, k := range keyStrs {
			m[k] = i
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for _, k := range keys {
				sink += m[string(k)]
			}
		}
		_ = sink
	})
	b.Run("lockMap/bytemap_table", func(b *testing.B) {
		m := bytemap.NewTable[int](n)
		for i, k := range keys {
			m.Put(k, i)
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for _, k := range keys {
				v, _ := m.Get(k)
				sink += v
			}
		}
		_ = sink
	})
	b.Run("mvccKeys/map_string", func(b *testing.B) {
		m := make(map[string]*mvccKeyState, n)
		for _, k := range keyStrs {
			m[k] = &mvccKeyState{}
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for _, k := range keys {
				if m[string(k)] != nil {
					sink++
				}
			}
		}
		_ = sink
	})
	b.Run("mvccKeys/bytemap_table", func(b *testing.B) {
		m := bytemap.NewTable[*mvccKeyState](n)
		for _, k := range keys {
			m.Put(k, &mvccKeyState{})
		}
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			for _, k := range keys {
				if ks, _ := m.Get(k); ks != nil {
					sink++
				}
			}
		}
		_ = sink
	})
	b.Run("lockMap_put_get/map_string", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			m := make(map[string]int, n)
			for i, k := range keys {
				m[string(k)] = i
			}
			for _, k := range keys {
				sink += m[string(k)]
			}
		}
		_ = sink
	})
	b.Run("lockMap_put_get/bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		var sink int
		for b.Loop() {
			m := bytemap.NewTable[int](n)
			for i, k := range keys {
				m.Put(k, i)
			}
			for _, k := range keys {
				v, _ := m.Get(k)
				sink += v
			}
		}
		_ = sink
	})
}

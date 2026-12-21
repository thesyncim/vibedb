package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestTransactionIntentSet(t *testing.T) {
	var plan transactionCommandPlan
	s := plan.intentRows(replication.MaxMutations, 1)
	raw := []byte("same")
	k, ok, err := s.reserve(plan.rows, 1, raw)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if err := s.put(&plan, k.slice(), distributedtxn.ID{1}, 1, raw); err != nil {
		t.Fatal(err)
	}
	for range replication.MaxMutations - 1 {
		if _, ok, err := s.reserve(plan.rows, 1, raw); ok || err != nil {
			t.Fatal(err)
		}
	}
	if len(plan.rows) != 1 || cap(plan.rows) > 512 || len(s.index.slots) > 512 || len(s.tail) > 64<<10 {
		t.Fatal(len(plan.rows), cap(plan.rows), len(s.tail))
	}
	if _, _, err := s.reserve(plan.rows, 1, nil); err != ErrTransactionStateCorrupt {
		t.Fatal(err)
	}
	plan.rows[0].value[0] ^= 1
	if _, _, err := s.reserve(plan.rows, 1, raw); err != ErrTransactionStateCorrupt {
		t.Fatal(err)
	}
}

func TestTransactionIntentReleaseOrder(t *testing.T) {
	var plan transactionCommandPlan
	s := plan.intentRows(4096, 1)
	for i := range 4096 {
		var raw [8]byte
		binary.LittleEndian.PutUint64(raw[:], uint64(i/2))
		if _, err := s.remove(&plan, 1, raw[:]); err != nil {
			t.Fatal(err)
		}
		k, _ := TransactionIntentStorageKey(1, raw[:])
		if !bytes.Equal(plan.rows[i/2].key, k[:]) {
			t.Fatal(i)
		}
	}
	if len(plan.rows) != 2048 || plan.delta.intentRows != -2048 {
		t.Fatal(len(plan.rows), plan.delta.intentRows)
	}
}

func BenchmarkTransactionIntentRelease(b *testing.B) {
	var keys [4096][8]byte
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:], uint64(i))
	}
	b.ReportAllocs()
	for b.Loop() {
		var plan transactionCommandPlan
		s := plan.intentRows(len(keys), 1)
		for i := range keys {
			if _, err := s.remove(&plan, 1, keys[i][:]); err != nil {
				b.Fatal(err)
			}
		}
		if len(plan.rows) != len(keys) {
			b.Fatal(len(plan.rows))
		}
	}
}

func TestIntentWorkspaceLifetime(t *testing.T) {
	var w intentWorkspace
	for _, count := range []int{256, 4096, 1, 256} {
		plan := transactionCommandPlan{intentScratch: &w}
		index := plan.intentRows(count, 1)
		for i := range count {
			var key [8]byte
			binary.LittleEndian.PutUint64(key[:], uint64(i))
			if n, err := index.remove(&plan, 1, key[:]); err != nil || n == 0 {
				t.Fatal(i, n, err)
			}
		}
		// Nested ownership may not recycle an outstanding plan.
		other := transactionCommandPlan{intentScratch: &w}
		second := other.intentRows(1, 1)
		if _, err := second.remove(&other, 1, []byte("other")); err != nil {
			t.Fatal(err)
		}
		for i, row := range plan.rows {
			var key [8]byte
			binary.LittleEndian.PutUint64(key[:], uint64(i))
			want, _ := TransactionIntentStorageKey(1, key[:])
			if !bytes.Equal(row.key, want[:]) {
				t.Fatal(i)
			}
		}
		plan.rows = plan.rows[:0]
		w.release()
		for _, row := range w.rows[:cap(w.rows)] {
			if row.key != nil || row.value != nil {
				t.Fatal("retained plan row")
			}
		}
		if cap(w.data) > 64<<10 || cap(w.slots) > 512 || cap(w.rows) > 512 {
			t.Fatal("oversized retained workspace")
		}
	}
}

func BenchmarkTransactionIntentWorkspace(b *testing.B) {
	var w intentWorkspace
	var keys [256][8]byte
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:], uint64(i))
	}
	b.ReportAllocs()
	for pass := -1; pass < b.N; pass++ {
		if pass == 0 {
			b.ResetTimer()
		}
		for _, put := range []bool{true, false} {
			plan := transactionCommandPlan{intentScratch: &w}
			index := plan.intentRows(len(keys), 1)
			for i := range keys {
				raw := keys[i][:]
				if put {
					k, ok, err := index.reserve(plan.rows, 1, raw)
					if err != nil || !ok {
						b.Fatal(err)
					}
					if err = index.put(&plan, k.slice(), distributedtxn.ID{1}, 1, raw); err != nil {
						b.Fatal(err)
					}
				} else if _, err := index.remove(&plan, 1, raw); err != nil {
					b.Fatal(err)
				}
			}
			w.release()
		}
	}
}

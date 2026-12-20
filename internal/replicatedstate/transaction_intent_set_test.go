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
	if err := s.put(&plan, k[:], distributedtxn.ID{1}, 1, raw); err != nil {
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

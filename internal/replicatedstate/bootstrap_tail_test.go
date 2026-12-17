package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func TestBootstrapIncrementalDigest(t *testing.T) {
	f := newMachineFixture(t)
	table := f.user.Table
	var scratch BootstrapScratch
	sum := sha256.Sum256(certifiedIncrementalEmptyDomain)
	for _, op := range []struct{ k, v string }{{"a", "1"}, {"b", "2"}, {"a", "3"}, {"a", "3"}, {"b", ""}, {"b", ""}, {"a", ""}, {"a", "4"}} {
		row := storeio.RecoveryBatchEntry{Kind: storeio.RecoveryRecordKindPut, Key: []byte(op.k), Value: []byte(op.v)}
		if op.v == "" {
			row.Kind = storeio.RecoveryRecordKindDelete
		}
		snap, e := table.Snapshot()
		if e != nil {
			t.Fatal(e)
		}
		next, n, e := scratch.delta(snap, sum, f.user.Validator, []storeio.RecoveryBatchEntry{row})
		snap.Close()
		if e != nil {
			t.Fatal(e)
		}
		if op.v == "" {
			_, e = table.Delete(row.Key)
		} else {
			_, e = table.Put(row.Key, row.Value)
		}
		if e != nil {
			t.Fatal(e)
		}
		snap, e = table.Snapshot()
		if e != nil {
			t.Fatal(e)
		}
		_, want, _, e := openedRelationImageDigests(&f.machine.relations[0], snap, f.binding.OwnedRange)
		snap.Close()
		if e != nil || next != want || n != table.Len() {
			t.Fatalf("%v: %x / %x, count=%d: %v", op, next, want, n, e)
		}
		sum = next
	}
}

func BenchmarkBootstrapDigest(b *testing.B) {
	for _, size := range []int{100, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			f := newMachineFixture(b)
			table := f.user.Table
			for base := 0; base < size; base += table.MaxBatchDocuments() {
				if e := table.Update(func(batch *durable.WriteBatch) error {
					for i := base; i < min(size, base+table.MaxBatchDocuments()); i++ {
						if e := batch.Put(binary.BigEndian.AppendUint64(nil, uint64(i+1)), []byte("1")); e != nil {
							return e
						}
					}
					return nil
				}); e != nil {
					b.Fatal(e)
				}
			}
			snap, e := table.Snapshot()
			if e != nil {
				b.Fatal(e)
			}
			defer snap.Close()
			relation := &f.machine.relations[0]
			_, sum, _, e := openedRelationImageDigests(relation, snap, f.binding.OwnedRange)
			if e != nil {
				b.Fatal(e)
			}
			rows := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: binary.BigEndian.AppendUint64(nil, uint64(size/2)), Value: []byte("2")}}
			b.Run("point", func(b *testing.B) {
				var scratch BootstrapScratch
				b.ReportAllocs()
				for b.Loop() {
					if _, _, e := scratch.delta(snap, sum, f.user.Validator, rows); e != nil {
						b.Fatal(e)
					}
				}
			})
			b.Run("scan", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, e := canonicalImageDigest(relation.name, f.user.Validation, f.user.ValidationDigest, f.user.Validator, snap, nil); e != nil {
						b.Fatal(e)
					}
				}
			})
		})
	}
}

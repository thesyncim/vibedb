package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"

	"encoding/binary"
	"fmt"
	"os"
	"runtime"
	"testing"
)

func BenchmarkWriteBatchKeys(b *testing.B) {
	var c Table
	c.options.MaxBatchDocuments = 4096
	c.options.MaxBatchBytes = 1 << 20
	c.options.MaxKeyBytes = 64
	c.options.MaxDocumentBytes = 64
	for _, n := range []int{1, 8, 64, 4096} {
		for _, cold := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows=%d/cold=%t", n, cold), func(b *testing.B) {
				var k [8]byte
				doc := []byte("{}")
				w := newOwnedWriteBatch(&c, c.options.MaxBatchDocuments)
				run := func() {
					w.reset()
					for i := range n {
						binary.LittleEndian.PutUint64(k[:], uint64(i))
						if err := w.Put(k[:], doc); err != nil {
							b.Fatal(err)
						}
					}
					if err := w.Delete(k[:]); err != nil || w.Len() != n {
						b.Fatal(err, w.Len())
					}
				}
				run()
				b.ReportAllocs()
				for b.Loop() {
					if cold {
						w = newOwnedWriteBatch(&c, c.options.MaxBatchDocuments)
					}
					run()
				}
			})
		}
	}
}

func TestWriteBatchIndexReuse(t *testing.T) {
	var c Table
	c.options.MaxBatchDocuments = 513
	c.options.MaxBatchBytes = 1 << 20
	c.options.MaxKeyBytes = 64
	c.options.MaxDocumentBytes = 64
	w := newOwnedWriteBatch(&c, 1)
	var k [8]byte
	for _, n := range []int{8, 9, 513, 10, 1, 16, 17, 64, 65, 513} {
		w.reset()
		for i := range n {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			if err := w.Put(k[:], k[:]); err != nil {
				t.Fatal(err)
			}
		}
		for i := n - 1; i >= 0; i-- {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			if err := w.Delete(k[:]); err != nil {
				t.Fatal(err)
			}
			if !w.entries[i].remove || w.Len() != n {
				t.Fatal(n, i, w.Len())
			}
		}
		w.reset()
		for i := range n {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			if err := w.appendRecovery(k[:], k[:], false, storeio.RowStamp{}); err != nil {
				t.Fatal(err)
			}
		}
		for i := range n {
			binary.LittleEndian.PutUint64(k[:], uint64(i))
			if err := w.appendRecovery(k[:], nil, true, storeio.RowStamp{}); err == nil {
				t.Fatal("duplicate accepted", n, i)
			}
			if binary.LittleEndian.Uint64(w.value(w.entries[i])) != uint64(i) {
				t.Fatal(n, i)
			}
		}
	}
}

func TestTxnIdleBatchDetachesTables(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ws := new(checkpointGroupBatchWorkspace)
	log := &TxnLog{root: root, idleBatch: ws}
	defer log.Close()
	members := []NamedTable{{Name: "t", Table: &Table{}}}
	for range 2 {
		if err := ApplyTableWrites(log, members, TxnLimits{}, func(string) ([]byte, []byte, bool, bool) { return nil, nil, false, false }); err != nil {
			t.Fatal(err)
		}
		if log.idleBatch != ws || ws.writeBackings[0].collection != nil || ws.members[0].Table != nil || len(ws.byName) != 0 {
			t.Fatal("workspace missing or retains table")
		}
		runtime.GC()
		runtime.GC()
	}
	ws.writeBackings[0].values = make([]byte, 0, 1<<20)
	if ws.smallBatch() {
		t.Fatal("oversized backing retained")
	}
	if err := log.Close(); err != nil || log.idleBatch != nil {
		t.Fatal(err)
	}
}

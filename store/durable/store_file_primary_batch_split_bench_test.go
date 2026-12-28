package durable

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func BenchmarkFilePrimaryBatch64UpdateUnindexed(b *testing.B) {
	const batchRows = batch64Rows
	options := benchBatchOptions(batchRows)
	collection, done := openBenchTable(b, options)
	defer done()

	var (
		keys [batchRows][32]byte
		kl   [batchRows]int
		docs [batchRows][batch64DocumentCapacity]byte
		dl   [batchRows]int
	)
	for row := range batchRows {
		k := append(keys[row][:0], "row-"...)
		k = appendBatch64FixedUint(k, uint64(row))
		kl[row] = len(k)
		d := append(docs[row][:0], `{"id":`...)
		d = strconv.AppendUint(d, uint64(row), 10)
		d = append(d, `,"value":"`...)
		d = appendBatch64VariedPayload(d, uint64(row))
		d = append(d, `"}`...)
		dl[row] = len(d)
	}
	if err := collection.Update(func(batch *WriteBatch) error {
		for row := range batchRows {
			if err := batch.Put(keys[row][:kl[row]], docs[row][:dl[row]]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	// Warm once so steady-state arenas reach high-water capacity.
	if err := collection.Update(func(batch *WriteBatch) error {
		for row := range batchRows {
			if err := batch.Put(keys[row][:kl[row]], docs[row][:dl[row]]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if err := collection.Update(func(batch *WriteBatch) error {
			for row := range batchRows {
				d := docs[row][:0]
				d = append(d, `{"id":`...)
				d = strconv.AppendUint(d, uint64(i*batchRows+row), 10)
				d = append(d, `,"value":"`...)
				d = appendBatch64VariedPayload(d, uint64(i*batchRows+row))
				d = append(d, `"}`...)
				if err := batch.Put(keys[row][:kl[row]], d); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFilePrimaryBatchMergeRowsUnindexed(b *testing.B) {
	const count = 128
	baseRows := make([]storeio.CommonPrimaryLeafRecord, count)
	muts := make([]primaryBatchMutation, count)
	payload := make([]byte, 256)
	for i := range payload {
		payload[i] = byte('a' + (i % 26))
	}
	for i := range count {
		k := []byte(fmt.Sprintf("row-%020d", i))
		baseRows[i] = storeio.CommonPrimaryLeafRecord{
			Key:   k,
			Value: storeio.CommonPrimaryLeafValue{Inline: payload},
			Slot:  uint8(i),
		}
		muts[i] = primaryBatchMutation{
			key:    k,
			value:  payload,
			stored: storeio.CommonPrimaryLeafValue{Inline: payload},
		}
	}
	tbl := &Table{
		tableLeafBuffers: tableLeafBuffers{
			batchPrimaryMutations: muts,
			batchOldRawArena:      make([]byte, 0, count*len(payload)),
		},
	}
	leaf := &primaryBatchLeaf{mutationAt: 0, mutationEnd: count}
	dst := make([]storeio.CommonPrimaryLeafRecord, 0, count*2)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		tbl.batchOldRawArena = tbl.batchOldRawArena[:0]
		out, applied, err := tbl.mergePrimaryBatchLeafRows(baseRows, leaf, dst[:0])
		if err != nil || applied != count || len(out) != count {
			b.Fatalf("merge: applied=%d len=%d err=%v", applied, len(out), err)
		}
	}
}

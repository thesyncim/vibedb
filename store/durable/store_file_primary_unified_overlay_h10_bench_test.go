package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func newH10Overlay(b *testing.B) *primaryUnifiedOverlay {
	b.Helper()
	o := newPrimaryUnifiedOverlay(
		primaryUnifiedOverlayMax,
		primaryUnifiedOverlayBuckets,
		uint64(primaryUnifiedOverlayMax),
		storeio.CommonPrimaryLeafMaxExtentBytes,
		4096,
	)
	if o == nil {
		b.Fatal("newPrimaryUnifiedOverlay returned nil")
	}
	return o
}

func seedH10Overlay(o *primaryUnifiedOverlay, n int) (keys [][]byte, hashes []uint64, buckets []storeio.BucketID) {
	keys = make([][]byte, n)
	hashes = make([]uint64, n)
	buckets = make([]storeio.BucketID, n)
	val := []byte(`{"id":1,"name":"alpha","score":42,"active":true}`)
	for i := range n {
		k := []byte(fmt.Sprintf("k/%06d", i))
		bkt := storeio.BucketID((i % 64) + 1)
		h := uint64(i)*0x9e3779b97f4a7c15 + 0x517cc1b727220a95
		keys[i] = k
		hashes[i] = h
		buckets[i] = bkt
		prep, err := o.prepare(bkt, h, uint64(i+1), k, val, len(val), 1, primaryUnifiedOverlayPut, uint8(i%250))
		if err != nil {
			panic(err)
		}
		o.publish(prep)
	}
	return keys, hashes, buckets
}

func BenchmarkH10OverlayLookupHit(b *testing.B) {
	o := newH10Overlay(b)
	keys, hashes, buckets := seedH10Overlay(o, 1024)
	gen := uint64(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		idx := i & 1023
		_, disp, _, _ := o.lookupWithWide(buckets[idx], hashes[idx], keys[idx], gen)
		if disp != primaryUnifiedOverlayValue {
			b.Fatalf("expected value, got %d", disp)
		}
	}
}

func BenchmarkH10OverlayLookupMiss(b *testing.B) {
	o := newH10Overlay(b)
	seedH10Overlay(o, 1024)
	missKey := []byte("k/999999")
	missHash := uint64(0xdeadbeefcafebabe)
	gen := uint64(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		_, disp, _, _ := o.lookupWithWide(storeio.BucketID((i&63)+1), missHash+uint64(i), missKey, gen)
		if disp != primaryUnifiedOverlayMissing {
			b.Fatalf("expected missing, got %d", disp)
		}
	}
}

func BenchmarkH10OverlayPrepareBatch64(b *testing.B) {
	o := newH10Overlay(b)
	const batchN = 64
	muts := make([]primaryUnifiedOverlayBatchMutation, batchN)
	val := []byte(`{"id":1,"name":"alpha","score":42,"active":true}`)
	for i := range batchN {
		muts[i] = primaryUnifiedOverlayBatchMutation{
			bucket:          storeio.BucketID((i % 16) + 1),
			hash:            uint64(i+1)*0x9e3779b97f4a7c15 + 1,
			key:             []byte(fmt.Sprintf("b/%06d", i)),
			value:           val,
			rawDelta:        len(val),
			countDelta:      0,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      uint8(i % 250),
			fixedLeafBytes:  4096,
			reservationWide: false,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	gen := uint64(1)
	for range b.N {
		prep, err := o.prepareBatch(gen, muts)
		if err != nil {
			b.Fatalf("prepareBatch: %v", err)
		}
		o.abortBatch(&prep)
		gen++
	}
}

func BenchmarkH10OverlayPrepareBatch128(b *testing.B) {
	o := newH10Overlay(b)
	const batchN = 128
	muts := make([]primaryUnifiedOverlayBatchMutation, batchN)
	val := []byte(`{"id":1,"name":"alpha","score":42,"active":true}`)
	for i := range batchN {
		muts[i] = primaryUnifiedOverlayBatchMutation{
			bucket:          storeio.BucketID((i % 32) + 1),
			hash:            uint64(i+1)*0x9e3779b97f4a7c15 + 1,
			key:             []byte(fmt.Sprintf("b/%06d", i)),
			value:           val,
			rawDelta:        len(val),
			countDelta:      0,
			kind:            primaryUnifiedOverlayPut,
			stableSlot:      uint8(i % 250),
			fixedLeafBytes:  4096,
			reservationWide: false,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	gen := uint64(1)
	for range b.N {
		prep, err := o.prepareBatch(gen, muts)
		if err != nil {
			b.Fatalf("prepareBatch: %v", err)
		}
		o.abortBatch(&prep)
		gen++
	}
}

func BenchmarkH10OverlayTablePutReplace(b *testing.B) {
	dir := b.TempDir()
	f, err := os.Create(filepath.Join(dir, "h10.vjc"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = f.Close() })
	tbl, err := Create(f, Options{
		ResidentBytes: 64 << 20,
		Backend:       BackendPortable,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = tbl.Close() })

	const nKeys = 256
	keys := make([][]byte, nKeys)
	for i := range nKeys {
		keys[i] = []byte(fmt.Sprintf("k/%06d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"n":0}`, i))
		if _, err := tbl.Put(keys[i], doc); err != nil {
			b.Fatal(err)
		}
	}
	docs := [][]byte{
		[]byte(`{"id":1,"n":1}`),
		[]byte(`{"id":1,"n":2}`),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if _, err := tbl.Put(keys[i&(nKeys-1)], docs[i&1]); err != nil {
			b.Fatal(err)
		}
	}
}

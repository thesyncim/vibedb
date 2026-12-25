package durable

import (
	"reflect"
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// offHeapPointer names the first Go pointer inside typ, or returns "".
func offHeapPointer(typ reflect.Type) string {
	switch typ.Kind() {
	case reflect.Struct:
		for i := range typ.NumField() {
			if at := offHeapPointer(typ.Field(i).Type); at != "" {
				return typ.Field(i).Name + "." + at
			}
		}
	case reflect.Array:
		if typ.Len() != 0 {
			return offHeapPointer(typ.Elem())
		}
	case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.String,
		reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return typ.String()
	}
	return ""
}

// The garbage collector does not scan off-heap mappings: whatever a pointer
// stored there refers to is freed under its reader.
func TestOffHeapTypesHoldNoPointers(t *testing.T) {
	for _, typ := range []reflect.Type{
		reflect.TypeFor[primaryUnifiedOverlayRecord](),
		reflect.TypeFor[primaryUnifiedOverlayBucket](),
		reflect.TypeFor[storeio.FreeExtent](),
	} {
		if at := offHeapPointer(typ); at != "" {
			t.Errorf("%v holds a pointer: %s", typ, at)
		}
	}
	if offHeapPointer(reflect.TypeFor[struct{ a [2]struct{ p *int } }]()) == "" {
		t.Error("the check misses a nested pointer")
	}
}

// A leaf folded many times between two recycles keeps every boundary, across
// garbage collections.
func TestBucketFoldBoundariesSurviveCollection(t *testing.T) {
	const maxLeaf, parent = uint32(64 << 10), uint32(16 << 10)
	overlay := newLazyPrimaryUnifiedOverlay(1<<20, primaryUnifiedOverlayBuckets,
		uint64(primaryUnifiedOverlayBuckets)*uint64(maxLeaf+parent), maxLeaf, parent)
	overlay.tableOwned = true
	overlay.ensureBacking()
	if overlay.block == nil {
		t.Skip("no off-heap mapping on this platform")
	}
	t.Cleanup(func() {
		_ = overlay.block.Close()
	})
	const bucket = storeio.BucketID(33)
	mutation := []primaryUnifiedOverlayBatchMutation{{
		bucket: bucket, hash: 333, key: []byte("00000033"), value: []byte(`{"n":1}`),
		rawDelta: 7, countDelta: 1, kind: primaryUnifiedOverlayPut,
		fixedLeafBytes: overlay.maxLeafBytes, reservationWide: true,
	}}
	defer debug.SetGCPercent(debug.SetGCPercent(1))
	var garbage [][]uint64
	const folds = 60
	for fold := range uint64(folds) {
		prepared, err := overlay.prepareBatch(2*fold+1, mutation)
		if err != nil {
			t.Fatal(err)
		}
		overlay.publishBatch(&prepared)
		overlay.markBucketFolded(bucket, 2*fold+1)
		runtime.GC()
		for size := 1; size <= 64; size *= 2 { // reuse whatever was freed
			for range 64 {
				garbage = append(garbage, make([]uint64, size), make([]uint64, 3*size))
			}
		}
	}
	for fold := range uint64(folds) {
		if got, want := overlay.bucketStaleBefore(bucket, 2*fold+2), 2*fold+1; got != want {
			t.Fatalf("boundary before %d = %d, want %d", 2*fold+2, got, want)
		}
	}
	runtime.KeepAlive(garbage)
}

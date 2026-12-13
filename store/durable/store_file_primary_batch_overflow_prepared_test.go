package durable

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// TestCollectionUpdateOverflowCompressesEachValueOnce pins the batch lane's
// single compression pass: the plan keeps every out-of-line piece in its
// stored form and the admission encodes from those pieces. It covers a
// compressible value, a multi-piece value, and an incompressible value whose
// piece stays raw, then reads everything back before and after a reopen.
func TestCollectionUpdateOverflowCompressesEachValueOnce(t *testing.T) {
	options := primaryBatchOverflowOptions(DurabilityBufferedVisible)
	options.MaxDocumentBytes = 256 << 10
	options.ResidentBytes = 64 << 20
	path := filepath.Join(t.TempDir(), "overflow-prepared.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	perPage := options.MaxPageSize - primaryOverflowPageOverhead
	if perPage <= 0 {
		t.Fatalf("per-page overflow payload = %d", perPage)
	}
	noise := make([]byte, 6<<10)
	rng := rand.New(rand.NewSource(7))
	const hex = "0123456789abcdef"
	for i := range noise {
		noise[i] = hex[rng.Intn(len(hex))]
	}
	documents := map[string][]byte{
		"inline":   primaryBatchOverflowDocument("i", 'i', 16),
		"squeezed": primaryBatchOverflowDocument("s", 's', 8<<10),
		"chained":  primaryBatchOverflowDocument("c", 'c', 2*perPage+123),
		"noisy":    fmt.Appendf(nil, `{"pad":%q,"tag":"n"}`, noise),
	}
	keys := []string{"inline", "squeezed", "chained", "noisy"}
	wantPieces := 0
	for _, key := range keys {
		if n := len(documents[key]); !collection.primaryOverflowValueIsInline(n) {
			wantPieces += 1 + (n-1)/perPage
		}
	}
	apply := func() error {
		return collection.Update(func(batch *WriteBatch) error {
			for _, key := range keys {
				if err := batch.Put([]byte(key), documents[key]); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	if got := len(collection.batchOverflowPieces); got != wantPieces {
		t.Fatalf("plan prepared %d overflow pieces, want %d", got, wantPieces)
	}
	if got := len(collection.batchOverflowChains); got != 0 {
		t.Fatalf("admission left %d prepared chains unconsumed", got)
	}
	if collection.batchOverflowArenaUsed == 0 {
		t.Fatal("no piece was stored compressed; the test values must compress")
	}
	if collection.batchOverflowArenaUsed >= len(documents["squeezed"]) {
		t.Fatalf("arena holds %d bytes for values that compress to far less",
			collection.batchOverflowArenaUsed)
	}
	for _, key := range keys {
		requirePrimaryBatchRaw(t, collection, key, documents[key])
	}
	// A second batch reuses the arena and the piece tables.
	arena := cap(collection.batchOverflowArena)
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	if got := cap(collection.batchOverflowArena); got != arena {
		t.Fatalf("arena capacity changed from %d to %d on an identical batch", arena, got)
	}
	for _, key := range keys {
		requirePrimaryBatchRaw(t, collection, key, documents[key])
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	file, err = os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, key := range keys {
		requirePrimaryBatchRaw(t, reopened, key, documents[key])
	}
}

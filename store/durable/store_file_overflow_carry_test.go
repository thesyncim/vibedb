package durable

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// TestCheckpointCarriesVolatileOverflowWithoutRecompressing checks that a
// checkpoint of the journal-backed synchronous lane moves each volatile
// overflow chain into durable extents from its stored pieces: it compresses
// nothing, and every overflow page in the file is byte for byte the page a
// fresh compress-and-encode of its own piece produces, which is what the
// checkpoint wrote before it carried pieces. It covers a compressible value, a
// multi-piece value and an incompressible raw value, read back before and
// after a reopen.
func TestCheckpointCarriesVolatileOverflowWithoutRecompressing(t *testing.T) {
	options := primaryBatchOverflowOptions(DurabilitySync)
	options.MaxDocumentBytes = 256 << 10
	options.ResidentBytes = 64 << 20
	path := filepath.Join(t.TempDir(), "overflow-carry.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	perPage := options.MaxPageSize - primaryOverflowPageOverhead
	noise := make([]byte, 6<<10)
	rng := rand.New(rand.NewSource(11))
	for i := range noise {
		noise[i] = "0123456789abcdef"[rng.Intn(16)]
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
	if err := collection.Update(func(batch *WriteBatch) error {
		for _, key := range keys {
			if err := batch.Put([]byte(key), documents[key]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := cap(collection.overflowCompressScratch); got != 0 {
		t.Fatalf("the checkpoint compressed overflow pieces again (scratch %d bytes)", got)
	}
	if cap(collection.overflowCarryScratch) == 0 {
		t.Fatal("the checkpoint carried no overflow piece")
	}
	for _, key := range keys {
		requirePrimaryBatchRaw(t, collection, key, documents[key])
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}

	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	quantum := uint32(options.PageSize)
	fileEnd := uint64(len(image)) / uint64(quantum) * uint64(quantum)
	const nextLogicalID = uint64(1) << 40
	fresh := make([]byte, options.MaxPageSize)
	found := 0
	for offset := 0; offset+storeio.PageHeaderSize <= len(image); offset += int(quantum) {
		page := image[offset:]
		if !bytes.HasPrefix(page, []byte("SJPAGE00")) {
			continue
		}
		size := int(uint32(page[16]) | uint32(page[17])<<8 | uint32(page[18])<<16 | uint32(page[19])<<24)
		if size < int(quantum) || size > len(page) {
			continue
		}
		page = page[:size]
		header, _, err := storeio.OpenPage(page)
		if err != nil || header.Kind != storeio.PageOverflow {
			continue
		}
		view, err := storeio.OpenOverflowPage(page, fileEnd, nextLogicalID, quantum)
		if err != nil {
			t.Fatalf("overflow page at %d: %v", offset, err)
		}
		data, err := view.AppendData(nil)
		if err != nil {
			t.Fatalf("overflow page at %d: %v", offset, err)
		}
		want, err := storeio.EncodeOverflowPage(
			fresh, view.Header(), data, fileEnd, nextLogicalID, quantum,
		)
		if err != nil {
			t.Fatalf("re-encode overflow page at %d: %v", offset, err)
		}
		if !bytes.Equal(page, want) {
			t.Fatalf("overflow page at %d differs from a fresh encode of its piece", offset)
		}
		found++
	}
	if found < wantPieces {
		t.Fatalf("found %d overflow pages in the file, want at least %d", found, wantPieces)
	}

	reopenedFile, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedFile.Close()
	reopened, err := Open(reopenedFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, key := range keys {
		requirePrimaryBatchRaw(t, reopened, key, documents[key])
	}
}

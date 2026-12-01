package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

func residentShareTestLedger(t *testing.T, bound uint64) *nodemem.Ledger {
	t.Helper()
	ledger := nodemem.NewLedger(nodemem.PlanFor(bound))
	t.Cleanup(func() {
		if used := ledger.PageCache.Used(); used != 0 {
			t.Errorf("page-cache share leaked %d bytes", used)
		}
	})
	return ledger
}

func residentMinimum(t *testing.T, options Options) int64 {
	t.Helper()
	options.ResidentBytes = 1
	options.ResidentShare = nil
	var capacity *ResidentCapacityError
	if _, err := NormalizeOptions(options); !errors.As(err, &capacity) {
		t.Fatalf("probe normalization = %v, want ResidentCapacityError", err)
	}
	return int64(capacity.Required)
}

func TestPageCacheShareBoundsCollectionsAndShrinksToMinimum(t *testing.T) {
	options := Options{Backend: BackendPortable, Durability: DurabilityAsyncVisible, MaxBatchDocuments: 1}
	minimum := residentMinimum(t, options)
	// A page-cache share (30% of the bound) of two full 64 MiB arenas plus
	// one arena between the minimum and the preferred size.
	ledger := residentShareTestLedger(t, uint64(128<<20+minimum+(4<<20))*100/30+100)
	share := &ledger.PageCache
	options.ResidentShare = share
	dir := t.TempDir()
	var opened []*Collection
	defer func() {
		for _, collection := range opened {
			_ = collection.Close()
		}
	}()
	var granted int64
	for i := 0; ; i++ {
		if i > 64 {
			t.Fatal("share never refused a collection")
		}
		file, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("c%d.vibe", i)), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		collection, err := Create(file, options)
		if err != nil {
			_ = file.Close()
			var shareErr *PageCacheShareErrorAlias
			if !errors.As(err, &shareErr) || !errors.Is(err, nodemem.ErrPageCacheMemory) {
				t.Fatalf("collection %d error = %v, want page-cache share refusal", i, err)
			}
			if shareErr.Minimum != minimum || shareErr.Available >= minimum {
				t.Fatalf("refusal %+v, minimum %d", shareErr, minimum)
			}
			if share.Used() != granted {
				t.Fatalf("refused create charged: used %d, granted %d", share.Used(), granted)
			}
			break
		}
		opened = append(opened, collection)
		grant := collection.residentGrant
		if grant < minimum || grant > 64<<20 {
			t.Fatalf("collection %d grant %d outside [%d, 64 MiB]", i, grant, minimum)
		}
		if grant != collection.options.ResidentBytes {
			t.Fatalf("collection %d grant %d but arena sized %d", i, grant, collection.options.ResidentBytes)
		}
		granted += grant
		if share.Used() != granted || granted > share.Limit() {
			t.Fatalf("after %d collections share used %d, granted %d, limit %d", i+1, share.Used(), granted, share.Limit())
		}
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%d", i)), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("collection %d (grant %d) put: %v", i, grant, err)
		}
	}
	if len(opened) < 3 || opened[2].residentGrant >= 64<<20 {
		t.Fatalf("expected two full grants and a shrunk third, got %d collections", len(opened))
	}
	for _, collection := range opened {
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
	opened = nil
	if share.Used() != 0 {
		t.Fatalf("closing every collection left %d charged", share.Used())
	}
}

// PageCacheShareErrorAlias keeps the test's errors.As target readable.
type PageCacheShareErrorAlias = nodemem.PageCacheShareError

func TestPageCacheShareReopensAtMinimumGrant(t *testing.T) {
	ledger := residentShareTestLedger(t, 500<<20)
	share := &ledger.PageCache
	options := Options{Backend: BackendPortable, Durability: DurabilitySync, ResidentShare: share}
	minimum := residentMinimum(t, options)
	path := filepath.Join(t.TempDir(), "reopen.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	const keys = 200
	for i := range keys {
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%05d", i)), benchDocument(i)); err != nil {
			t.Fatal(err)
		}
	}
	if collection.residentGrant != 64<<20 {
		t.Fatalf("create grant %d, want the full 64 MiB", collection.residentGrant)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()

	// Leave exactly the dirty-transaction minimum in the share.
	hold, err := share.ReserveUpTo(share.Limit()-minimum, share.Limit()-minimum)
	if err != nil {
		t.Fatal(err)
	}
	defer share.Release(hold)
	file, err = os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen at the minimum grant: %v", err)
	}
	if reopened.residentGrant != minimum || share.Used() != share.Limit() {
		t.Fatalf("reopen grant %d (minimum %d), share used %d of %d", reopened.residentGrant, minimum, share.Used(), share.Limit())
	}
	if got := reopened.Len(); got != keys {
		t.Fatalf("reopened %d keys, want %d", got, keys)
	}
	for i := keys; i < keys+50; i++ {
		if _, err := reopened.Put([]byte(fmt.Sprintf("key-%05d", i)), benchDocument(i)); err != nil {
			t.Fatalf("put at minimum grant: %v", err)
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if share.Used() != hold {
		t.Fatalf("close left %d charged beyond the hold", share.Used()-hold)
	}
}

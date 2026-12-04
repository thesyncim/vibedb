package durable

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/resourceguard"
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
	options.ResidentShare = nil
	preferred, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	minimum := residentCacheMinimum(options, preferred, Options.normalized)
	if minimum >= preferred.ResidentBytes {
		t.Fatalf("profile cannot shrink: minimum %d of %d", minimum, preferred.ResidentBytes)
	}
	return minimum
}

// The replicated-apply profile (opaque values, synchronous) has no primary
// overlay, so its read cache can shrink without changing its transaction
// geometry. A profile with an overlay derives its dirty window from the whole
// budget and never shrinks (TestPageCacheShareNeverChangesOverlayGeometry).
func shrinkableResidentOptions() Options {
	return Options{Backend: BackendPortable, Durability: DurabilitySync, OpaqueValues: true}
}

func TestPageCacheShareNeverChangesOverlayGeometry(t *testing.T) {
	ledger := residentShareTestLedger(t, 1<<20) // a share far below one budget
	options := Options{Backend: BackendPortable, Durability: DurabilityAsyncVisible, ResidentShare: ledger.PageCache}
	preferred, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	minimum := residentCacheMinimum(options, preferred, Options.normalized)
	if minimum >= preferred.ResidentBytes {
		t.Fatalf("overlay profile did not shrink: minimum %d of %d", minimum, preferred.ResidentBytes)
	}
	file, err := os.OpenFile(filepath.Join(t.TempDir(), "overlay.vibe"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if collection.residentGrant != minimum || !sameAcceptedTransactionGeometry(collection.options, preferred) {
		t.Fatalf("grant %d (want %d) violated accepted transaction geometry", collection.residentGrant, minimum)
	}
	if collection.options.primaryUnifiedOverlayBuckets == 0 || collection.options.primaryUnifiedOverlayBytes < 1<<20 {
		t.Fatalf("shrunk overlay table lost active overlay: buckets=%d bytes=%d",
			collection.options.primaryUnifiedOverlayBuckets, collection.options.primaryUnifiedOverlayBytes)
	}
	// Verify writes and reads still succeed on the shrunk overlay SQL table.
	if _, err := collection.Put([]byte("k1"), []byte(`{"id":"k1","v":1}`)); err != nil {
		t.Fatalf("Put on shrunk overlay table: %v", err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPageCacheShareBoundsCollectionsAndNeverRefusesOpen(t *testing.T) {
	options := shrinkableResidentOptions()
	minimum := residentMinimum(t, options)
	// A page-cache share (30% of the bound) of two full 64 MiB arenas plus
	// one arena between the minimum and the preferred size.
	ledger := residentShareTestLedger(t, uint64(128<<20+minimum+(4<<20))*100/30+100)
	share := ledger.PageCache
	options.ResidentShare = share
	dir := t.TempDir()
	var opened []*Collection
	defer func() {
		for _, collection := range opened {
			_ = collection.Close()
		}
	}()
	const collections = 8
	var granted int64
	for i := range collections {
		file, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("c%d.vibe", i)), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		collection, err := Create(file, options)
		if err != nil {
			t.Fatalf("collection %d open failed with the share full: %v", i, err)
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
		if share.Used() != granted {
			t.Fatalf("after %d collections share used %d, granted %d", i+1, share.Used(), granted)
		}
		// Only minimum grants may take the share past its size: the charge
		// above the share is never more than the minimums granted past it.
		if over := share.OverShare(); over > 0 && grant != minimum {
			t.Fatalf("collection %d got %d above its minimum while grants exceed the share by %d", i, grant, over)
		}
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%d", i)), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("collection %d (grant %d) put: %v", i, grant, err)
		}
	}
	if opened[0].residentGrant != 64<<20 || opened[1].residentGrant != 64<<20 ||
		opened[2].residentGrant >= 64<<20 || opened[2].residentGrant < minimum {
		t.Fatalf("expected two full grants and a shrunk third: %d %d %d",
			opened[0].residentGrant, opened[1].residentGrant, opened[2].residentGrant)
	}
	for _, collection := range opened[3:] {
		if collection.residentGrant != minimum {
			t.Fatalf("late collection granted %d, want its minimum %d", collection.residentGrant, minimum)
		}
	}
	if want := granted - share.Limit(); share.OverShare() != want || want <= 0 {
		t.Fatalf("grants over share %d, want %d", share.OverShare(), want)
	}
	for _, collection := range opened {
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
	opened = nil
	if share.Used() != 0 || share.OverShare() != 0 {
		t.Fatalf("closing every collection left %d charged", share.Used())
	}
}

func TestPageCacheShareReopensAtMinimumGrant(t *testing.T) {
	ledger := residentShareTestLedger(t, 500<<20)
	share := ledger.PageCache
	options := shrinkableResidentOptions()
	minimum := residentMinimum(t, options)
	options.ResidentShare = share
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
	hold, err := share.ReserveAtLeast(share.Limit()-minimum, share.Limit()-minimum)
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

func TestPageCacheReclaimCleanUnderPressureAndWatermark(t *testing.T) {
	ledger := residentShareTestLedger(t, 500<<20)
	share := ledger.PageCache
	options := shrinkableResidentOptions()
	options.ResidentShare = share
	path := filepath.Join(t.TempDir(), "reclaim.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	for i := range 200 {
		if _, err := collection.Put([]byte(fmt.Sprintf("k-%05d", i)), benchDocument(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	checkReads := func(label string, count int) {
		t.Helper()
		snap, err := collection.Snapshot()
		if err != nil {
			t.Fatalf("%s Snapshot: %v", label, err)
		}
		defer snap.Close()
		var buf []byte
		for i := range count {
			var found bool
			buf, found, err = snap.AppendRaw(buf[:0], []byte(fmt.Sprintf("k-%05d", i)))
			if err != nil || !found {
				t.Fatalf("%s AppendRaw(%d) found=%v err=%v", label, i, found, err)
			}
		}
	}
	// Warm clean read pages in the cache.
	checkReads("warm", 200)
	reclaimed := ReclaimCleanPageCaches(share, 4<<20)
	if reclaimed <= 0 {
		t.Fatalf("ReclaimCleanPageCaches reclaimed %d bytes, want > 0", reclaimed)
	}
	// Data must remain 100% readable after clean-page eviction.
	checkReads("post-reclaim", 200)
	// Triggering a memory watermark trip via ledger.Observe must invoke the reclaimer.
	ledger.Observe(ledger.Plan().TripBytes() + (1 << 20))
	checkReads("post-watermark", 50)
}

func TestCompactOnlineRefusedOnDiskWatermark(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compact-disk.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	collection, err := Create(file, shrinkableResidentOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()
	if _, err := collection.Put([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}

	guard := resourceguard.New(resourceguard.Options{
		DiskPath:         t.TempDir(),
		MinFreeDiskBytes: math.MaxUint64,
	})
	guard.Refresh()
	prev := resourceguard.InstalledGuard()
	resourceguard.InstallGuard(guard)
	defer resourceguard.InstallGuard(prev)

	if _, err := collection.CompactOnline(); !errors.Is(err, resourceguard.ErrDiskWatermarkExceeded) {
		t.Fatalf("CompactOnline() err = %v, want ErrDiskWatermarkExceeded", err)
	}
}

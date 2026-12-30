package durable

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibekit/nodemem"
	"github.com/thesyncim/vibekit/resourceguard"
)

func (c *Table) currentResidentGrant() int64 {
	if c == nil {
		return 0
	}
	residentHoldersMu.Lock()
	grant := c.residentGrant
	residentHoldersMu.Unlock()
	return grant
}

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

func TestPageCacheShareBoundsTablesAndNeverRefusesOpen(t *testing.T) {
	options := shrinkableResidentOptions()
	minimum := residentMinimum(t, options)
	// A page-cache share (30% of the bound) of two full 64 MiB arenas plus
	// one arena between the minimum and the preferred size.
	ledger := residentShareTestLedger(t, uint64(128<<20+minimum+(4<<20))*100/30+100)
	share := ledger.PageCache
	options.ResidentShare = share
	dir := t.TempDir()
	var opened []*Table
	defer func() {
		for _, collection := range opened {
			_ = collection.Close()
		}
	}()
	const collections = 8
	liveGrants := func() int64 {
		var sum int64
		for _, c := range opened {
			sum += c.currentResidentGrant()
		}
		return sum
	}
	for i := range collections {
		file, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("c%d.vibe", i)), os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		collection, err := Create(file, options)
		if err != nil {
			t.Fatalf("table %d open failed with the share full: %v", i, err)
		}
		opened = append(opened, collection)
		grant := collection.currentResidentGrant()
		if grant < minimum || grant > 64<<20 {
			t.Fatalf("table %d grant %d outside [%d, 64 MiB]", i, grant, minimum)
		}
		if grant != collection.options.ResidentBytes {
			t.Fatalf("table %d grant %d but arena sized %d", i, grant, collection.options.ResidentBytes)
		}
		granted := liveGrants()
		if share.Used() != granted {
			t.Fatalf("after %d tables share used %d, granted %d", i+1, share.Used(), granted)
		}
		// Only minimum grants may take the share past its size: the charge
		// above the share is never more than the minimums granted past it.
		if over := share.OverShare(); over > 0 && grant != minimum {
			t.Fatalf("table %d got %d above its minimum while grants exceed the share by %d", i, grant, over)
		}
		if _, err := collection.Put([]byte(fmt.Sprintf("key-%d", i)), []byte(`{"v":1}`)); err != nil {
			t.Fatalf("table %d (grant %d) put: %v", i, grant, err)
		}
	}
	if opened[0].options.ResidentBytes != 64<<20 || opened[1].options.ResidentBytes != 64<<20 ||
		opened[2].options.ResidentBytes >= 64<<20 || opened[2].options.ResidentBytes < minimum {
		t.Fatalf("expected two full initial grants and a shrunk third: %d %d %d",
			opened[0].options.ResidentBytes, opened[1].options.ResidentBytes, opened[2].options.ResidentBytes)
	}
	for _, collection := range opened[:3] {
		if grant := collection.currentResidentGrant(); grant < minimum || grant > collection.options.ResidentBytes {
			t.Fatalf("reclaimed grant %d outside [%d, %d]", grant, minimum, collection.options.ResidentBytes)
		}
	}
	for _, collection := range opened[3:] {
		if collection.currentResidentGrant() != minimum {
			t.Fatalf("late table granted %d, want its minimum %d", collection.currentResidentGrant(), minimum)
		}
	}
	if want := liveGrants() - share.Limit(); share.OverShare() != want || want <= 0 {
		t.Fatalf("grants over share %d, want %d", share.OverShare(), want)
	}
	for _, collection := range opened {
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
	opened = nil
	if share.Used() != 0 || share.OverShare() != 0 {
		t.Fatalf("closing every table left %d charged", share.Used())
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
	usedBefore := share.Used()
	grantBefore := collection.currentResidentGrant()
	reclaimed := ReclaimCleanPageCaches(share, 4<<20)
	if reclaimed <= 0 {
		t.Fatalf("ReclaimCleanPageCaches reclaimed %d bytes, want > 0", reclaimed)
	}
	if got := share.Used(); got != usedBefore-reclaimed {
		t.Fatalf("share.Used() after reclaim = %d, want %d (usedBefore=%d reclaimed=%d)",
			got, usedBefore-reclaimed, usedBefore, reclaimed)
	}
	if got := collection.currentResidentGrant(); got != grantBefore-reclaimed {
		t.Fatalf("table.residentGrant after reclaim = %d, want %d", got, grantBefore-reclaimed)
	}
	// Data must remain 100% readable after clean-page eviction.
	checkReads("post-reclaim", 200)
	// Triggering a memory watermark trip via ledger.Observe must invoke the reclaimer.
	usedBeforeWatermark := share.Used()
	ledger.Observe(ledger.Plan().TripBytes() + (1 << 20))
	if share.Used() >= usedBeforeWatermark {
		t.Fatalf("watermark reclaim did not reduce share.Used(): before=%d after=%d", usedBeforeWatermark, share.Used())
	}
	checkReads("post-watermark", 50)
}

func TestPageCacheReclaimCleanReleasesShareQuotaForSubsequentOpen(t *testing.T) {
	options := shrinkableResidentOptions()
	minimum := residentMinimum(t, options)
	// Give the share room for one full 64 MiB table plus one minimum grant.
	ledger := residentShareTestLedger(t, uint64(64<<20+minimum)*100/30+100)
	share := ledger.PageCache
	options.ResidentShare = share
	dir := t.TempDir()

	file1, err := os.OpenFile(filepath.Join(dir, "c1.vibe"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file1.Close()
	c1, err := Create(file1, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if c1 != nil {
			_ = c1.Close()
		}
	}()
	if c1.currentResidentGrant() != 64<<20 {
		t.Fatalf("c1 initial grant = %d, want 64 MiB", c1.currentResidentGrant())
	}

	const keys = 400
	for i := range keys {
		if _, err := c1.Put([]byte(fmt.Sprintf("k-%05d", i)), benchDocument(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := c1.Flush(); err != nil {
		t.Fatal(err)
	}
	warmC1 := func() {
		t.Helper()
		snap, err := c1.Snapshot()
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		defer snap.Close()
		var buf []byte
		for i := range keys {
			var found bool
			buf, found, err = snap.AppendRaw(buf[:0], []byte(fmt.Sprintf("k-%05d", i)))
			if err != nil || !found {
				t.Fatalf("AppendRaw(%d) found=%v err=%v", i, found, err)
			}
		}
	}

	// First verify explicit ReclaimCleanPageCaches drops share.Used() and c1's
	// grant while keeping c1 above its minimum floor and completely readable.
	warmC1()
	usedBefore := share.Used()
	reclaimed := ReclaimCleanPageCaches(share, 1<<20)
	if reclaimed <= 0 {
		t.Fatalf("ReclaimCleanPageCaches reclaimed %d, want > 0", reclaimed)
	}
	if share.Used() != usedBefore-reclaimed {
		t.Fatalf("share.Used() = %d, want %d", share.Used(), usedBefore-reclaimed)
	}
	if grant := c1.currentResidentGrant(); grant < minimum || grant != usedBefore-reclaimed {
		t.Fatalf("c1 grant = %d, want %d (>= %d)", grant, usedBefore-reclaimed, minimum)
	}

	// Re-warm c1 so it holds clean pages again, then hold all remaining share
	// capacity down to exactly minimum so c2 can only exceed minimum if
	// reserveResidentAndNormalize reclaims c1's clean-page grant back to share.
	warmC1()
	holdBytes := max(share.Limit()-share.Used()-minimum, 0)
	hold, err := share.ReserveAtLeast(holdBytes, holdBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer share.Release(hold)
	if rem := share.Limit() - share.Used(); rem > minimum {
		t.Fatalf("unexpected pre-open headroom %d > minimum %d", rem, minimum)
	}

	c1GrantBeforeOpen := c1.currentResidentGrant()
	file2, err := os.OpenFile(filepath.Join(dir, "c2.vibe"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file2.Close()
	c2, err := Create(file2, options)
	if err != nil {
		t.Fatalf("Create(c2): %v", err)
	}
	defer func() {
		if c2 != nil {
			_ = c2.Close()
		}
	}()
	if c1.currentResidentGrant() >= c1GrantBeforeOpen {
		t.Fatalf("c1 grant did not shrink during pressured c2 open: before=%d after=%d",
			c1GrantBeforeOpen, c1.currentResidentGrant())
	}
	if c2.currentResidentGrant() <= minimum {
		t.Fatalf("c2 grant = %d, want > minimum %d after reclaiming c1 clean pages",
			c2.currentResidentGrant(), minimum)
	}
	wantUsed := hold + c1.currentResidentGrant() + c2.currentResidentGrant()
	if share.Used() != wantUsed {
		t.Fatalf("share.Used() = %d, want %d (hold=%d c1=%d c2=%d)",
			share.Used(), wantUsed, hold, c1.currentResidentGrant(), c2.currentResidentGrant())
	}
	warmC1()

	// Exercise concurrent reads, writes, reclaims, and open/close under -race
	// to verify no data race, grant floor violation, or share underflow.
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		for range 8 {
			ReclaimCleanPageCaches(share, 4<<20)
		}
	}()
	go func() {
		defer wg.Done()
		for range 4 {
			snap, snapErr := c1.Snapshot()
			if snapErr != nil {
				t.Errorf("concurrent Snapshot: %v", snapErr)
				return
			}
			var buf []byte
			for i := range 50 {
				var found bool
				buf, found, snapErr = snap.AppendRaw(buf[:0], []byte(fmt.Sprintf("k-%05d", i)))
				if snapErr != nil || !found {
					t.Errorf("concurrent AppendRaw(%d) found=%v err=%v", i, found, snapErr)
					break
				}
			}
			snap.Close()
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 20 {
			if _, putErr := c1.Put([]byte(fmt.Sprintf("concurrent-%03d", i)), benchDocument(i)); putErr != nil {
				t.Errorf("concurrent Put(%d): %v", i, putErr)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 3 {
			f, openErr := os.OpenFile(filepath.Join(dir, fmt.Sprintf("ephemeral-%d.vibe", i)), os.O_RDWR|os.O_CREATE, 0o600)
			if openErr != nil {
				t.Errorf("open ephemeral %d: %v", i, openErr)
				return
			}
			ephemeral, createErr := Create(f, options)
			if createErr != nil {
				_ = f.Close()
				t.Errorf("create ephemeral %d: %v", i, createErr)
				return
			}
			if _, putErr := ephemeral.Put([]byte("e"), []byte(`{"v":1}`)); putErr != nil {
				t.Errorf("put ephemeral %d: %v", i, putErr)
			}
			if closeErr := ephemeral.Close(); closeErr != nil {
				t.Errorf("close ephemeral %d: %v", i, closeErr)
			}
			_ = f.Close()
		}
	}()
	wg.Wait()

	if grant := c1.currentResidentGrant(); grant < minimum {
		t.Fatalf("c1 grant dropped below minimum floor: %d < %d", grant, minimum)
	}
	if grant := c2.currentResidentGrant(); grant < minimum {
		t.Fatalf("c2 grant dropped below minimum floor: %d < %d", grant, minimum)
	}
	if got, want := share.Used(), hold+c1.currentResidentGrant()+c2.currentResidentGrant(); got != want {
		t.Fatalf("share.Used() after concurrent churn = %d, want %d", got, want)
	}

	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}
	c2 = nil
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	c1 = nil
	if share.Used() != hold {
		t.Fatalf("share.Used() after closing tables = %d, want hold %d", share.Used(), hold)
	}
}

func TestPageCacheReclaimCleanEnforcesActiveBudgetAndReacquiresQuota(t *testing.T) {
	options := shrinkableResidentOptions()
	options.Durability = DurabilityAsyncVisible
	options.MaxDocumentBytes = 64 << 10
	options.MaxBatchDocuments = 4
	options.MaxBatchBytes = 256 << 10
	minimum := residentMinimum(t, options)
	// Size initial ResidentBytes to minimum + 1 MiB so a modest working set
	// easily exceeds the shrunk ceiling after clean-page reclamation.
	options.ResidentBytes = minimum + (1 << 20)
	// Ensure SharePageCache (30% of bound) comfortably covers options.ResidentBytes.
	ledger := residentShareTestLedger(t, uint64(options.ResidentBytes+(2<<20))*100/30+100)
	share := ledger.PageCache
	options.ResidentShare = share

	dir := t.TempDir()
	file, err := os.OpenFile(filepath.Join(dir, "budget-ceiling.vibe"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	c1, err := Create(file, options)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	defer func() {
		if c1 != nil {
			_ = c1.Close()
		}
	}()
	initialGrant := c1.currentResidentGrant()
	if initialGrant != options.ResidentBytes {
		t.Fatalf("initial grant = %d, want %d", initialGrant, options.ResidentBytes)
	}

	// Populate enough distinct overflow-backed values that the warmed clean
	// working set exceeds minimum + 512 KiB, ensuring reads cross the shrunk
	// active budget ceiling. Use deterministic incompressible bytes so each 32 KiB
	// overflow page reserves its full multi-quantum size under LZ4.
	value := deterministicIncompressibleBytes(0x51a3e001, 32<<10)
	keys := int((minimum+(768<<10))/int64(len(value))) + 24
	for i := range keys {
		if _, err := c1.Put([]byte(fmt.Sprintf("k-%06d", i)), value); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	if err := c1.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	readAll := func(label string) {
		t.Helper()
		snap, err := c1.Snapshot()
		if err != nil {
			t.Fatalf("%s Snapshot: %v", label, err)
		}
		defer snap.Close()
		var buf []byte
		for i := range keys {
			var found bool
			buf, found, err = snap.AppendRaw(buf[:0], []byte(fmt.Sprintf("k-%06d", i)))
			if err != nil || !found || len(buf) != len(value) {
				t.Fatalf("%s AppendRaw(%d) found=%v len=%d err=%v", label, i, found, len(buf), err)
			}
		}
	}

	// Phase 1: warm all clean pages, then reclaim clean pages down to the floor.
	readAll("warm")
	reservedBefore := c1.cache.Stats().ReservedBytes
	if reservedBefore <= uint64(minimum) {
		t.Fatalf("warmed reserved bytes = %d, need > minimum %d to exercise shrunk ceiling",
			reservedBefore, minimum)
	}
	reclaimed := ReclaimCleanPageCaches(share, initialGrant)
	if reclaimed <= 0 {
		t.Fatalf("ReclaimCleanPageCaches reclaimed %d, want > 0", reclaimed)
	}
	shrunkGrant := c1.currentResidentGrant()
	shrunkBudget := c1.cache.ActiveBudgetBytes()
	if shrunkGrant >= initialGrant || shrunkGrant < minimum {
		t.Fatalf("shrunkGrant = %d, want in [%d, %d)", shrunkGrant, minimum, initialGrant)
	}
	if shrunkBudget != shrunkGrant {
		t.Fatalf("cache.ActiveBudgetBytes() = %d, want == shrunkGrant %d", shrunkBudget, shrunkGrant)
	}
	if share.Used() != shrunkGrant {
		t.Fatalf("share.Used() = %d, want %d", share.Used(), shrunkGrant)
	}

	// Phase 2: exhaust ALL remaining SharePageCache capacity so c1 CANNOT grow
	// past its shrunk grant. Re-reading the entire working set (> shrunkBudget)
	// must stay strictly within shrunkBudget and never increase share.Used().
	holdBytes := max(share.Limit()-share.Used(), 0)
	hold, err := share.ReserveAtLeast(holdBytes, holdBytes)
	if err != nil {
		t.Fatal(err)
	}
	holdReleased := false
	defer func() {
		if !holdReleased {
			share.Release(hold)
		}
	}()
	if share.Used() != share.Limit() {
		t.Fatalf("share not full: used=%d limit=%d", share.Used(), share.Limit())
	}

	readAll("capped-by-full-share")
	if got := c1.currentResidentGrant(); got != shrunkGrant {
		t.Fatalf("c1 grant grew while share was full: got %d, want %d", got, shrunkGrant)
	}
	if got := c1.cache.ActiveBudgetBytes(); got != shrunkBudget {
		t.Fatalf("c1 active budget grew while share was full: got %d, want %d", got, shrunkBudget)
	}
	if stats := c1.cache.Stats(); stats.ReservedBytes > uint64(shrunkBudget) {
		t.Fatalf("c1 bypassed shrunk ceiling on read: ReservedBytes=%d > ActiveBudgetBytes=%d",
			stats.ReservedBytes, shrunkBudget)
	}
	if got := share.Used(); got != hold+shrunkGrant || got > share.Limit() {
		t.Fatalf("share.Used() = %d, want %d (limit=%d)", got, hold+shrunkGrant, share.Limit())
	}

	// Phase 3: release the hold so SharePageCache has room again. Re-reading the
	// working set must re-acquire quota from share BEFORE growing active cache
	// residency past shrunkBudget.
	share.Release(hold)
	holdReleased = true
	readAll("regrow-with-free-share")
	regrownGrant := c1.currentResidentGrant()
	regrownBudget := c1.cache.ActiveBudgetBytes()
	if regrownGrant <= shrunkGrant || regrownGrant > initialGrant {
		t.Fatalf("regrownGrant = %d, want in (%d, %d]", regrownGrant, shrunkGrant, initialGrant)
	}
	if regrownBudget != regrownGrant {
		t.Fatalf("regrown ActiveBudgetBytes = %d, want == regrownGrant %d", regrownBudget, regrownGrant)
	}
	if share.Used() != regrownGrant {
		t.Fatalf("share.Used() after regrow = %d, want %d", share.Used(), regrownGrant)
	}
	if stats := c1.cache.Stats(); stats.ReservedBytes > uint64(regrownBudget) {
		t.Fatalf("ReservedBytes %d > regrown ActiveBudgetBytes %d", stats.ReservedBytes, regrownBudget)
	}
	if stats := c1.cache.Stats(); stats.ReservedBytes <= uint64(shrunkBudget) {
		t.Fatalf("expected regrown cache to exceed shrunkBudget (%d), got ReservedBytes=%d",
			shrunkBudget, stats.ReservedBytes)
	}

	// Phase 4: concurrent reclaim + reads + writes under -race must keep share
	// accounting exact with zero leak on Close.
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 8 {
			ReclaimCleanPageCaches(share, initialGrant)
		}
	}()
	go func() {
		defer wg.Done()
		for range 4 {
			readAll("concurrent-read")
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 16 {
			if _, putErr := c1.Put([]byte(fmt.Sprintf("extra-%04d", i)), value); putErr != nil {
				t.Errorf("concurrent Put(%d): %v", i, putErr)
				return
			}
		}
	}()
	wg.Wait()

	if got, want := share.Used(), c1.currentResidentGrant(); got != want {
		t.Fatalf("share.Used() after concurrent budget churn = %d, want %d", got, want)
	}
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	c1 = nil
	if used := share.Used(); used != 0 {
		t.Fatalf("share leaked %d bytes after Close", used)
	}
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

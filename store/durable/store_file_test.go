package durable

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func testFileStoreOptions() Options {
	return Options{
		Table:    store.Options{ChunkDocuments: 4},
		PageSize: 4096, MaxPageSize: 64 << 10, ResidentBytes: 8 << 20,
		MaxDocumentBytes: 64 << 10, MaxKeyBytes: 128, InlineValueBytes: 512,
		ReadConcurrency: 2, PrefetchQueue: 8, BufferCount: 1024,
		QueueSlots: 4, GroupLimit: 2, Backend: BackendPortable,
		Durability:        DurabilitySync,
		MaxSnapshotLeases: 8, MaxRetiredExtents: 1024,
		// These tests exercise the single-document path and pin deliberately
		// tight buffer, retirement, and residency bounds. A batch reservation
		// wide enough for the default sixty-four-document Update would not fit
		// any of them, and widening them here would stop testing the pressure
		// they were written for.
		MaxBatchDocuments: 1,
	}
}

// appendWideJSONSafePattern appends a deterministic high-entropy pattern
// spanning every printable ASCII byte except the two bytes that JSON strings
// must escape. Compression-boundary fixtures use it when their purpose depends
// on physical size: its 93-symbol pseudo-random stream resists dictionary,
// front, alphabet, and FSST substring compression, and changing seed gives
// adjacent rows independent bytes.
func appendWideJSONSafePattern(dst []byte, length, seed int) []byte {
	state := uint64(seed) + 0x9e3779b97f4a7c15
	for range length {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		position := int(z % 93)
		value := byte(' ' + position)
		if value >= '"' {
			value++
		}
		if value >= '\\' {
			value++
		}
		dst = append(dst, value)
	}
	return dst
}

func TestFileStoreDirtyBudgetUsesExtentSizes(t *testing.T) {
	options := testFileStoreOptions()
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	oldFixedFrameBound := uint64(normalized.maxTransactionPages * normalized.MaxPageSize)
	if normalized.maxTransactionBytes >= oldFixedFrameBound {
		t.Fatalf("packed dirty bound = %d, fixed-frame bound %d", normalized.maxTransactionBytes, oldFixedFrameBound)
	}
	// ResidentBytes now also narrows the adaptive dirty-leaf overlay window.
	// Converge to its one-bucket floor before checking the exact transaction
	// boundary; using the original wider window's byte bound would legitimately
	// select a smaller transaction on the second normalization.
	for {
		options.ResidentBytes = int64(normalized.maxTransactionBytes)
		next, nextErr := options.normalized()
		if nextErr != nil {
			t.Fatalf("exact adaptive dirty budget rejected: %v", nextErr)
		}
		if next.maxTransactionBytes == normalized.maxTransactionBytes {
			normalized = next
			break
		}
		normalized = next
	}
	options.ResidentBytes = int64(normalized.maxTransactionBytes)
	options.ResidentBytes--
	if _, err := options.normalized(); err == nil {
		t.Fatal("undersized dirty budget accepted")
	}
	options = testFileStoreOptions()
	options.MaxDocumentBytes = int(^uint(0) >> 1)
	if _, err := options.normalized(); err == nil {
		t.Fatal("overflowing transaction geometry accepted")
	}
	options = testFileStoreOptions()
	options.ReadMode = ReadMode(255)
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid direct-read mode accepted")
	}
	options = testFileStoreOptions()
	options.WriteMode = WriteMode(255)
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid direct-write mode accepted")
	}
	options = testFileStoreOptions()
	options.ReadConcurrency = -1
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid read concurrency accepted")
	}
	options = testFileStoreOptions()
	options.ReadQueueDepth = -1
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid read queue depth accepted")
	}
	options = testFileStoreOptions()
	options.PrefetchQueue = 32769
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid prefetch queue accepted")
	}
	options = testFileStoreOptions()
	options.QueueSlots = int(^uint(0) >> 1)
	if _, err := options.normalized(); err == nil {
		t.Fatal("overflowing commit queue accepted")
	}
	options = testFileStoreOptions()
	options.MaxRetiredExtents = 1<<24 + 1
	if _, err := options.normalized(); err == nil {
		t.Fatal("retirement capacity beyond allocator limit accepted")
	}
	options = testFileStoreOptions()
	options.MaxRetiredExtents = 1 << 24
	options.ResidentBytes = 128 << 20
	options.BufferCount = 32_768
	if _, err := options.normalized(); err != nil {
		t.Fatalf("100M retirement capacity rejected: %v", err)
	}
	options = testFileStoreOptions()
	options.CommitCoalesce = time.Second + 1
	if _, err := options.normalized(); err == nil {
		t.Fatal("invalid commit coalescing window accepted")
	}
	options = testFileStoreOptions()
	options.MaxBatchBytes = options.MaxDocumentBytes
	if _, err := options.normalized(); err == nil {
		t.Fatal("batch byte bound that cannot hold every key accepted")
	}
}

func TestPrimaryVolatileReservationUsesExactExtentBudget(t *testing.T) {
	options := testFileStoreOptions()
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	collection := Table{tableResources: tableResources{options: normalized}}
	const fileEnd = uint64(8 << 20)
	got, err := collection.primaryVolatileReservationEnd(fileEnd)
	if err != nil {
		t.Fatal(err)
	}
	if want := fileEnd + normalized.maxTransactionPhysicalBytes; got != want {
		t.Fatalf("reservation end = %d, want exact extent budget %d", got, want)
	}
	oldFixedFrameEnd := fileEnd + uint64(normalized.maxTransactionPages)*
		uint64(normalized.MaxPageSize)
	if got >= oldFixedFrameEnd {
		t.Fatalf("exact reservation end = %d, old fixed-frame end %d", got, oldFixedFrameEnd)
	}
	t.Logf(
		"checkpoint reservation: exact=%d bytes fixed-frame=%d bytes reduction=%.2fx",
		normalized.maxTransactionPhysicalBytes,
		oldFixedFrameEnd-fileEnd,
		float64(oldFixedFrameEnd-fileEnd)/float64(normalized.maxTransactionPhysicalBytes),
	)
	if _, err := collection.primaryVolatileReservationEnd(
		math.MaxUint64 - normalized.maxTransactionPhysicalBytes + 1,
	); !errors.Is(err, storeio.ErrInvalidWrite) {
		t.Fatalf("overflow reservation = %v, want ErrInvalidWrite", err)
	}
	allocs := alloctest.PerRun(1_000, func() {
		if _, reserveErr := collection.primaryVolatileReservationEnd(fileEnd); reserveErr != nil {
			panic(reserveErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("reservation allocations = %.1f, want zero", allocs)
	}
}

func TestPhysicalExtentReservationDoesNotInflateResidentAdmission(t *testing.T) {
	options := testFileStoreOptions()
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	// Converge the adaptive overlay to the smallest resident budget it admits.
	// The persisted namespace must remain wider because its routing metadata
	// uses 8/64 KiB extent classes, but those padding bytes are not cache frames.
	for {
		options.ResidentBytes = int64(normalized.maxTransactionBytes)
		next, normalizeErr := options.normalized()
		if normalizeErr != nil {
			t.Fatalf("resident dirty bound rejected by physical reservation: %v", normalizeErr)
		}
		if next.maxTransactionBytes == normalized.maxTransactionBytes {
			normalized = next
			break
		}
		normalized = next
	}
	if normalized.maxTransactionPhysicalBytes <= normalized.maxTransactionBytes {
		t.Fatalf(
			"physical reservation = %d, resident dirty bound = %d; fixture no longer exercises split accounting",
			normalized.maxTransactionPhysicalBytes, normalized.maxTransactionBytes,
		)
	}
	collection := Table{tableResources: tableResources{options: normalized}}
	const fileEnd = uint64(16 << 20)
	end, err := collection.primaryVolatileReservationEnd(fileEnd)
	if err != nil {
		t.Fatal(err)
	}
	if want := fileEnd + normalized.maxTransactionPhysicalBytes; end != want {
		t.Fatalf("physical reservation end = %d, want %d", end, want)
	}
}

func TestFileStoreTransactionExtentBytesClassifiesPhysicalParents(t *testing.T) {
	const (
		totalPages = 12
		maxPages   = 3
		parents    = 4
	)
	want := uint64(maxPages*(64<<10) +
		storeio.GlobalTabletCatalogRootBytes +
		parents*storeio.GlobalTabletCatalogNodeBytes +
		(totalPages-maxPages-1-parents)*(4<<10))
	if got := fileStoreTransactionExtentBytes(
		totalPages, maxPages, parents, 4<<10, 64<<10,
	); got != want {
		t.Fatalf("classified transaction bytes = %d, want %d", got, want)
	}
	// Hostile class counts are capped by the descriptor ceiling rather than
	// double-charging the same frame.
	if got, wantCapped := fileStoreTransactionExtentBytes(
		2, 99, 99, 4<<10, 64<<10,
	), uint64(storeio.GlobalTabletCatalogRootBytes+(64<<10)); got != wantCapped {
		t.Fatalf("capped transaction bytes = %d, want %d", got, wantCapped)
	}
}

func TestFileStoreHostileBatchPageGeometrySaturatesBeforeClassification(t *testing.T) {
	if got := fileStoreSaturatingAdd(math.MaxInt-1, 1); got != math.MaxInt {
		t.Fatalf("exact boundary add = %d, want MaxInt", got)
	}
	if got := fileStoreSaturatingAdd(math.MaxInt, 1); got != math.MaxInt {
		t.Fatalf("overflowing add = %d, want saturated MaxInt", got)
	}
	if got := fileStoreSaturatingMul(math.MaxInt/2+1, 2); got != math.MaxInt {
		t.Fatalf("overflowing multiply = %d, want saturated MaxInt", got)
	}
	maxInt := int(^uint(0) >> 1)
	maxIntUint := uint64(maxInt)
	wantProduct := uint64(math.MaxUint64)
	if maxIntUint <= math.MaxUint64/maxIntUint {
		wantProduct = maxIntUint * maxIntUint
	}
	if got := fileStoreSaturatingByteProduct(maxInt, maxInt); got != wantProduct {
		t.Fatalf("boundary byte product = %d, want %d", got, wantProduct)
	}
	if got := fileStoreSaturatingByteAdd(math.MaxUint64, 1); got != math.MaxUint64 {
		t.Fatalf("overflowing byte add = %d, want MaxUint64", got)
	}

	options := testFileStoreOptions()
	options.MaxBatchDocuments = math.MaxInt - 1
	options.MaxBatchBytes = math.MaxInt
	options.MaxKeyBytes = 1
	options.MaxDocumentBytes = 1
	options.InlineValueBytes = 1
	options.ResidentBytes = math.MaxInt64
	options.MaxRetiredExtents = 1 << 24
	options.Indexes = nil
	if got := batchMetadataBasePages(options, 0); got != math.MaxInt {
		t.Fatalf("hostile base pages = %d, want saturated MaxInt", got)
	}
	if got := batchMetadataPages(options, 0); got != math.MaxInt {
		t.Fatalf("hostile metadata pages = %d, want saturated MaxInt", got)
	}
	if _, err := options.normalized(); err == nil {
		t.Fatal("hostile unindexed page geometry was accepted")
	}
	options.Indexes = []store.IndexDefinition{
		{Name: "x", Paths: []string{"/x"}},
	}
	if got := batchMetadataBasePages(options, 1); got != math.MaxInt {
		t.Fatalf("hostile indexed base pages = %d, want saturated MaxInt", got)
	}
	if _, err := options.normalized(); err == nil {
		t.Fatal("hostile indexed page geometry was accepted")
	}

	boundary := testFileStoreOptions()
	boundary.MaxKeyBytes = 1
	boundary.MaxDocumentBytes = 1
	boundary.InlineValueBytes = 1
	boundary.Indexes = nil
	firstRejectedDocuments := 1
	for batchMetadataPages(boundary, 0)+1 < 32768 {
		firstRejectedDocuments++
		boundary.MaxBatchDocuments = firstRejectedDocuments
	}
	previous := boundary
	previous.MaxBatchDocuments = firstRejectedDocuments - 1
	if got := batchMetadataPages(previous, 0) + 1; got >= 32768 {
		t.Fatalf("page geometry below boundary = %d, want below 32768", got)
	}
	boundary.MaxBatchBytes = firstRejectedDocuments + 1
	boundary.ResidentBytes = math.MaxInt64
	boundary.MaxRetiredExtents = 1 << 24
	boundary.BufferCount = 32768
	if _, err := boundary.normalized(); err == nil {
		t.Fatalf("%d-document geometry at the 32768-page cap was accepted",
			firstRejectedDocuments)
	}
}

func TestFileStoreDirectReadModeAndCallerDescriptorLifetime(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-direct-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ReadMode = ReadDirectTry
	options.WriteMode = WriteDirectTry
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Put([]byte("direct:key"), []byte(`{"mode":"observable"}`)); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := reopened.AppendRaw(make([]byte, 0, 64), []byte("direct:key"))
	if err != nil || !ok || string(got) != `{"mode":"observable"}` {
		t.Fatalf("direct-mode read = (%q,%v,%v)", got, ok, err)
	}
	stats := reopened.Stats()
	if stats.PageReads == 0 {
		t.Fatalf("direct-mode reopen performed no cache-miss read: %+v", stats)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	// table owns only independently reopened direct descriptors. Closing
	// them must never close or alter the caller-owned descriptor.
	var magic [8]byte
	if _, err := file.ReadAt(magic[:], 0); err != nil {
		t.Fatalf("caller descriptor after Table.Close: %v", err)
	}
}

func TestFileStoreCreateOpenAndSnapshotLifetime(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fs.Stats().CommitCapacityBytes,
		uint64(min(options.BufferCount, 16)*options.MaxPageSize); got != want {
		t.Fatalf("commit capacity = %d, want %d", got, want)
	}
	reusableCapacity := options.MaxRetiredExtents +
		min(options.MaxRetiredExtents, freeReclaimBatch)
	if got, want := fs.Stats().ReusableCapacityBytes, uint64(reusableCapacity)*uint64(unsafe.Sizeof(storeio.FreeExtent{})); got != want {
		t.Fatalf("reusable capacity = %d, want %d", got, want)
	}
	if got, want := fs.Stats().ReusableIndexBytes,
		uint64(storeio.FreeExtentIndexCapacity(reusableCapacity))*8; got != want {
		t.Fatalf("reusable index = %d, want %d", got, want)
	}
	if got, want := fs.Stats().RetiredIntervalIndexBytes,
		uint64(storeio.RetiredIntervalIndexStorageBytes(
			options.MaxRetiredExtents,
		)); got != want {
		t.Fatalf("retired interval index = %d, want %d", got, want)
	}
	if got, want := fs.Stats().RetiredExtentArenaBytes,
		uint64(storeio.RetiredExtentStorageBytes(
			options.MaxRetiredExtents,
		)); got != want {
		t.Fatalf("retired extent arena = %d, want %d", got, want)
	}
	if fs.reusableBlock.OutsideHeap() &&
		fs.Stats().RetiredIntervalIndexExternalBytes !=
			fs.Stats().RetiredIntervalIndexBytes {
		t.Fatalf("retired interval index external accounting = %+v", fs.Stats())
	}
	if fs.reusableBlock.OutsideHeap() &&
		fs.Stats().RetiredExtentArenaExternalBytes !=
			fs.Stats().RetiredExtentArenaBytes {
		t.Fatalf("retired extent arena external accounting = %+v", fs.Stats())
	}
	if fs.Len() != 0 || fs.Generation() != 1 || fs.DurableGeneration() != 1 {
		t.Fatalf("created state = len %d generation %d durable %d", fs.Len(), fs.Generation(), fs.DurableGeneration())
	}
	if got, ok, err := fs.AppendRaw(nil, []byte("missing")); err != nil || ok || got != nil {
		t.Fatalf("AppendRaw missing = (%q,%v,%v)", got, ok, err)
	}
	snapshot, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Len() != 0 || snapshot.Generation() != 1 {
		t.Fatalf("snapshot = len %d generation %d", snapshot.Len(), snapshot.Generation())
	}
	if err := fs.Close(); !errors.Is(err, storeio.ErrLeasesActive) {
		t.Fatalf("Close with snapshot = %v, want %v", err, storeio.ErrLeasesActive)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Len() != 0 || reopened.Generation() != 1 || reopened.DurableGeneration() != 1 {
		t.Fatalf("reopened state = len %d generation %d durable %d", reopened.Len(), reopened.Generation(), reopened.DurableGeneration())
	}
}

func newFileStoreWithPendingRetirement(
	t *testing.T,
) (*Table, *os.File) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "file-fs-close-stats-*")
	if err != nil {
		t.Fatal(err)
	}
	fs, err := Create(file, testFileStoreOptions())
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if created, err := fs.Put([]byte("held"), []byte(`{"value":1}`)); err != nil || !created {
		_ = fs.Close()
		_ = file.Close()
		t.Fatalf("initial Put = (%v,%v)", created, err)
	}
	snapshot, err := fs.Snapshot()
	if err != nil {
		_ = fs.Close()
		_ = file.Close()
		t.Fatal(err)
	}
	if created, err := fs.Put([]byte("held"), []byte(`{"value":2}`)); err != nil || created {
		_ = snapshot.Close()
		_ = fs.Close()
		_ = file.Close()
		t.Fatalf("replacement Put = (%v,%v)", created, err)
	}
	if stats := fs.Stats(); stats.PendingRetiredExtents == 0 {
		_ = snapshot.Close()
		_ = fs.Close()
		_ = file.Close()
		t.Fatal("replacement did not leave a snapshot-fenced retirement")
	}
	if err := snapshot.Close(); err != nil {
		_ = fs.Close()
		_ = file.Close()
		t.Fatal(err)
	}
	if stats := fs.Stats(); stats.PendingRetiredExtents == 0 {
		_ = fs.Close()
		_ = file.Close()
		t.Fatal("closing snapshot unexpectedly drained retirement metadata")
	}
	return fs, file
}

func TestFileStoreStatsAfterCloseDetachesRetirementArenas(t *testing.T) {
	fs, file := newFileStoreWithPendingRetirement(t)
	defer file.Close()
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if fs.reclaimer != nil || fs.reusableBlock != nil {
		t.Fatal("Close retained a view into retirement metadata")
	}
	if stats := fs.Stats(); stats != (Stats{}) {
		t.Fatalf("Stats after Close = %+v, want zero", stats)
	}
}

func TestFileStoreStatsConcurrentWithCloseAndPendingRetirements(t *testing.T) {
	fs, file := newFileStoreWithPendingRetirement(t)
	defer file.Close()

	const readers = 16
	start := make(chan struct{})
	stop := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	for range readers {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			for {
				select {
				case <-stop:
					return
				default:
					_ = fs.Stats()
				}
			}
		}()
	}
	ready.Wait()
	close(start)
	if err := fs.Close(); err != nil {
		close(stop)
		done.Wait()
		t.Fatal(err)
	}
	close(stop)
	done.Wait()
	if stats := fs.Stats(); stats != (Stats{}) {
		t.Fatalf("Stats after concurrent Close = %+v, want zero", stats)
	}
}

func TestFileStorePublishedStateStaysCompact(t *testing.T) {
	const maxPublishedStateBytes = 640
	if size := unsafe.Sizeof(fileStoreState{}); size > maxPublishedStateBytes {
		t.Fatalf("published state is %d bytes, want at most %d", size, maxPublishedStateBytes)
	}
}

func TestFileStoreExclusiveWriterLease(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-writer-lock-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	// Advisory locks commonly permit a second acquisition through the same
	// descriptor. The in-process registry must reject that case too.
	if _, err := Open(file, options); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("same-descriptor second writer = %v, want %v", err, ErrWriterLocked)
	}
	second, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if _, err := Open(second, options); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("second-descriptor writer = %v, want %v", err, ErrWriterLocked)
	}

	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(second, options)
	if err != nil {
		t.Fatalf("writer lease remained after Close: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateFileStoreRequiresEmptyFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-nonempty-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err := file.Write([]byte("occupied")); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(file, testFileStoreOptions()); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("Create = %v, want %v", err, ErrNotEmpty)
	}
}

func TestFileStoreMutationsOverflowSnapshotAndReopen(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-mutations-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]string)
	for i := range 10 {
		key := fmt.Sprintf("key-%02d", i)
		value := fmt.Sprintf(`{"key":%q,"value":%d}`, key, i)
		created, putErr := fs.Put([]byte(key), []byte(value))
		if putErr != nil || !created {
			t.Fatalf("Put(%q) = (%v,%v)", key, created, putErr)
		}
		want[key] = value
	}
	if fs.Len() != uint64(len(want)) {
		t.Fatalf("Len = %d, want %d", fs.Len(), len(want))
	}

	snapshot, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	old := want["key-01"]
	large := `{"payload":"` + strings.Repeat("large-value-", 400) + `"}`
	created, err := fs.Put([]byte("key-01"), []byte(large))
	if err != nil || created {
		t.Fatalf("update = (%v,%v), want existing", created, err)
	}
	want["key-01"] = large
	if got, ok, err := snapshot.AppendRaw(nil, []byte("key-01")); err != nil || !ok || string(got) != old {
		t.Fatalf("old snapshot = (%q,%v,%v), want %q", got, ok, err, old)
	}
	if got, ok, err := fs.AppendRaw(nil, []byte("key-01")); err != nil || !ok || string(got) != large {
		t.Fatalf("current overflow = (%d bytes,%v,%v), want %d bytes", len(got), ok, err, len(large))
	}
	deleted, err := fs.Delete([]byte("key-02"))
	if err != nil || !deleted {
		t.Fatalf("Delete existing = (%v,%v)", deleted, err)
	}
	delete(want, "key-02")
	if deleted, err := fs.Delete([]byte("key-02")); err != nil || deleted {
		t.Fatalf("Delete missing = (%v,%v)", deleted, err)
	}
	if got, ok, err := snapshot.AppendRaw(nil, []byte("key-02")); err != nil || !ok || string(got) == "" {
		t.Fatalf("snapshot deleted key = (%q,%v,%v)", got, ok, err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Len() != uint64(len(want)) {
		t.Fatalf("reopened Len = %d, want %d", reopened.Len(), len(want))
	}
	queued, err := reopened.PrefetchKeys([][]byte{[]byte("key-09"), []byte("key-00"), []byte("missing"), []byte("key-05"), []byte("key-01")})
	if err != nil || queued == 0 {
		t.Fatalf("PrefetchKeys = (%d,%v)", queued, err)
	}
	if stats := reopened.Stats(); stats.PrefetchQueued < uint64(queued) || stats.CapacityBytes == 0 || stats.DocumentCount != uint64(len(want)) {
		t.Fatalf("Stats after prefetch = %+v", stats)
	}
	for key, value := range want {
		got, ok, getErr := reopened.AppendRaw(nil, []byte(key))
		if getErr != nil || !ok || string(got) != value {
			t.Fatalf("reopened %q = (%q,%v,%v), want %q", key, got, ok, getErr, value)
		}
	}
	if got, ok, err := reopened.AppendRaw(nil, []byte("key-02")); err != nil || ok || got != nil {
		t.Fatalf("reopened deleted key = (%q,%v,%v)", got, ok, err)
	}
}

func TestFileStoreRejectsInvalidMutationWithoutPublishing(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-invalid-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fs, err := Create(file, testFileStoreOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	generation := fs.Generation()
	if _, err := fs.Put([]byte("bad"), []byte(`{"unterminated":`)); err == nil {
		t.Fatal("Put invalid JSON succeeded")
	}
	if fs.Generation() != generation || fs.Len() != 0 {
		t.Fatalf("invalid Put published generation %d len %d", fs.Generation(), fs.Len())
	}
	if _, err := fs.Put([]byte(strings.Repeat("k", fs.options.MaxKeyBytes+1)), []byte(`null`)); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("oversize key = %v, want %v", err, ErrKeyTooLarge)
	}
}

func TestFileStoreReusesExtentsWithoutViolatingSnapshots(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-reuse-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	// This test reads super.FileEnd directly to observe physical copy-on-write
	// reuse. The synchronous primary lane stages each Put in a volatile append
	// region far past the durable FileEnd and only materializes it at a checkpoint,
	// so its visible FileEnd swings and never plateaus. The async lane's committer
	// writes each generation to the device, so its FileEnd is the physical
	// high-water this test is written against.
	options.Durability = DurabilityAsyncVisible
	options.MaxRetiredExtents = 1024
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer fs.Close()
	if _, err := fs.Put([]byte("hot"), []byte(`{"version":0}`)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := fs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	beforePinned := fs.state.Load().fileEnd
	for version := 1; version <= 20; version++ {
		if _, err := fs.Put([]byte("hot"), []byte(fmt.Sprintf(`{"version":%d}`, version))); err != nil {
			t.Fatal(err)
		}
	}
	afterPinned := fs.state.Load().fileEnd
	if afterPinned <= beforePinned {
		t.Fatalf("active snapshot did not fence reuse: fileEnd %d -> %d", beforePinned, afterPinned)
	}
	if got, ok, err := snapshot.AppendRaw(nil, []byte("hot")); err != nil || !ok || string(got) != `{"version":0}` {
		t.Fatalf("pinned value after churn = (%q,%v,%v)", got, ok, err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}

	// A retired extent is reusable once both superblock slots name a
	// generation past its retirement. On the async lane the committer trails
	// publication by a varying number of generations, and every generation it
	// trails keeps one more copy of the rewritten pages pinned, so an
	// unflushed FileEnd wanders with the committer's lag rather than with any
	// growth in what the store holds. Flushing each version makes the reuse
	// fence a function of the workload alone: steady-state overwrites must
	// then fit in the file they already have, at every step.
	putFlushed := func(version int) {
		t.Helper()
		if _, err := fs.Put([]byte("hot"), []byte(fmt.Sprintf(`{"version":%d}`, version))); err != nil {
			t.Fatal(err)
		}
		if err := fs.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for version := 21; version <= 40; version++ {
		putFlushed(version)
	}
	plateau := fs.state.Load().fileEnd
	for version := 41; version <= 80; version++ {
		putFlushed(version)
		if got := fs.state.Load().fileEnd; got != plateau {
			t.Fatalf("copy-on-write file did not plateau: %d -> %d at version %d", plateau, got, version)
		}
	}
	if got, ok, err := fs.AppendRaw(nil, []byte("hot")); err != nil || !ok || string(got) != `{"version":80}` {
		t.Fatalf("latest value = (%q,%v,%v)", got, ok, err)
	}
}

func TestFileStorePersistsReusableExtentsAcrossReopen(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-fs-free-log-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// Physical allocation is what publishes the inline free log and, on a reopened
	// store, triggers the lazy free-log replay. The synchronous lane stages each
	// mutation as a volatile frame and does that allocation at the next checkpoint,
	// so this test checkpoints at each observation point; the reads are of settled
	// durable state, not the volatile append region, and stay deterministic across
	// the whole package (an async committer's plateau does not).
	options := testFileStoreOptions()
	options.MaxRetiredExtents = 1024
	fs, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Put([]byte("hot"), []byte(`0`)); err != nil {
		t.Fatal(err)
	}
	for version := 1; version <= 30; version++ {
		if _, err := fs.Put([]byte("hot"), []byte(fmt.Sprintf(`%d`, version))); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Flush(); err != nil {
		t.Fatal(err)
	}
	if fs.inlineFree.Len() == 0 {
		t.Fatal("churn did not publish a durable inline free log")
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.freeLoaded {
		t.Fatal("Open eagerly replayed the free log")
	}
	if _, err := reopened.Put([]byte("hot"), []byte(`31`)); err != nil {
		t.Fatal(err)
	}
	// The synchronous lane's first physical allocation is the checkpoint, which
	// draws from free space and lazily replays the bounded free log.
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	if !reopened.freeLoaded {
		t.Fatal("first checkpoint did not lazily replay the bounded free log")
	}
	for version := 32; version <= 50; version++ {
		if _, err := reopened.Put([]byte("hot"), []byte(fmt.Sprintf(`%d`, version))); err != nil {
			t.Fatal(err)
		}
	}
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	plateau := reopened.Stats().FileEnd
	for version := 51; version <= 80; version++ {
		if _, err := reopened.Put([]byte("hot"), []byte(fmt.Sprintf(`%d`, version))); err != nil {
			t.Fatal(err)
		}
	}
	if err := reopened.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := reopened.Stats().FileEnd; got != plateau {
		t.Fatalf("reopened allocator did not plateau: %d -> %d", plateau, got)
	}
}

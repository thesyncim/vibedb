//go:build linux

package durable

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestFileStoreRequiredDirectReads(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-required-direct-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ReadMode = ReadDirectRequire
	collection, err := Create(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) {
		t.Skipf("test filesystem has no O_DIRECT support: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !collection.Stats().DirectReads {
		t.Fatal("required direct reads were not reported active")
	}
	// Large enough that a read-ahead scan has consecutive pages to coalesce and
	// prefetch. A smaller corpus stopped exercising either once the chunk
	// directory became only as tall as its chunk count requires, leaving too
	// few pages for the read-ahead to get ahead of.
	const documents = 512
	for row := range documents {
		key := fmt.Sprintf("linux:direct:%04d", row)
		value := fmt.Appendf(nil, `{"v":%d}`, row)
		if _, err := collection.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok, err := reopened.AppendRaw(nil, []byte("linux:direct:0001")); err != nil || !ok || string(got) != `{"v":1}` {
		t.Fatalf("required direct read = (%q,%v,%v)", got, ok, err)
	}
	snapshot, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	if _, err := snapshot.RangeRawBuffer(nil, func(_, _ []byte) error {
		rows++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	if rows != documents {
		t.Fatalf("required direct read-ahead rows = %d, want %d", rows, documents)
	}
	// The ordered primary graph's scans acquire leaves through the cursor
	// directly and never feed the prefetch pipeline, so only the direct-read
	// mode and the fact that device reads happened are load-bearing here.
	if stats := reopened.Stats(); !stats.DirectReads || stats.PageReads == 0 {
		t.Fatalf("required direct stats = %+v", stats)
	}
}

func TestFileStoreRequiredDirectWrites(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-required-direct-write-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.WriteMode = WriteDirectRequire
	collection, err := Create(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) {
		t.Skipf("test filesystem has no O_DIRECT support: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if stats := collection.Stats(); !stats.DirectWrites || stats.DirectReads {
		t.Fatalf("required direct-write stats = %+v", stats)
	}
	for row := range 64 {
		key := fmt.Sprintf("linux:direct-write:%02d", row)
		value := fmt.Appendf(nil, `{"v":%d}`, row)
		if _, err := collection.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if stats := reopened.Stats(); !stats.DirectWrites || stats.DirectReads {
		t.Fatalf("reopened direct-write stats = %+v", stats)
	}
	if got, ok, err := reopened.AppendRaw(nil, []byte("linux:direct-write:63")); err != nil || !ok || string(got) != `{"v":63}` {
		t.Fatalf("required direct write = (%q,%v,%v)", got, ok, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	var magic [8]byte
	if _, err := file.ReadAt(magic[:], 0); err != nil {
		t.Fatalf("caller descriptor after direct writer Close: %v", err)
	}
}

func TestFileStoreRequiredDirectReadWrite(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-required-direct-rw-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.ReadMode = ReadDirectRequire
	options.WriteMode = WriteDirectRequire
	collection, err := Create(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) {
		t.Skipf("test filesystem has no O_DIRECT support: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	for row := range 64 {
		key := fmt.Sprintf("linux:direct-rw:%02d", row)
		value := fmt.Appendf(nil, `{"v":%d}`, row)
		if _, err := collection.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok, err := reopened.AppendRaw(nil, []byte("linux:direct-rw:31")); err != nil || !ok || string(got) != `{"v":31}` {
		t.Fatalf("required direct read/write = (%q,%v,%v)", got, ok, err)
	}
	if stats := reopened.Stats(); !stats.DirectReads || !stats.DirectWrites || stats.PageReads == 0 {
		t.Fatalf("required direct read/write stats = %+v", stats)
	}
}

// pressureKey spells one fixture key. The writer, the concurrent readers, and
// the deleter below must agree exactly; they did not once, and a widened row
// count silently turned every read into a miss for a key that was never
// written.
func pressureKey(row uint32) string { return fmt.Sprintf("pressure:%06d", row) }

func TestFileStoreDirectReadWriteUnderCachePressure(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-direct-pressure-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.ReadMode = ReadDirectRequire
	options.WriteMode = WriteDirectRequire
	options.MaxSnapshotLeases = 64
	options.MaxRetiredExtents = 1 << 14
	normalized, err := options.normalized()
	if err != nil {
		t.Fatal(err)
	}
	options.ResidentBytes = int64(2 * normalized.maxTransactionBytes)
	collection, err := Create(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) {
		t.Skipf("test filesystem has no O_DIRECT support: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// The point of this fixture is a file far larger than the page cache, so
	// that reads genuinely miss and take the direct path. Write until that is
	// true rather than assuming a record count achieves it: the file this store
	// produces for a given number of records is not fixed, and has already
	// shrunk by roughly five times as free-space reclamation improved, which
	// silently turned a fixed count into a fixture that no longer applied any
	// pressure at all.
	const (
		minimumRecords      = 2048
		maximumRecords      = 1 << 16
		pressurePayloadSize = 4096
	)
	// Reach the checked file/cache ratio with page-sized values rather than up
	// to a million tiny point commits. The assertion below remains the source
	// of truth for pressure; this only removes commit-count amplification from
	// the fixture so slow shared disks cannot consume the package timeout before
	// the concurrent read/write phase starts.
	valueBuffer := make([]byte, 0, pressurePayloadSize+128)
	records := 0
	for row := 0; row < maximumRecords; row++ {
		key := pressureKey(uint32(row))
		value := fmt.Appendf(
			valueBuffer[:0],
			`{"id":%d,"version":0,"payload":"%0*d"}`,
			row, pressurePayloadSize, row,
		)
		if _, err := collection.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
		records = row + 1
		if records >= minimumRecords && records%256 == 0 {
			stats := collection.Stats()
			if stats.FileEnd > 10*stats.CapacityBytes {
				break
			}
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	initial := collection.Stats()
	if initial.FileEnd <= 10*initial.CapacityBytes || !initial.DirectReads || !initial.DirectWrites {
		t.Fatalf("direct pressure setup after %d records = %+v", records, initial)
	}

	stop := make(chan struct{})
	failures := make(chan error, 8)
	var readers sync.WaitGroup
	for worker := range 4 {
		readers.Add(1)
		go func(worker int) {
			defer readers.Done()
			row := uint32(worker)
			dst := make([]byte, 0, 128)
			for {
				select {
				case <-stop:
					return
				default:
				}
				row = row*1664525 + 1013904223
				key := pressureKey(row % uint32(records))
				snapshot, err := collection.Snapshot()
				if err != nil {
					failures <- err
					return
				}
				value, ok, readErr := snapshot.AppendRaw(dst[:0], []byte(key))
				closeErr := snapshot.Close()
				if readErr != nil {
					failures <- readErr
					return
				}
				if closeErr != nil {
					failures <- closeErr
					return
				}
				// The writer briefly deletes one key before reinserting it.
				if ok && len(value) == 0 {
					failures <- fmt.Errorf("empty value for %s", key)
					return
				}
			}
		}(worker)
	}

	for version := 1; version <= 256; version++ {
		row := version & 63
		key := pressureKey(uint32(row))
		if version%32 == 0 {
			if deleted, err := collection.Delete([]byte(key)); err != nil || !deleted {
				close(stop)
				readers.Wait()
				t.Fatalf("Delete(%s) = (%v,%v)", key, deleted, err)
			}
		}
		value := fmt.Appendf(nil, `{"id":%d,"version":%d,"payload":"%064d"}`, row, version, version)
		if _, err := collection.Put([]byte(key), value); err != nil {
			close(stop)
			readers.Wait()
			t.Fatal(err)
		}
		select {
		case err := <-failures:
			close(stop)
			readers.Wait()
			t.Fatal(err)
		default:
		}
	}
	close(stop)
	readers.Wait()
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	stats := collection.Stats()
	if stats.ResidentBytes > stats.CapacityBytes || stats.DirtyBytes != 0 ||
		stats.PinnedPages != 0 || stats.Evictions == 0 || stats.PageReads == 0 ||
		!stats.DirectReads || !stats.DirectWrites {
		t.Fatalf("direct pressure stats = %+v", stats)
	}
}

func TestFileStoreDirectIOUring(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-store-direct-ring-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	options.Backend = BackendIOUring
	options.ReadMode = ReadDirectRequire
	options.WriteMode = WriteDirectRequire
	// The test stores tiny inline documents. Keep fixed-buffer registration
	// small so a shared CI host's memlock pressure does not decide whether
	// the reopen path can be exercised; the ordered primary graph's floor is
	// the 64 KiB catalog root extent.
	options.MaxPageSize = 64 << 10
	options.MaxDocumentBytes = options.PageSize
	collection, err := Create(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) ||
		errors.Is(err, storeio.ErrUnavailable) ||
		errors.Is(err, storeio.ErrUnsupported) {
		t.Skipf("test host cannot provide direct io_uring I/O: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if stats := collection.Stats(); stats.Backend != BackendIOUring ||
		stats.ReadBackend != BackendIOUring ||
		!stats.DirectReads || !stats.DirectWrites {
		t.Fatalf("direct io_uring stats = %+v", stats)
	}
	// Seed incompressible inline payloads exceeding a single 64 KiB leaf
	// (and DirectPrimaryLeafMaxBytes) so the store promotes to a multi-leaf
	// PagePrimaryCatalog and reopened PrefetchKeys / RangeRawBuffer actually
	// read multiple uncached leaves through direct io_uring rather than hitting
	// a single cached direct leaf.
	const totalRows = 192
	var lastValue string
	var pad [440]byte
	for row := range totalRows {
		x := uint64(row)*2654435761 + 17
		for j := range pad {
			x = x*6364136223846793005 + 1442695040888963407
			pad[j] = '!' + byte((x>>56)%90)
			if pad[j] == '"' || pad[j] == '\\' {
				pad[j] = 'a'
			}
		}
		key := fmt.Sprintf("ring:%03d", row)
		value := fmt.Appendf(nil, `{"p":"%s","v":%d}`, pad[:], row)
		if row == totalRows-1 {
			lastValue = string(value)
		}
		if _, err := collection.Put([]byte(key), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := collection.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
		t.Fatalf("direct io_uring seed stayed on %v, want PagePrimaryCatalog", got)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if errors.Is(err, ErrStoreDirectIOUnsupported) ||
		errors.Is(err, storeio.ErrUnavailable) ||
		errors.Is(err, storeio.ErrUnsupported) {
		t.Skipf("test host cannot reopen direct io_uring I/O: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	keys := make([][]byte, 16)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "ring:%03d", i*(totalRows/len(keys)))
	}
	if queued, err := reopened.PrefetchKeys(keys); err != nil || queued < 2 {
		t.Fatalf("direct io_uring prefetch = (%d,%v), want >= 2 leaves", queued, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for reopened.Stats().AsyncReadBatches == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	lastKey := fmt.Appendf(nil, "ring:%03d", totalRows-1)
	if got, ok, err := reopened.AppendRaw(nil, lastKey); err != nil || !ok || string(got) != lastValue {
		t.Fatalf("direct io_uring read = (%q,%v,%v)", got, ok, err)
	}
	snapshot, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	if _, err := snapshot.RangeRawBuffer(nil, func(_, _ []byte) error {
		rows++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Close(); err != nil {
		t.Fatal(err)
	}
	stats := reopened.Stats()
	// The primary graph's cursor reads leaves one at a time, so async batches
	// of one are the expected shape; what this test proves is that the reads
	// went through the direct io_uring path at all.
	if rows != totalRows || stats.AsyncReadBatches == 0 ||
		stats.ReadBackend != BackendIOUring {
		t.Fatalf("direct io_uring batch read = rows %d stats %+v", rows, stats)
	}
}

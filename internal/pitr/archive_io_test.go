package pitr

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

type countingObjectStore struct {
	inner            *MemoryStore
	mu               sync.Mutex
	getKeys          []string
	headKeys         []string
	putKeys          []string
	putPrehashedKeys []string
}

func newCountingObjectStore() *countingObjectStore {
	return &countingObjectStore{inner: NewMemoryStore()}
}

func (c *countingObjectStore) resetCounts() {
	c.mu.Lock()
	c.getKeys = nil
	c.headKeys = nil
	c.putKeys = nil
	c.putPrehashedKeys = nil
	c.mu.Unlock()
}

func (c *countingObjectStore) Put(ctx context.Context, key string, data []byte) error {
	c.mu.Lock()
	c.putKeys = append(c.putKeys, key)
	c.mu.Unlock()
	return c.inner.Put(ctx, key, data)
}

func (c *countingObjectStore) PutWithSHA256(ctx context.Context, key string, data []byte, digest string) error {
	c.mu.Lock()
	c.putPrehashedKeys = append(c.putPrehashedKeys, key)
	c.mu.Unlock()
	return c.inner.PutWithSHA256(ctx, key, data, digest)
}

func (c *countingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	c.getKeys = append(c.getKeys, key)
	c.mu.Unlock()
	return c.inner.Get(ctx, key)
}

func (c *countingObjectStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	c.mu.Lock()
	c.headKeys = append(c.headKeys, key)
	c.mu.Unlock()
	return c.inner.Head(ctx, key)
}

func (c *countingObjectStore) Delete(ctx context.Context, key string) error {
	return c.inner.Delete(ctx, key)
}

func (c *countingObjectStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	return c.inner.List(ctx, prefix)
}

func TestParseWALSegmentObjectKey(t *testing.T) {
	key := walSegmentObjectKey(10, 25, 3)
	f, l, id, ok := parseWALSegmentObjectKey(key)
	if !ok || f != 10 || l != 25 || id != 3 {
		t.Fatalf("parseWALSegmentObjectKey(%q) = (%d, %d, %d, %v)", key, f, l, id, ok)
	}

	invalid := []string{
		"",
		"backups/00000000000000000001-b1.json",
		"wal/00000000000000000000-00000000000000000005-00000000000000000001.wal", // FirstLSN == 0
		"wal/00000000000000000010-00000000000000000005-00000000000000000001.wal", // LastLSN < FirstLSN
		"wal/1-2.wal",
		"wal/1-2-3.wal", // unpadded non-canonical key
		"wal/1-2-3-4.wal",
		"wal/1-2-3.tmp",
		"wal/abc-2-3.wal",
		"wal/999999999999999999999999-2-3.wal", // uint64 overflow
	}
	for _, bad := range invalid {
		if f, l, id, ok := parseWALSegmentObjectKey(bad); ok {
			t.Errorf("parseWALSegmentObjectKey(%q) unexpectedly succeeded: (%d,%d,%d)", bad, f, l, id)
		}
	}
}

func TestPITRZeroUnnecessaryDownloadsAndPrehashedPut(t *testing.T) {
	ctx := context.Background()
	store := newCountingObjectStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	// 1. ArchiveBaseBackup uses PutWithSHA256 for artifact blobs.
	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 4, 400, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\n")},
	}); err != nil {
		t.Fatal(err)
	}
	if len(store.putPrehashedKeys) != 1 || !strings.HasPrefix(store.putPrehashedKeys[0], prefixBlobs) {
		t.Fatalf("expected 1 prehashed blob PUT, got %v", store.putPrehashedKeys)
	}

	// 2. Archive 3 WAL segments: [1..2], [3..4], [5..6] — ZERO Get calls on wal/!
	store.resetCounts()
	var prevSHA [32]byte
	var seg3Raw []byte
	for seg := uint64(1); seg <= 3; seg++ {
		first := (seg-1)*2 + 1
		raw, sum := buildSegment(t, seg, prevSHA, CompressionLZ4, []WALRecord{
			{LSN: first, TimestampUnixNano: int64(first) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first)), Value: []byte(fmt.Sprintf("v%d-repeated-repeated", first))},
			{LSN: first + 1, TimestampUnixNano: int64(first+1) * 100, Kind: RecordPut, Key: []byte(fmt.Sprintf("k%d", first+1)), Value: []byte(fmt.Sprintf("v%d-repeated-repeated", first+1))},
		})
		if seg == 3 {
			seg3Raw = raw
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatalf("ArchiveWALSegment %d: %v", seg, err)
		}
		prevSHA = sum
	}
	if len(store.getKeys) != 0 {
		t.Fatalf("expected 0 Get calls during normal WAL archiving, got %v", store.getKeys)
	}
	if len(store.putPrehashedKeys) != 3 {
		t.Fatalf("expected 3 prehashed WAL segment PUTs, got %v", store.putPrehashedKeys)
	}

	// Idempotent retry of seg3 must ALSO do 0 Get calls!
	store.resetCounts()
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg3Raw); err != nil {
		t.Fatalf("idempotent retry seg3: %v", err)
	}
	if len(store.getKeys) != 0 {
		t.Fatalf("expected 0 Get calls on idempotent WAL retry, got %v", store.getKeys)
	}

	// 3. Replayer.Recover to TargetLatest() with BaseLSN=4 must skip seg1 [1..2] and seg2 [3..4]
	//    with ZERO Get calls for those segments, downloading ONLY seg3 [5..6]!
	store.resetCounts()
	res, kv, _, err := recoverKVState(t, replayer, TargetLatest())
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if res.RecoveredLSN != 6 || res.SegmentsReplayed != 1 || res.RecordsReplayed != 2 || kv["k5"] != "v5-repeated-repeated" {
		t.Fatalf("unexpected recovery result: res=%+v kv=%+v", res, kv)
	}
	var walGets []string
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			walGets = append(walGets, k)
		}
	}
	wantWALKey := walSegmentObjectKey(5, 6, 3)
	if len(walGets) != 1 || walGets[0] != wantWALKey {
		t.Fatalf("expected Replayer.Recover to Get only %q, got %v", wantWALKey, walGets)
	}

	// 4. TargetLSN(99) out-of-range check must fail with ZERO wal/ Get calls (parsed from key!).
	store.resetCounts()
	if _, _, _, err := recoverKVState(t, replayer, TargetLSN(99)); !errors.Is(err, ErrTargetOutOfRange) {
		t.Fatalf("TargetLSN(99): got %v, want ErrTargetOutOfRange", err)
	}
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			t.Fatalf("unexpected wal Get during out-of-range TargetLSN check: %q", k)
		}
	}

	// 5. PruneBefore(4) must delete seg1 and seg2 with ZERO wal/ Get calls!
	store.resetCounts()
	pruned, err := PruneBefore(ctx, store, 4)
	if err != nil {
		t.Fatalf("PruneBefore: %v", err)
	}
	if pruned.DeletedSegments != 2 {
		t.Fatalf("expected 2 deleted segments, got %+v", pruned)
	}
	for _, k := range store.getKeys {
		if strings.HasPrefix(k, prefixWAL) {
			t.Fatalf("unexpected wal Get during PruneBefore: %q", k)
		}
	}
}

func TestRecoverKeyMetadataMismatchFailsClosed(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)
	replayer := NewReplayer(store)

	if _, err := archiver.ArchiveBaseBackup(ctx, "b1", 1, 100, []ArtifactInput{
		{Path: "state.kv", Data: []byte("a=1\n")},
	}); err != nil {
		t.Fatal(err)
	}
	// Put a valid segment for LSN [2..2] under a misleading key claiming [2..3].
	seg, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("b"), Value: []byte("2")},
	})
	if err := store.Put(ctx, walSegmentObjectKey(2, 3, 1), seg); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := recoverKVState(t, replayer, TargetLatest()); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("key/header metadata mismatch: got %v, want ErrCorrupted", err)
	}
}

type blockingPutStore struct {
	*MemoryStore
	putEntered chan struct{}
	putRelease chan struct{}
	blockOnce  sync.Once
}

func (b *blockingPutStore) Put(ctx context.Context, key string, data []byte) error {
	return b.PutWithSHA256(ctx, key, data, "")
}

func (b *blockingPutStore) PutWithSHA256(ctx context.Context, key string, data []byte, digest string) error {
	if strings.HasPrefix(key, prefixWAL) {
		b.blockOnce.Do(func() {
			close(b.putEntered)
			<-b.putRelease
		})
	}
	return b.MemoryStore.PutWithSHA256(ctx, key, data, digest)
}

func TestArchiveWALSegmentConcurrentSameFirstLSNAndNonBlockingMu(t *testing.T) {
	ctx := context.Background()

	// Subtest 1: While Put is blocked in-flight, NextChainState must not block on a.mu,
	// and a concurrent conflicting segment with overlapping LSN range [3..5] must fail
	// with ErrLSNGap instead of corrupting wal/ with overlapping segments.
	t.Run("OverlappingRangeAndNonBlockingNextChainState", func(t *testing.T) {
		store := &blockingPutStore{
			MemoryStore: NewMemoryStore(),
			putEntered:  make(chan struct{}),
			putRelease:  make(chan struct{}),
		}
		archiver := NewArchiver(store)

		// Archive genesis segment [1..2] first (unblocked by releasing immediately after).
		seg1, sha1 := buildSegment(t, 1, [32]byte{}, DefaultCompression, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("v2")},
		})
		// Reset blockOnce after seg1 so seg2a triggers the block.
		if err := store.MemoryStore.Put(ctx, walSegmentObjectKey(1, 2, 1), seg1); err != nil {
			t.Fatal(err)
		}

		seg2a, _ := buildSegment(t, 2, sha1, DefaultCompression, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3a")},
			{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("k4"), Value: []byte("v4a")},
		})
		seg2b, _ := buildSegment(t, 2, sha1, DefaultCompression, []WALRecord{
			{LSN: 3, TimestampUnixNano: 300, Kind: RecordPut, Key: []byte("k3"), Value: []byte("v3b")},
			{LSN: 4, TimestampUnixNano: 400, Kind: RecordPut, Key: []byte("k4"), Value: []byte("v4b")},
			{LSN: 5, TimestampUnixNano: 500, Kind: RecordPut, Key: []byte("k5"), Value: []byte("v5b")},
		})

		errChA := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, seg2a)
			errChA <- err
		}()

		// Wait until seg2a is inside Put (network I/O).
		<-store.putEntered

		// NextChainState must NOT block while ArchiveWALSegment is doing Put I/O.
		nextID, nextLSN, _, err := archiver.NextChainState(ctx)
		if err != nil {
			t.Fatalf("NextChainState while Put blocked: %v", err)
		}
		if nextID != 2 || nextLSN != 3 {
			t.Fatalf("unexpected NextChainState: id=%d lsn=%d", nextID, nextLSN)
		}

		// Launch conflicting overlapping segment [3..5] concurrently.
		errChB := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, seg2b)
			errChB <- err
		}()

		// Release seg2a's Put.
		close(store.putRelease)

		if err := <-errChA; err != nil {
			t.Fatalf("seg2a failed: %v", err)
		}
		if err := <-errChB; !errors.Is(err, ErrLSNGap) {
			t.Fatalf("conflicting overlapping seg2b: got %v, want ErrLSNGap", err)
		}

		objs, err := store.List(ctx, prefixWAL)
		if err != nil {
			t.Fatal(err)
		}
		if len(objs) != 2 {
			t.Fatalf("expected exactly 2 WAL segments in store (no overlap), got %d: %+v", len(objs), objs)
		}
	})

	// Subtest 2: Concurrent conflicting segments with identical key [1..2] must yield
	// 1 success and 1 ErrConflict (never silently overwriting).
	t.Run("ConflictingSameKey", func(t *testing.T) {
		store := &blockingPutStore{
			MemoryStore: NewMemoryStore(),
			putEntered:  make(chan struct{}),
			putRelease:  make(chan struct{}),
		}
		archiver := NewArchiver(store)

		segA, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("aaaa")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("bbbb")},
		})
		segB, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
			{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("xxxx")},
			{LSN: 2, TimestampUnixNano: 200, Kind: RecordPut, Key: []byte("k2"), Value: []byte("yyyy")},
		})

		errChA := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, segA)
			errChA <- err
		}()
		<-store.putEntered

		errChB := make(chan error, 1)
		go func() {
			_, _, err := archiver.ArchiveWALSegment(ctx, segB)
			errChB <- err
		}()

		close(store.putRelease)

		if err := <-errChA; err != nil {
			t.Fatalf("segA failed: %v", err)
		}
		if err := <-errChB; !errors.Is(err, ErrConflict) {
			t.Fatalf("conflicting same-key segB: got %v, want ErrConflict", err)
		}
	})
}

func TestArchiveWALSegmentRetryDetectsCorruptedETag(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	archiver := NewArchiver(store)

	seg1, _ := buildSegment(t, 1, [32]byte{}, CompressionNone, []WALRecord{
		{LSN: 1, TimestampUnixNano: 100, Kind: RecordPut, Key: []byte("k1"), Value: []byte("v1")},
	})
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); err != nil {
		t.Fatal(err)
	}

	// Corrupt stored object with same length (produces a different valid SHA-256 ETag).
	corrupted := append([]byte(nil), seg1...)
	corrupted[len(corrupted)-1] ^= 0xFF
	if err := store.Put(ctx, walSegmentObjectKey(1, 1, 1), corrupted); err != nil {
		t.Fatal(err)
	}

	// Retrying seg1 on the same Archiver must fail closed with ErrConflict, not trust stale hasLast.
	if _, _, err := archiver.ArchiveWALSegment(ctx, seg1); !errors.Is(err, ErrConflict) {
		t.Fatalf("retry against corrupted same-size ETag: got %v, want ErrConflict", err)
	}
}

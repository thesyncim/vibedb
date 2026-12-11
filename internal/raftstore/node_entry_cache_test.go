package raftstore

import (
	"bytes"
	"errors"
	"math"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestNodeEntryCacheReadsDuringUnrelatedSyncAndOwnsPayload(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}
	entry := typedEntry(2, 2, pb.EntryNormal, "original")
	if err := view.Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: []*pb.Entry{entry}, HardState: hard(2, 2), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	entry.Data[0] = 'X'
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	store.SetDataSyncForTesting(func(file *os.File) error { close(entered); <-release; return file.Sync() })
	done := make(chan error, 1)
	go func() {
		done <- store.Group(2).Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, "other")}, HardState: hard(2, 2), MustSync: true})
	}()
	<-entered
	read := make(chan error, 1)
	go func() {
		entries, err := view.Entries(2, 3, math.MaxUint64)
		if err == nil && (len(entries) != 1 || string(entries[0].Data) != "original") {
			err = errors.New("cached payload was not detached from persisted input")
		}
		if err == nil {
			entries[0].Data[0] = 'Y'
			*entries[0].Term = 99
		}
		again, nextErr := view.Entries(2, 3, math.MaxUint64)
		if nextErr != nil {
			err = nextErr
		} else if len(again) != 1 || string(again[0].Data) != "original" || again[0].GetTerm() != 2 {
			err = errors.New("caller mutation changed the cache")
		}
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(time.Second):
		t.Error("committed entry retrieval blocked behind unrelated sync")
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.SetDataSyncForTesting(func(file *os.File) error { return file.Sync() })
}

func TestNodeEntryCacheDoesNotPublishStagedReplacementBeforeSync(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}
	if err := view.Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, "old")}, HardState: hard(2, 1), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	injected := errors.New("uncertain replacement sync")
	store.SetDataSyncForTesting(func(*os.File) error { close(entered); <-release; return injected })
	done := make(chan error, 1)
	go func() {
		done <- view.Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 2, Entries: []*pb.Entry{typedEntry(2, 3, pb.EntryNormal, "new")}, HardState: hard(3, 1), MustSync: true})
	}()
	<-entered
	entries, found, err := view.cachedEntries(2, 3, math.MaxUint64)
	if err != nil || !found || len(entries) != 1 || string(entries[0].Data) != "old" || entries[0].GetTerm() != 2 {
		t.Errorf("staged replacement became visible: found=%v err=%v", found, err)
	}
	unblock()
	if err := <-done; !errors.Is(err, ErrPersistenceUnknown) {
		t.Fatal(err)
	}
	if _, err := view.Entries(2, 3, math.MaxUint64); !errors.Is(err, ErrPersistenceUnknown) {
		t.Fatal(err)
	}
}

func TestNodeEntryCacheBoundsEvictionLargeEntriesAndReadLimit(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}
	entries := []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, "small"), typedEntry(3, 2, pb.EntryNormal, ""), typedEntry(4, 2, pb.EntryNormal, string(bytes.Repeat([]byte{'z'}, nodeEntryCacheMaxPayloadBytes+1)))}
	if err := view.Persist(raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: entries, HardState: hard(2, 4), MustSync: true}); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []uint64{0, uint64(proto.Size(entries[0])), math.MaxUint64} {
		got, err := view.Entries(2, 4, limit)
		want := 2
		if limit != math.MaxUint64 {
			want = 1
		}
		if err != nil || len(got) != want || !proto.Equal(got[0], entries[0]) {
			t.Fatalf("limit=%d entries=%d err=%v", limit, len(got), err)
		}
	}
	if _, found, err := view.cachedEntries(4, 5, math.MaxUint64); err != nil || found {
		t.Fatal("oversized payload entered the cache")
	}
	if got, err := view.Entries(2, 5, math.MaxUint64); err != nil || len(got) != 3 || !proto.Equal(got[2], entries[2]) {
		t.Fatalf("large-entry fallback: %v", err)
	}
	if got, err := view.Entries(3, 3, 0); err != nil || len(got) != 0 {
		t.Fatalf("empty range: %v", err)
	}
	if _, err := view.Entries(1, 2, 0); !errors.Is(err, raft.ErrCompacted) {
		t.Fatal(err)
	}
	if _, err := view.Entries(4, 6, 0); !errors.Is(err, raft.ErrUnavailable) {
		t.Fatal(err)
	}
	// Force a full physical-arena eviction (> 8 MiB written) without publishing
	// any new group references. A stale per-group reference must become a
	// storage miss.
	evictChunk := bytes.Repeat([]byte{'e'}, nodeEntryCacheMaxPayloadBytes)
	store.coordinateMu.Lock()
	for written := 0; written <= nodeEntryCacheArenaBytes; written += len(evictChunk) {
		var staged nodeTermCoordinate
		store.cacheEntryPayloadLocked(&staged, evictChunk)
	}
	store.coordinateMu.Unlock()
	if len(store.entryCacheArena) != nodeEntryCacheArenaBytes {
		t.Fatal("payload arena grew")
	}
	if _, found, err := view.cachedEntries(2, 3, math.MaxUint64); err != nil || found {
		t.Fatal("evicted slot remained addressable")
	}
	if got, err := view.Entries(2, 3, math.MaxUint64); err != nil || len(got) != 1 || !proto.Equal(got[0], entries[0]) {
		t.Fatalf("eviction fallback: %v", err)
	}
}

func TestNodeEntryCacheWireSizeMatchesProtobuf(t *testing.T) {
	for _, index := range []uint64{0, 1, 127, 128, 16383, 16384, 2097151, 2097152, math.MaxUint32, math.MaxUint64} {
		for _, kind := range []pb.EntryType{pb.EntryNormal, pb.EntryConfChange, pb.EntryConfChangeV2} {
			for _, length := range []int{0, 1, 127, 128, 4096, 16384, nodeEntryCacheMaxPayloadBytes, nodeEntryCacheMaxPayloadBytes + 1} {
				term := index
				entry := &pb.Entry{Index: &index, Term: &term, Type: &kind}
				if length != 0 {
					entry.Data = make([]byte, length)
				}
				want := uint64(proto.Size(entry))
				if got := entryWireBytes(kind, term, index, length); got != want {
					t.Fatalf("entryWireBytes index=%d kind=%v len=%d size=%d want=%d", index, kind, length, got, want)
				}
				cached := nodeTermCoordinate{index: index, term: term, kind: kind, payloadBytes: uint32(length)}
				if got := cachedEntryWireBytes(cached); got != want {
					t.Fatalf("cachedEntryWireBytes index=%d kind=%v len=%d size=%d want=%d", index, kind, length, got, want)
				}
			}
		}
	}
}

func TestNodeEntryCacheWarmPersistenceDoesNotAllocate(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}
	index, term, commit := uint64(1), uint64(2), uint64(1)
	kind := pb.EntryNormal
	entry := &pb.Entry{Index: &index, Term: &term, Type: &kind, Data: []byte("value")}
	batch := raftmodel.PersistBatch{NodeIncarnation: 1, Entries: []*pb.Entry{entry}, HardState: &pb.HardState{Term: &term, Commit: &commit}, MustSync: true}
	if allocations := testing.AllocsPerRun(10, func() {
		index++
		commit = index
		batch.ReadyID++
		if err := view.Persist(batch); err != nil {
			panic(err)
		}
	}); allocations != 0 {
		t.Fatalf("warm persistence allocations=%v", allocations)
	}
	if got, found, err := view.cachedEntries(index, index+1, math.MaxUint64); err != nil || !found || len(got) != 1 || string(got[0].Data) != "value" {
		t.Fatalf("warm cache found=%v err=%v", found, err)
	}
}

func TestNodeEntryCachePublishesSeriesAndSharedExtentPayloads(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	for _, group := range []uint64{1, 2} {
		if _, err := store.Group(group).FirstIndex(); err != nil {
			t.Fatal(err)
		}
	}
	a, b := string(bytes.Repeat([]byte{'a'}, 2048)), string(bytes.Repeat([]byte{'b'}, 4096))
	if err := store.PersistWave([]NodeReady{
		{GroupID: 1, Batch: raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, a)}, HardState: hard(2, 2), MustSync: true}},
		{GroupID: 2, Batch: raftmodel.PersistBatch{NodeIncarnation: 1, ReadyID: 1, Entries: []*pb.Entry{typedEntry(2, 2, pb.EntryNormal, b)}, HardState: hard(2, 2), MustSync: true}},
	}); err != nil {
		t.Fatal(err)
	}
	for group, want := range map[uint64]string{1: a, 2: b} {
		got, found, err := store.Group(group).cachedEntries(2, 3, math.MaxUint64)
		if err != nil || !found || len(got) != 1 || string(got[0].Data) != want {
			t.Fatalf("group=%d found=%v err=%v", group, found, err)
		}
	}
	if err := store.PersistReadySeries(1, []raftmodel.PersistBatch{
		{NodeIncarnation: 1, ReadyID: 2, Entries: []*pb.Entry{typedEntry(3, 2, pb.EntryNormal, "series-a")}, HardState: hard(2, 3), MustSync: true},
		{NodeIncarnation: 1, ReadyID: 3, Entries: []*pb.Entry{typedEntry(4, 2, pb.EntryNormal, "series-b")}, HardState: hard(2, 4), MustSync: true},
	}); err != nil {
		t.Fatal(err)
	}
	got, found, err := store.Group(1).cachedEntries(3, 5, math.MaxUint64)
	if err != nil || !found || len(got) != 2 || string(got[0].Data) != "series-a" || string(got[1].Data) != "series-b" {
		t.Fatalf("series found=%v err=%v", found, err)
	}
}

func TestNodeEntryCacheRingLargeEntriesWrapAroundAndDensity(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	view := store.Group(1)
	if _, err := view.FirstIndex(); err != nil {
		t.Fatal(err)
	}

	// 1. Entries > 4 KiB up to 64 KiB must be cached; > 64 KiB falls back cleanly.
	sizes := []int{4097, 8 << 10, 32 << 10, nodeEntryCacheMaxPayloadBytes, nodeEntryCacheMaxPayloadBytes + 1}
	entries := make([]*pb.Entry, len(sizes))
	for i, sz := range sizes {
		buf := make([]byte, sz)
		for j := range buf {
			buf[j] = byte((i*37 + j) & 0xff)
		}
		entries[i] = typedEntry(uint64(i+2), 2, pb.EntryNormal, string(buf))
	}
	if err := view.Persist(raftmodel.PersistBatch{
		NodeIncarnation: 1,
		ReadyID:         1,
		Entries:         entries,
		HardState:       hard(2, uint64(len(sizes)+1)),
		MustSync:        true,
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(sizes)-1; i++ {
		idx := uint64(i + 2)
		got, found, err := view.cachedEntries(idx, idx+1, math.MaxUint64)
		if err != nil || !found || len(got) != 1 || !bytes.Equal(got[0].Data, entries[i].Data) {
			t.Fatalf("size=%d cached hit failed: found=%v err=%v", sizes[i], found, err)
		}
	}
	if _, found, err := view.cachedEntries(uint64(len(sizes)+1), uint64(len(sizes)+2), math.MaxUint64); err != nil || found {
		t.Fatalf("entry > 64KiB unexpectedly cached: found=%v err=%v", found, err)
	}
	if got, err := view.Entries(uint64(len(sizes)+1), uint64(len(sizes)+2), math.MaxUint64); err != nil || len(got) != 1 || !bytes.Equal(got[0].Data, entries[len(entries)-1].Data) {
		t.Fatalf("entry > 64KiB cold fallback failed: err=%v", err)
	}

	// 2. Small-entry density: pack 40,000 x 128-byte entries (~5 MiB) into the
	// 8 MiB ring (nearly 20x the old 2,048 fixed-slot limit) and verify every
	// single entry remains valid and byte-exact simultaneously.
	const smallCount = 40000
	const smallBytes = 128
	coords := make([]nodeTermCoordinate, smallCount)
	payload := make([]byte, smallBytes)
	store.coordinateMu.Lock()
	store.entryCacheWriteCursor = 0
	for i := 0; i < smallCount; i++ {
		payload[0] = byte(i)
		payload[1] = byte(i >> 8)
		payload[smallBytes-1] = byte(i ^ 0x5a)
		coords[i] = nodeTermCoordinate{index: uint64(i + 1), term: 2, kind: pb.EntryNormal}
		store.cacheEntryPayloadLocked(&coords[i], payload)
	}
	if len(store.entryCacheArena) != nodeEntryCacheArenaBytes {
		store.coordinateMu.Unlock()
		t.Fatalf("arena grew to %d", len(store.entryCacheArena))
	}
	arenaLen := uint64(len(store.entryCacheArena))
	for i := 0; i < smallCount; i++ {
		if !store.cachedEntryValidLocked(coords[i]) {
			store.coordinateMu.Unlock()
			t.Fatalf("small entry %d prematurely evicted", i)
		}
		off := (coords[i].payloadGeneration - 1) % arenaLen
		got := store.entryCacheArena[off : off+smallBytes]
		if got[0] != byte(i) || got[1] != byte(i>>8) || got[smallBytes-1] != byte(i^0x5a) {
			store.coordinateMu.Unlock()
			t.Fatalf("small entry %d corrupted in ring", i)
		}
	}

	// 3. Exact wrap-around and tail-skip boundary invalidation across multiple generations.
	store.entryCacheWriteCursor = 0
	var first, second nodeTermCoordinate
	store.cacheEntryPayloadLocked(&first, bytes.Repeat([]byte{'A'}, 100))
	store.cacheEntryPayloadLocked(&second, bytes.Repeat([]byte{'B'}, 100))
	// Advance to 50 bytes before the end of the 8 MiB arena.
	filler := bytes.Repeat([]byte{'F'}, nodeEntryCacheMaxPayloadBytes)
	for store.entryCacheWriteCursor+uint64(len(filler)) <= arenaLen-50 {
		var tmp nodeTermCoordinate
		store.cacheEntryPayloadLocked(&tmp, filler)
	}
	rem := int(arenaLen - 50 - store.entryCacheWriteCursor)
	if rem > 0 {
		var tmp nodeTermCoordinate
		store.cacheEntryPayloadLocked(&tmp, bytes.Repeat([]byte{'R'}, rem))
	}
	if !store.cachedEntryValidLocked(first) || !store.cachedEntryValidLocked(second) {
		store.coordinateMu.Unlock()
		t.Fatal("entries invalidated before wrap overwrite")
	}
	// Writing a 100-byte entry when 50 bytes remain must tail-skip to offset 0,
	// overwriting [0,100) (first) while leaving [100,200) (second) intact!
	var wrapped nodeTermCoordinate
	store.cacheEntryPayloadLocked(&wrapped, bytes.Repeat([]byte{'W'}, 100))
	if store.cachedEntryValidLocked(first) {
		store.coordinateMu.Unlock()
		t.Fatal("overwritten first entry remained valid after tail-skip wrap")
	}
	if !store.cachedEntryValidLocked(second) {
		store.coordinateMu.Unlock()
		t.Fatal("untouched second entry was erroneously invalidated")
	}
	if !store.cachedEntryValidLocked(wrapped) {
		store.coordinateMu.Unlock()
		t.Fatal("newly wrapped entry not valid")
	}
	offSecond := (second.payloadGeneration - 1) % arenaLen
	if !bytes.Equal(store.entryCacheArena[offSecond:offSecond+100], bytes.Repeat([]byte{'B'}, 100)) {
		store.coordinateMu.Unlock()
		t.Fatal("second entry bytes corrupted across wrap")
	}
	offWrapped := (wrapped.payloadGeneration - 1) % arenaLen
	if offWrapped != 0 || !bytes.Equal(store.entryCacheArena[offWrapped:offWrapped+100], bytes.Repeat([]byte{'W'}, 100)) {
		store.coordinateMu.Unlock()
		t.Fatalf("wrapped entry offset=%d bytes corrupted", offWrapped)
	}
	// One more byte overwrites byte 100 (start of second), invalidating second.
	var oneByte nodeTermCoordinate
	store.cacheEntryPayloadLocked(&oneByte, []byte{'Z'})
	if store.cachedEntryValidLocked(second) {
		store.coordinateMu.Unlock()
		t.Fatal("second entry remained valid after byte 100 was overwritten")
	}
	store.coordinateMu.Unlock()
}

func TestNodeEntryCacheRingConcurrentPersistAndRead(t *testing.T) {
	store, _, _ := coordinateFixture(t)
	store.SetDataSyncForTesting(func(*os.File) error { return nil })
	for _, g := range []uint64{1, 2} {
		if _, err := store.Group(g).FirstIndex(); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			view := store.Group(uint64(1 + id%2))
			for {
				select {
				case <-stop:
					return
				default:
				}
				first, err := view.FirstIndex()
				if err != nil {
					errCh <- err
					return
				}
				last, err := view.LastIndex()
				if err != nil {
					errCh <- err
					return
				}
				if last < first {
					continue
				}
				lo := first
				if last-first > 32 {
					lo = last - 32
				}
				got, err := view.Entries(lo, last+1, math.MaxUint64)
				if err != nil {
					errCh <- err
					return
				}
				for _, e := range got {
					if len(e.Data) == 0 || e.Data[0] != byte(e.GetIndex()) {
						errCh <- errors.New("concurrent ring read payload mismatch")
						return
					}
				}
			}
		}(r)
	}

	// Write enough 32 KiB entries across 2 groups to wrap the 8 MiB ring cleanly.
	payload := make([]byte, 32<<10)
	for step := uint64(1); step <= 140; step++ {
		idx := step + 1
		payload[0] = byte(idx)
		if err := store.PersistWave([]NodeReady{
			{GroupID: 1, Batch: raftmodel.PersistBatch{
				NodeIncarnation: 1, ReadyID: step, MustSync: true,
				Entries:   []*pb.Entry{typedEntry(idx, 2, pb.EntryNormal, string(payload))},
				HardState: hard(2, idx),
			}},
			{GroupID: 2, Batch: raftmodel.PersistBatch{
				NodeIncarnation: 1, ReadyID: step, MustSync: true,
				Entries:   []*pb.Entry{typedEntry(idx, 2, pb.EntryNormal, string(payload))},
				HardState: hard(2, idx),
			}},
		}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("PersistWave step=%d: %v", step, err)
		}
	}
	close(stop)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

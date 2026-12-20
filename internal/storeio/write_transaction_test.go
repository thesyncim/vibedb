package storeio

import (
	"errors"
	"os"
	"slices"
	"testing"
)

func TestWriteTransactionDurablyReservesUnrootedGenerationNamespace(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "unrooted-reservation-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	pageSize := uint32(os.Getpagesize())
	c, err := NewCommitter(f, DeviceOptions{Backend: BackendPortable, BufferCount: 4, BufferSize: int(pageSize)}, CommitterOptions{QueueSlots: 2, MaxPagesPerBatch: 1})
	if err != nil {
		t.Fatal(err)
	}
	cache, err := NewPageCache(f, PageCacheOptions{PageSize: int(pageSize), ResidentBytes: int64(2 * pageSize), StoreID: testStoreID, ReadConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	base := testMutableStoreDataStart(pageSize)
	tx, err := BeginWriteTransaction(c, cache, 1, WriteTransactionOptions{StoreID: testStoreID, Generation: 1, PageSize: pageSize, FileEnd: base, NextLogicalID: 7})
	if err != nil {
		t.Fatal(err)
	}
	r, err := tx.ReserveUnrootedGeneration(uint64(8*pageSize), 19)
	if err != nil {
		t.Fatal(err)
	}
	if r.Offset != base || r.Length != uint64(8*pageSize) || r.FirstLogicalID != 7 || tx.NextLogicalID() != 26 {
		t.Fatalf("reservation = %+v next=%d", r, tx.NextLogicalID())
	}
	state := StateRoot{StoreID: testStoreID, Generation: 1, PageSize: pageSize, MaxPageSize: 64 << 10, NextLogicalID: tx.NextLogicalID()}
	if err = tx.PublishInline(state, InlineFreeDelta{}); err != nil {
		t.Fatal(err)
	}
	if err = c.Wait(1); err != nil {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	first, second := make([]byte, pageSize), make([]byte, pageSize)
	_, _ = f.ReadAt(first, 0)
	_, _ = f.ReadAt(second, int64(pageSize))
	root, _, err := SelectInlineSuperblock(first, second)
	if err != nil || root.FileEnd != r.Offset+r.Length || root.State.NextLogicalID != 26 {
		t.Fatalf("durable reservation root = %+v,%v", root, err)
	}
	if err = cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteTransactionPublishesRecoverableStateAndDirtyPage(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "write-transaction-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	committer, err := NewCommitter(file, DeviceOptions{
		Backend: BackendPortable, BufferCount: 8, BufferSize: os.Getpagesize(),
	}, CommitterOptions{QueueSlots: 4, MaxPagesPerBatch: 4, GroupLimit: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer committer.Close()
	cache, err := NewPageCache(file, PageCacheOptions{
		PageSize: int(testSuperblockPageSize), ResidentBytes: int64(4 * testSuperblockPageSize),
		StoreID: testStoreID, ReadConcurrency: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()

	tx, err := BeginWriteTransaction(committer, cache, 4, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 1, PageSize: testSuperblockPageSize,
		FileEnd: testMutableStoreDataStart(testSuperblockPageSize), NextLogicalID: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	dirty, err := tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	dirtyPayload, err := InitPage(dirty.Bytes(), PageHeader{
		StoreID: testStoreID, Generation: 1, LogicalID: dirty.Ref().LogicalID,
		PageSize: testSuperblockPageSize, PayloadLength: 1, Kind: PageIndexPosting,
	})
	if err != nil {
		t.Fatal(err)
	}
	dirtyPayload[0] = 0x5a
	if _, err := SealPage(dirty.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := dirty.Stage(); err != nil {
		t.Fatal(err)
	}
	write := tx.batch.pages[0]
	staged, err := tx.batch.PageBuffer(0)
	if err != nil || !write.frameNative() ||
		len(staged) < int(dirty.Ref().Length) ||
		&staged[0] != &dirty.Bytes()[0] {
		t.Fatal("dirty page was not staged in its page-cache frame")
	}
	lease, err := cache.Acquire(dirty.Ref())
	if err != nil {
		t.Fatal(err)
	}
	_, payload, err := OpenPage(lease.Page())
	if err != nil || len(payload) != 1 || payload[0] != 0x5a {
		t.Fatalf("dirty page readback = (%x,%v)", payload, err)
	}
	lease.Release()

	wantState := StateRoot{
		StoreID: testStoreID, Generation: 1, PageSize: testSuperblockPageSize,
		MaxPageSize: 64 << 10, NextLogicalID: tx.NextLogicalID(),
	}
	if err := tx.PublishInline(wantState, InlineFreeDelta{}); err != nil {
		t.Fatal(err)
	}
	if stats := cache.Stats(); stats.DirtyBytes != uint64(testSuperblockPageSize) {
		t.Fatalf("dirty cache before wait = %+v", stats)
	}
	if err := committer.Wait(1); err != nil {
		t.Fatal(err)
	}
	cache.MarkDurable(committer.DurableGeneration())
	if stats := cache.Stats(); stats.DirtyBytes != 0 {
		t.Fatalf("dirty cache after wait = %+v", stats)
	}
	scratch := make([]byte, testSuperblockPageSize)
	root, gotState, slot, err := RecoverInlineStateRoot(file, testSuperblockPageSize, scratch)
	if err != nil || slot != 0 || gotState != wantState || root.Generation != 1 || root.FileEnd != tx.FileEnd() {
		t.Fatalf("RecoverStateRoot = (%+v,%+v,%d,%v)", root, gotState, slot, err)
	}
}

func TestWriteTransactionValidationAndAbort(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 4, 2)
	defer committer.Close()
	if _, err := BeginWriteTransaction(committer, nil, 1, WriteTransactionOptions{}); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("invalid Begin = %v, want %v", err, ErrInvalidWrite)
	}
	tx, err := BeginWriteTransaction(committer, nil, 2, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 1, PageSize: testSuperblockPageSize,
		FileEnd: testMutableStoreDataStart(testSuperblockPageSize), NextLogicalID: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Allocate(PageCatalogSegment, 2*testSuperblockPageSize, 0); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("variable metadata = %v, want %v", err, ErrInvalidWrite)
	}
	if page, err := tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0); err != nil ||
		page.Ref().Kind != PageIndexPosting {
		t.Fatalf("posting metadata allocation = (%+v,%v)", page.Ref(), err)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Allocate(PageOverflow, testSuperblockPageSize, 0); !errors.Is(err, ErrTooManyPages) {
		t.Fatalf("Allocate after abort = %v, want %v", err, ErrTooManyPages)
	}
}

func TestWriteTransactionPhysicalHighWaterRefusesBeforeIdentityMutation(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 4, 2)
	defer committer.Close()
	fileEnd := testMutableStoreDataStart(testSuperblockPageSize)
	tx, err := BeginWriteTransaction(committer, nil, 2, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 1, PageSize: testSuperblockPageSize,
		FileEnd: fileEnd, PhysicalHighWaterBytes: fileEnd + uint64(testSuperblockPageSize),
		NextLogicalID: 19,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	page, err := tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if err != nil || page.Ref().Offset != fileEnd || tx.FileEnd() != fileEnd+uint64(testSuperblockPageSize) {
		t.Fatalf("boundary allocation = (%+v,%v) fileEnd=%d", page.Ref(), err, tx.FileEnd())
	}
	beforeID := tx.NextLogicalID()
	beforeEnd := tx.FileEnd()
	if _, err := tx.Allocate(
		PageIndexPosting, testSuperblockPageSize, 0,
	); !errors.Is(err, ErrPhysicalCapacity) {
		t.Fatalf("past high-water allocation = %v, want %v", err, ErrPhysicalCapacity)
	}
	if tx.NextLogicalID() != beforeID || tx.FileEnd() != beforeEnd {
		t.Fatalf("refusal mutated transaction: id %d->%d end %d->%d", beforeID, tx.NextLogicalID(), beforeEnd, tx.FileEnd())
	}
}

func TestWriteTransactionResetRequiresInactiveReceiver(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 4, 2)
	defer committer.Close()
	options := WriteTransactionOptions{
		StoreID: testStoreID, Generation: 1, PageSize: testSuperblockPageSize,
		FileEnd: testMutableStoreDataStart(testSuperblockPageSize), NextLogicalID: 2,
	}
	var tx WriteTransaction
	if err := tx.Reset(committer, nil, 0, options); err != nil {
		t.Fatal(err)
	}
	if err := tx.Reset(committer, nil, 0, options); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("Reset active transaction = %v, want %v", err, ErrInvalidWrite)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	options.Generation++
	if err := tx.Reset(committer, nil, 0, options); err != nil {
		t.Fatalf("Reset aborted transaction: %v", err)
	}
	if tx.Generation() != options.Generation {
		t.Fatalf("reset generation = %d, want %d", tx.Generation(), options.Generation)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteTransactionForeignStagingRunsFullVerification(t *testing.T) {
	committer, _, pageSize := newPortableCommitter(t, 4, 2)
	defer committer.Close()
	tx, err := BeginWriteTransaction(committer, nil, 2, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 1, PageSize: uint32(pageSize),
		FileEnd: testMutableStoreDataStart(uint32(pageSize)), NextLogicalID: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	page, err := tx.Allocate(PageIndexPosting, uint32(pageSize), 0)
	if err != nil {
		t.Fatal(err)
	}
	foreign := make([]byte, pageSize)
	payload, err := InitPage(foreign, PageHeader{
		StoreID: testStoreID, Generation: 1, LogicalID: page.Ref().LogicalID,
		PageSize: uint32(pageSize), PayloadLength: 1, Kind: PageIndexPosting,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = 1
	if _, err := SealPage(foreign); err != nil {
		t.Fatal(err)
	}
	// Keep every identity field and the seal complement intact while changing a
	// checksum-covered payload byte. Only full CRC verification rejects this.
	foreign[PageHeaderSize] ^= 1
	forged := page
	forged.bytes = foreign
	if err := forged.Stage(); !errors.Is(err, ErrPageCorrupt) {
		t.Fatalf("foreign Stage = %v, want %v", err, ErrPageCorrupt)
	}

	payload, err = InitPage(page.Bytes(), PageHeader{
		StoreID: testStoreID, Generation: 1, LogicalID: page.Ref().LogicalID,
		PageSize: uint32(pageSize), PayloadLength: 1, Kind: PageIndexPosting,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = 2
	if _, err := SealPage(page.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := page.Stage(); err != nil {
		t.Fatalf("owned sealed Stage after foreign rejection: %v", err)
	}
}

func TestWriteTransactionAllowsPackedPrimaryExtents(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "write-transaction-packed-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// BufferSize must cover the largest allocated extent below. Hosts with a
	// 4 KiB OS page (GitHub's linux runners) used to set BufferSize to only
	// 2*PageSize via max(Getpagesize(), 2*PageSize), so the compact 3*PageSize
	// leaf allocation failed with ErrTooManyPages even though MaxPagesPerBatch
	// still had room.
	committer, err := NewCommitter(file, DeviceOptions{
		Backend: BackendPortable, BufferCount: 16,
		BufferSize: max(os.Getpagesize(), 3*int(testSuperblockPageSize)),
	}, CommitterOptions{
		QueueSlots: 4, MaxPagesPerBatch: 12, GroupLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer committer.Close()
	tx, err := BeginWriteTransaction(
		committer, nil, 12, WriteTransactionOptions{
			StoreID: testStoreID, Generation: 1,
			PageSize:      testSuperblockPageSize,
			FileEnd:       testMutableStoreDataStart(testSuperblockPageSize),
			NextLogicalID: 2,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []PageKind{
		PageOverflow, PagePrimaryCatalog, PagePrimaryLocator,
		PageTabletRoute, PagePrimaryAnchor, PagePrimaryLeaf, PagePrimaryExactLeaf,
		PagePrimaryExactPack, PagePrimaryExactInventory,
	} {
		if _, err := tx.Allocate(
			kind, 2*testSuperblockPageSize, 0,
		); err != nil {
			t.Fatalf("Allocate(%v) = %v", kind, err)
		}
	}
	if _, err := tx.Allocate(
		PageCatalogSegment, 2*testSuperblockPageSize, 0,
	); err == nil {
		t.Fatal("variable-size single-page metadata node accepted")
	}
	if _, err := tx.Allocate(
		PagePrimaryLeaf, 3*testSuperblockPageSize, 0,
	); err != nil {
		t.Fatalf("exact compact primary extent rejected: %v", err)
	}
	if _, err := tx.Allocate(PagePrimaryExactPack, 3*testSuperblockPageSize, 0); err != nil {
		t.Fatalf("12 KiB exact pack extent rejected: %v", err)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteTransactionAllowsExactPrimaryValueExtents(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "write-transaction-exact-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	const maxPages = 8
	committer, err := NewCommitter(file, DeviceOptions{
		Backend: BackendPortable, BufferCount: 12,
		BufferSize: max(os.Getpagesize(), 8*int(testSuperblockPageSize)),
	}, CommitterOptions{
		QueueSlots: 4, MaxPagesPerBatch: maxPages, GroupLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer committer.Close()
	tx, err := BeginWriteTransaction(
		committer, nil, maxPages, WriteTransactionOptions{
			StoreID: testStoreID, Generation: 1,
			PageSize:      testSuperblockPageSize,
			FileEnd:       testMutableStoreDataStart(testSuperblockPageSize),
			NextLogicalID: 2,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	wantOffset := tx.FileEnd()
	for _, kind := range []PageKind{PageOverflow} {
		for _, pages := range []uint32{3, 5, 7} {
			length := pages * testSuperblockPageSize
			page, allocateErr := tx.Allocate(kind, length, 0)
			if allocateErr != nil {
				t.Fatalf("Allocate(%v,%d pages): %v", kind, pages, allocateErr)
			}
			if ref := page.Ref(); ref.Offset != wantOffset ||
				ref.Length != length || len(page.Bytes()) != int(length) {
				t.Fatalf("Allocate(%v,%d pages) = ref %+v bytes %d, offset %d",
					kind, pages, ref, len(page.Bytes()), wantOffset)
			}
			wantOffset += uint64(length)
		}
	}
	if _, err := tx.Allocate(
		PagePrimaryLeaf, 3*testSuperblockPageSize, 0,
	); err != nil {
		t.Fatalf("exact compact primary allocation = %v", err)
	}
	for _, kind := range []PageKind{
		PageIndexPosting, PageCatalogSegment,
		PageFreeImage, PageFreeDelta, PageFreeIndex,
	} {
		if _, err := tx.Allocate(
			kind, 3*testSuperblockPageSize, 0,
		); !errors.Is(err, ErrTooManyPages) {
			t.Fatalf("non-power %v allocation = %v, want %v",
				kind, err, ErrTooManyPages)
		}
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteTransactionReusesAndRollsBackSafeExtents(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 4, 2)
	defer committer.Close()
	pageSize := uint64(testSuperblockPageSize)
	reusable := []FreeExtent{{Offset: 4 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1}}
	journal := make([]ReuseEdit, 0, 2)
	begin := func() *WriteTransaction {
		tx, err := BeginWriteTransaction(committer, nil, 2, WriteTransactionOptions{
			StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize,
			FileEnd: 6 * pageSize, NextLogicalID: 2,
			Reusable: reusable, ReuseJournal: journal,
		})
		if err != nil {
			t.Fatal(err)
		}
		return tx
	}

	tx := begin()
	page, err := tx.Allocate(PageOverflow, testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if page.Ref().Offset != 5*pageSize || tx.FileEnd() != 6*pageSize || reusable[0].Offset != 4*pageSize || reusable[0].Length != pageSize {
		t.Fatalf("reused allocation = ref %+v fileEnd %d pool %+v", page.Ref(), tx.FileEnd(), reusable)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	if reusable[0].Offset != 4*pageSize || reusable[0].Length != 2*pageSize {
		t.Fatalf("Abort did not restore pool: %+v", reusable)
	}

	tx = begin()
	state, err := tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := InitPage(state.Bytes(), PageHeader{
		StoreID: testStoreID, Generation: 3,
		LogicalID: state.Ref().LogicalID, PageSize: testSuperblockPageSize,
		PayloadLength: 1, Kind: PageIndexPosting,
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[0] = 1
	if _, err := SealPage(state.Bytes()); err != nil {
		t.Fatal(err)
	}
	root := StateRoot{
		StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize,
		MaxPageSize: 64 << 10, NextLogicalID: tx.NextLogicalID(),
	}
	if err := state.Stage(); err != nil {
		t.Fatal(err)
	}
	if err := tx.PublishInline(root, InlineFreeDelta{}); err != nil {
		t.Fatal(err)
	}
	if reusable[0].Offset != 4*pageSize || reusable[0].Length != pageSize {
		t.Fatalf("Publish rolled back pool: %+v", reusable)
	}
}

// Given free space that is large enough in total but spread over several
// extents, when a transaction allocates more pages than any one extent holds,
// then it draws from every extent and never advances FileEnd.
//
// This is the property the removed SingleReuseExtent option destroyed: bounding
// a transaction to one extent so that a commit could persist one free-tree edit
// made a store with megabytes free grow the file anyway.
func TestWriteTransactionAllocatesAcrossSeveralFreeExtents(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 16, 8)
	defer committer.Close()
	pageSize := uint64(testSuperblockPageSize)
	fileEnd := 16 * pageSize
	// Three separate two-page extents, none of which can serve four pages alone.
	reusable := []FreeExtent{
		{Offset: 4 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 8 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 12 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
	}
	tx, err := BeginWriteTransaction(committer, nil, 8, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 5, PageSize: testSuperblockPageSize,
		FileEnd: fileEnd, NextLogicalID: 2,
		Reusable: reusable, ReuseJournal: make([]ReuseEdit, 0, 8),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	seen := make(map[uint64]bool, 6)
	for i := range 6 {
		page, allocErr := tx.Allocate(PageOverflow, testSuperblockPageSize, 0)
		if allocErr != nil {
			t.Fatalf("allocate %d: %v", i, allocErr)
		}
		if seen[page.Ref().Offset] {
			t.Fatalf("allocate %d reused offset %d", i, page.Ref().Offset)
		}
		seen[page.Ref().Offset] = true
		if got := tx.FileEnd(); got != fileEnd {
			t.Fatalf("allocate %d advanced FileEnd to %d, want %d", i, got, fileEnd)
		}
	}
	for _, extent := range reusable {
		if extent.Length != 0 {
			t.Fatalf("free extent %+v survived a transaction that consumed every page", extent)
		}
	}
	// The journal has to name every extent the transaction touched, because the
	// free log turns exactly that journal into the commit's delta records.
	touched := make(map[uint32]bool, 3)
	for _, edit := range tx.ReuseEdits() {
		touched[edit.Index] = true
	}
	if len(touched) != 3 {
		t.Fatalf("reuse journal named %d extents, want 3", len(touched))
	}
}

type writeTransactionPromotionProbe struct {
	reusable []FreeExtent
	index    *FreeExtentIndex
	storage  []uint64
	pageSize uint64
	promoted bool
}

func (p *writeTransactionPromotionProbe) PromoteReusable(
	want, beforeOffset uint64, _ []ReuseEdit,
) ([]FreeExtent, bool, error) {
	if p.promoted || want < 2*p.pageSize {
		return p.reusable, false, nil
	}
	p.promoted = true
	p.reusable = p.reusable[:len(p.reusable)+1]
	copy(p.reusable[1:], p.reusable[:len(p.reusable)-1])
	p.reusable[0] = FreeExtent{
		Offset: 4 * p.pageSize, Length: 2 * p.pageSize, RetiredGeneration: 1,
	}
	if !p.index.Rebuild(p.reusable, p.storage) {
		return p.reusable, true, ErrInvalidWrite
	}
	if beforeOffset != 20*p.pageSize {
		return p.reusable, true, ErrInvalidWrite
	}
	return p.reusable, true, nil
}

func TestWriteTransactionIndexedPromotionRemapsAbortJournal(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 8, 4)
	defer committer.Close()
	pageSize := uint64(testSuperblockPageSize)
	reusable := make([]FreeExtent, 2, 4)
	reusable[0] = FreeExtent{
		Offset: 8 * pageSize, Length: pageSize, RetiredGeneration: 1,
	}
	reusable[1] = FreeExtent{
		Offset: 20 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1,
	}
	storage := make([]uint64, FreeExtentIndexCapacity(cap(reusable)))
	var index FreeExtentIndex
	if !index.Rebuild(reusable, storage) {
		t.Fatal("index rebuild failed")
	}
	promoter := &writeTransactionPromotionProbe{
		reusable: reusable, index: &index, storage: storage, pageSize: pageSize,
	}
	tx, err := BeginWriteTransaction(committer, nil, 4, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize,
		FileEnd: 32 * pageSize, NextLogicalID: 2,
		Reusable: reusable, ReuseJournal: make([]ReuseEdit, 0, 4),
		ReusableIndex: &index, ReusablePromoter: promoter,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := tx.Allocate(PageIndexPosting, testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := first.Ref().Offset, 8*pageSize; got != want {
		t.Fatalf("first indexed allocation offset = %d, want %d", got, want)
	}
	second, err := tx.Allocate(PagePrimaryLeaf, 2*testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := second.Ref().Offset, 4*pageSize; got != want {
		t.Fatalf("promoted allocation offset = %d, want %d", got, want)
	}
	if edits := tx.ReuseEdits(); len(edits) != 2 ||
		edits[0].Index != 1 || edits[1].Index != 0 {
		t.Fatalf("remapped reuse journal = %+v, want indexes [1 0]", edits)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	want := []FreeExtent{
		{Offset: 4 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 8 * pageSize, Length: pageSize, RetiredGeneration: 1},
		{Offset: 20 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
	}
	if !slices.Equal(promoter.reusable, want) {
		t.Fatalf("abort restored %+v, want %+v", promoter.reusable, want)
	}
	if rank, ok := index.FirstFit(promoter.reusable, 2*pageSize); !ok || rank != 0 {
		t.Fatalf("index after abort = %d, %v, want 0, true", rank, ok)
	}
}

func TestWriteTransactionAllocateLowPromotionRemapsAbortJournal(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 8, 4)
	defer committer.Close()
	pageSize := uint64(testSuperblockPageSize)
	reusable := make([]FreeExtent, 2, 4)
	// First extent is 2 pages so AllocateLow(1 page) shifts its Offset from
	// 8*pageSize to 9*pageSize rather than consuming it whole.
	reusable[0] = FreeExtent{
		Offset: 8 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1,
	}
	reusable[1] = FreeExtent{
		Offset: 20 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1,
	}
	storage := make([]uint64, FreeExtentIndexCapacity(cap(reusable)))
	var index FreeExtentIndex
	if !index.Rebuild(reusable, storage) {
		t.Fatal("index rebuild failed")
	}
	promoter := &writeTransactionPromotionProbe{
		reusable: reusable, index: &index, storage: storage, pageSize: pageSize,
	}
	tx, err := BeginWriteTransaction(committer, nil, 4, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize,
		FileEnd: 32 * pageSize, NextLogicalID: 2,
		Reusable: reusable, ReuseJournal: make([]ReuseEdit, 0, 4),
		ReusableIndex: &index, ReusablePromoter: promoter,
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := tx.AllocateLow(PageIndexPosting, testSuperblockPageSize, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := first.Ref().Offset, 8*pageSize; got != want {
		t.Fatalf("AllocateLow offset = %d, want %d", got, want)
	}
	// Second allocation requests 2 pages, triggering ReusablePromoter which
	// inserts a new extent at index 0 and calls remapReuseEdits on the
	// low-shifted extent at 9*pageSize.
	second, err := tx.Allocate(PagePrimaryLeaf, 2*testSuperblockPageSize, 0)
	if err != nil {
		t.Fatalf("Allocate after AllocateLow + promotion: %v", err)
	}
	if got, want := second.Ref().Offset, 4*pageSize; got != want {
		t.Fatalf("promoted allocation offset = %d, want %d", got, want)
	}
	if edits := tx.ReuseEdits(); len(edits) != 2 ||
		edits[0].Index != 1 || edits[1].Index != 0 {
		t.Fatalf("remapped reuse journal = %+v, want indexes [1 0]", edits)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	want := []FreeExtent{
		{Offset: 4 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 8 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 20 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
	}
	if !slices.Equal(promoter.reusable, want) {
		t.Fatalf("abort restored %+v, want %+v", promoter.reusable, want)
	}
}

func TestWriteTransactionTrimTailFreeExtentAndAbort(t *testing.T) {
	committer, _, _ := newPortableCommitter(t, 8, 4)
	defer committer.Close()
	pageSize := uint64(testSuperblockPageSize)
	reusable := []FreeExtent{
		{Offset: 8 * pageSize, Length: 2 * pageSize, RetiredGeneration: 1},
		{Offset: 16 * pageSize, Length: 16 * pageSize, RetiredGeneration: 1},
	}
	storage := make([]uint64, FreeExtentIndexCapacity(cap(reusable)))
	var index FreeExtentIndex
	if !index.Rebuild(reusable, storage) {
		t.Fatal("index rebuild failed")
	}
	tx, err := BeginWriteTransaction(committer, nil, 4, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize,
		FileEnd: 32 * pageSize, NextLogicalID: 2,
		Reusable: reusable, ReuseJournal: make([]ReuseEdit, 0, 4),
		ReusableIndex: &index,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := tx.RemainingPages(); got != 4 {
		t.Fatalf("RemainingPages() = %d, want 4", got)
	}
	if trimmed := tx.TrimTailFreeExtent(12 * pageSize); trimmed != 16*pageSize {
		t.Fatalf("TrimTailFreeExtent() = %d, want %d", trimmed, 16*pageSize)
	}
	if got, want := tx.FileEnd(), 16*pageSize; got != want {
		t.Fatalf("FileEnd after trim = %d, want %d", got, want)
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	if reusable[1].Length != 16*pageSize {
		t.Fatalf("abort did not restore trimmed tail extent: %+v", reusable)
	}
}

func TestWriteTransactionPreferExactReuse(t *testing.T) {
	c, _, _ := newPortableCommitter(t, 4, 2)
	defer c.Close()
	const page = uint64(testSuperblockPageSize)
	free := []FreeExtent{{Offset: 4 * page, Length: 3 * page, RetiredGeneration: 1}, {Offset: 8 * page, Length: page, RetiredGeneration: 1}}
	original := slices.Clone(free)
	for _, prefer := range []bool{false, true} {
		tx, err := BeginWriteTransaction(c, nil, 2, WriteTransactionOptions{
			StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize, FileEnd: 9 * page, NextLogicalID: 2,
			Reusable: free, ReuseJournal: make([]ReuseEdit, 0, 2), PreferExactReuse: prefer})
		if err != nil {
			t.Fatal(err)
		}
		p, err := tx.Allocate(PageOverflow, testSuperblockPageSize, 0)
		if err != nil {
			t.Fatal(err)
		}
		want := 6 * page
		if prefer {
			want = 8 * page
		}
		if p.Ref().Offset != want {
			t.Fatalf("prefer=%t got %d want %d", prefer, p.Ref().Offset, want)
		}
		if err := tx.Abort(); err != nil || !slices.Equal(free, original) {
			t.Fatalf("rollback %v: %v", err, free)
		}
	}
}

func TestWriteTransactionBestFitRollback(t *testing.T) {
	c, _, _ := newPortableCommitter(t, 4, 2)
	defer c.Close()
	const page = uint64(testSuperblockPageSize)
	free := []FreeExtent{
		{Offset: 4 * page, Length: 4 * page, RetiredGeneration: 1},
		{Offset: 9 * page, Length: 2 * page, RetiredGeneration: 1},
		{Offset: 12 * page, Length: 2 * page, RetiredGeneration: 1},
	}
	original := slices.Clone(free)
	tx, err := BeginWriteTransaction(c, nil, 2, WriteTransactionOptions{
		StoreID: testStoreID, Generation: 3, PageSize: testSuperblockPageSize, FileEnd: 14 * page, NextLogicalID: 2,
		Reusable: free, ReuseJournal: make([]ReuseEdit, 0, 2), PreferExactReuse: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []uint64{13 * page, 12 * page} {
		p, err := tx.Allocate(PageOverflow, testSuperblockPageSize, 0)
		if err != nil {
			t.Fatal(err)
		}
		if p.Ref().Offset != want {
			t.Fatalf("offset %d, want %d", p.Ref().Offset, want)
		}
	}
	if err := tx.Abort(); err != nil || !slices.Equal(free, original) {
		t.Fatalf("rollback %v: %v", err, free)
	}
}

func TestFrameTransactionDescriptorGrowth(t *testing.T) {
	const limit = 19
	size := uint32(os.Getpagesize())
	f, err := os.CreateTemp(t.TempDir(), "frames")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	c, err := NewCommitter(f, DeviceOptions{Backend: BackendPortable, BufferCount: 32, BufferSize: int(size)}, CommitterOptions{QueueSlots: 2, MaxPagesPerBatch: limit})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	cache, err := NewPageCache(f, PageCacheOptions{PageSize: int(size), ResidentBytes: int64(64 * size), StoreID: testStoreID, ReadConcurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	opts := WriteTransactionOptions{StoreID: testStoreID, Generation: 1, PageSize: size, FileEnd: testMutableStoreDataStart(size), NextLogicalID: 2}
	var tx WriteTransaction
	if err := tx.Reset(c, cache, limit+1, opts); !errors.Is(err, ErrTooManyPages) {
		t.Fatalf("oversized reservation: %v", err)
	}
	for pass := range 2 {
		if err := tx.Reset(c, cache, limit, opts); err != nil {
			t.Fatal(err)
		}
		if pass == 0 && cap(tx.batch.pages) >= limit {
			t.Fatal("allocated full reservation on reset")
		}
		var pages [limit]TransactionPage
		for i := range pages {
			if tx.RemainingPages() != limit-i {
				t.Fatal("incorrect admission window", i)
			}
			pages[i], err = tx.Allocate(PageIndexPosting, size, 0)
			if err != nil {
				t.Fatal(i, err)
			}
			if tx.batch.pages[i].Length != 0 {
				t.Fatal("stale descriptor", i)
			}
		}
		if _, err := tx.Allocate(PageIndexPosting, size, 0); !errors.Is(err, ErrTooManyPages) {
			t.Fatal(err)
		}
		// Stage in reverse order so early page handles must survive growth.
		for i := len(pages) - 1; i >= 0; i-- {
			p := pages[i]
			if _, err := InitPage(p.Bytes(), PageHeader{StoreID: testStoreID, Generation: 1, LogicalID: p.Ref().LogicalID, PageSize: size, PayloadLength: 1, Kind: PageIndexPosting}); err != nil {
				t.Fatal(err)
			}
			if _, err := SealPage(p.Bytes()); err != nil {
				t.Fatal(err)
			}
			if err := p.Stage(); err != nil {
				t.Fatal(i, err)
			}
		}
		if pass == 0 {
			if err := tx.Abort(); err != nil {
				t.Fatal(err)
			}
			continue
		}
		state := StateRoot{StoreID: testStoreID, Generation: 1, PageSize: size, MaxPageSize: 64 << 10, NextLogicalID: tx.NextLogicalID()}
		if err := tx.PublishInline(state, InlineFreeDelta{}); err != nil {
			t.Fatal(err)
		}
		if err := c.Wait(1); err != nil {
			t.Fatal(err)
		}
	}
}

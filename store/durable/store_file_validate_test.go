package durable

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestFileStorePageValidatorRejectsEmptyStandaloneKinds(t *testing.T) {
	validator := newFileStorePageValidator(testAdmissionPageSize, 4)
	validator.fileEnd.Store(64 * testAdmissionPageSize)
	validator.nextLogicalID.Store(100)
	storeID := [16]byte{1, 2, 3}

	// Each standalone kind must fail closed on a checksum-valid but
	// semantically empty page. Primary graph and exact-index kinds require
	// linked context and are covered by their graph admission tests.
	for _, kind := range []storeio.PageKind{
		storeio.PageOverflow,
		storeio.PageFreeImage, storeio.PageFreeDelta, storeio.PageFreeIndex,
	} {
		t.Run(pageAdmissionKindName(kind), func(t *testing.T) {
			logicalID := uint64(50)
			page := make([]byte, testAdmissionPageSize)
			if _, err := storeio.InitPage(page, storeio.PageHeader{
				StoreID: storeID, Generation: 3, LogicalID: logicalID,
				PageSize: testAdmissionPageSize, Kind: kind,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := storeio.SealPage(page); err != nil {
				t.Fatal(err)
			}
			ref := storeio.PageRef{
				Offset: 8 * testAdmissionPageSize, LogicalID: logicalID,
				Generation: 3, Length: testAdmissionPageSize, Kind: kind,
			}
			err := validator.validate(page, ref)
			if err == nil {
				t.Fatalf("checksum-valid but semantically empty kind %d was admitted", kind)
			}
			if errors.Is(err, storeio.ErrPageCacheReference) {
				t.Fatalf("kind %d reached the unsupported-kind default instead of typed validation: %v",
					kind, err)
			}
		})
	}
}

func TestFileStorePageValidatorCoversMetadataAndOverflowKinds(t *testing.T) {
	const (
		pageSize      = uint32(testAdmissionPageSize)
		fileEnd       = uint64(64 * testAdmissionPageSize)
		nextLogicalID = uint64(100)
	)
	storeID := [16]byte{1, 2, 3}
	validator := newFileStorePageValidator(pageSize, 4)
	validator.fileEnd.Store(fileEnd)
	validator.nextLogicalID.Store(nextLogicalID)

	overflow, err := storeio.EncodeOverflowPage(
		make([]byte, pageSize),
		storeio.OverflowPageHeader{
			StoreID: storeID, Generation: 3, LogicalID: 30, PageSize: pageSize,
			Total: 2,
		},
		[]byte(`{}`), fileEnd, nextLogicalID, pageSize,
	)
	if err != nil {
		t.Fatal(err)
	}
	freeHeader := func(logicalID uint64) storeio.FreeLogHeader {
		return storeio.FreeLogHeader{
			StoreID: storeID, Generation: 3, LogicalID: logicalID, PageSize: pageSize,
		}
	}
	freeExtent := storeio.FreeExtent{
		Offset: 8 * uint64(pageSize), Length: uint64(pageSize), RetiredGeneration: 2,
	}
	freeImage, err := storeio.EncodeFreeImagePage(
		make([]byte, pageSize), freeHeader(33), []storeio.FreeExtent{freeExtent},
		fileEnd, nextLogicalID,
	)
	if err != nil {
		t.Fatal(err)
	}
	freeDelta, err := storeio.EncodeFreeDeltaPage(
		make([]byte, pageSize), freeHeader(34),
		[]storeio.FreeDelta{{Op: storeio.FreeOpSet, Extent: freeExtent}},
		storeio.PageRef{}, storeio.PageRef{}, fileEnd, nextLogicalID,
	)
	if err != nil {
		t.Fatal(err)
	}
	freeIndex, err := storeio.EncodeFreeIndexPage(
		make([]byte, pageSize), freeHeader(35),
		[]storeio.FreeSegment{{
			Ref: storeio.PageRef{
				Offset: 20 * uint64(pageSize), LogicalID: 33, Generation: 3,
				Length: pageSize, Kind: storeio.PageFreeImage,
			},
			FirstOffset: freeExtent.Offset, LargestFree: freeExtent.Length, Count: 1,
		}},
		storeio.PageRef{}, fileEnd, nextLogicalID,
	)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		kind    storeio.PageKind
		logical uint64
		page    []byte
		corrupt func([]byte)
		want    error
	}{
		{
			name: "overflow", kind: storeio.PageOverflow, logical: 30, page: overflow,
			corrupt: func(page []byte) {
				binary.LittleEndian.PutUint32(page[storeio.PageHeaderSize+12:], 3)
			},
			want: storeio.ErrOverflowPageCorrupt,
		},
		{
			name: "free image", kind: storeio.PageFreeImage, logical: 33, page: freeImage,
			corrupt: func(page []byte) {
				binary.LittleEndian.PutUint16(page[storeio.PageHeaderSize+6:], 600)
			},
			want: storeio.ErrFreeLogCorrupt,
		},
		{
			name: "free delta", kind: storeio.PageFreeDelta, logical: 34, page: freeDelta,
			corrupt: func(page []byte) {
				page[storeio.PageHeaderSize+storeio.FreeDeltaPayloadHeaderSize] = 0xff
			},
			want: storeio.ErrFreeLogCorrupt,
		},
		{
			name: "free index", kind: storeio.PageFreeIndex, logical: 35, page: freeIndex,
			corrupt: func(page []byte) {
				binary.LittleEndian.PutUint32(
					page[storeio.PageHeaderSize+storeio.FreeIndexPayloadHeaderSize+48:], 0,
				)
			},
			want: storeio.ErrFreeLogCorrupt,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			ref := storeio.PageRef{
				Offset: (test.logical + 4) * uint64(pageSize), LogicalID: test.logical,
				Generation: 3, Length: pageSize, Kind: test.kind,
			}
			if err := validator.validate(test.page, ref); err != nil {
				t.Fatalf("valid page rejected: %v", err)
			}
			corrupt := append([]byte(nil), test.page...)
			test.corrupt(corrupt)
			if _, err := storeio.SealPage(corrupt); err != nil {
				t.Fatal(err)
			}
			if err := validator.validate(corrupt, ref); !errors.Is(err, test.want) {
				t.Fatalf("corrupt page error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestFileStorePageValidatorTracksOnlineIndexHighWater(t *testing.T) {
	const (
		pageSize      = uint32(testAdmissionPageSize)
		fileEnd       = uint64(64 * testAdmissionPageSize)
		nextLogicalID = uint64(100)
	)
	storeID := [16]byte{4, 5, 6}
	validator := newFileStorePageValidator(pageSize, 0)
	validator.update(&fileStoreState{
		fileEnd: fileEnd,
		root: newFileStateRoot(storeio.StateRoot{
			Generation:    2,
			NextLogicalID: nextLogicalID,
			IndexCount:    0,
		}),
	})

	encodeRoot := func(gen, logical uint64, count int) ([]byte, storeio.PageRef) {
		entries := make([]storeio.PrimaryExactRootEntry, count)
		page, err := storeio.EncodePrimaryExactRootPage(
			make([]byte, pageSize), storeID, gen, logical, entries,
		)
		if err != nil {
			t.Fatalf("EncodePrimaryExactRootPage(%d): %v", count, err)
		}
		ref := storeio.PageRef{
			Offset: (logical + 4) * uint64(pageSize), LogicalID: logical,
			Generation: gen, Length: pageSize, Kind: storeio.PagePrimaryExactRoot,
		}
		return page, ref
	}

	root1, ref1 := encodeRoot(2, 40, 1)
	root2, ref2 := encodeRoot(3, 41, 2)
	root3, ref3 := encodeRoot(4, 42, 3)

	// Before any index is published, exact roots must fail closed.
	if err := validator.validate(root1, ref1); !errors.Is(err, storeio.ErrPrimaryExactIndexCorrupt) {
		t.Fatalf("expected corrupt error when indexHighWater=0, got %v", err)
	}

	// Publishing the first online index raises the high-water mark to 1.
	validator.update(&fileStoreState{
		fileEnd: fileEnd,
		root: newFileStateRoot(storeio.StateRoot{
			Generation:    3,
			NextLogicalID: nextLogicalID,
			IndexCount:    1,
		}),
	})
	if err := validator.validate(root1, ref1); err != nil {
		t.Fatalf("valid 1-index root rejected after update(1): %v", err)
	}
	if err := validator.validate(root2, ref2); !errors.Is(err, storeio.ErrPrimaryExactIndexCorrupt) {
		t.Fatalf("2-index root should be rejected when indexHighWater=1, got %v", err)
	}

	// Publishing a second online index raises the high-water mark to 2: both
	// the new 2-index root and a historical 1-index root remain admissible,
	// while a 3-index root and a corrupt 0-count root are rejected.
	validator.update(&fileStoreState{
		fileEnd: fileEnd,
		root: newFileStateRoot(storeio.StateRoot{
			Generation:    4,
			NextLogicalID: nextLogicalID,
			IndexCount:    2,
		}),
	})
	if err := validator.validate(root1, ref1); err != nil {
		t.Fatalf("historical 1-index root rejected after update(2): %v", err)
	}
	if err := validator.validate(root2, ref2); err != nil {
		t.Fatalf("valid 2-index root rejected after update(2): %v", err)
	}
	if err := validator.validate(root3, ref3); !errors.Is(err, storeio.ErrPrimaryExactIndexCorrupt) {
		t.Fatalf("3-index root should be rejected when indexHighWater=2, got %v", err)
	}
	corruptZero := append([]byte(nil), root2...)
	binary.LittleEndian.PutUint32(corruptZero[storeio.PageHeaderSize+4:], 0)
	if _, err := storeio.SealPage(corruptZero); err != nil {
		t.Fatal(err)
	}
	if err := validator.validate(corruptZero, ref2); !errors.Is(err, storeio.ErrPrimaryExactIndexCorrupt) {
		t.Fatalf("zero-count exact root should be rejected, got %v", err)
	}
}

func TestFileStorePageValidatorPoolsExactPackDecoder(t *testing.T) {
	const (
		pageSize      = uint32(testAdmissionPageSize)
		fileEnd       = uint64(64 * testAdmissionPageSize)
		nextLogicalID = uint64(100)
	)
	storeID := [16]byte{1, 2, 3}
	validator := newFileStorePageValidator(pageSize, 4)
	validator.generation.Store(3)
	validator.fileEnd.Store(fileEnd)
	validator.nextLogicalID.Store(nextLogicalID)

	var encoder storeio.PrimaryExactPackEncoder
	if err := encoder.Prepare(2, 512); err != nil {
		t.Fatal(err)
	}
	for i := uint32(0); i < 2; i++ {
		if err := encoder.Append(i, []byte{byte(i + 1), 2, 3, 4}); err != nil {
			t.Fatal(err)
		}
	}
	pack, err := encoder.EncodeRaw(make([]byte, 0, 1024), int(pageSize))
	if err != nil {
		t.Fatal(err)
	}
	ref := storeio.PageRef{
		Offset:     8 * uint64(pageSize),
		LogicalID:  40,
		Generation: 3,
		Length:     pageSize,
		Kind:       storeio.PagePrimaryExactPack,
	}
	page := make([]byte, pageSize)
	if _, err := storeio.EncodePrimaryExactPackPage(page, storeID, 3, ref.LogicalID, pack); err != nil {
		t.Fatal(err)
	}
	if err := validator.validate(page, ref); err != nil {
		t.Fatalf("validate PagePrimaryExactPack: %v", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := validator.validate(page, ref); err != nil {
			t.Fatal(err)
		}
	})
	if allocs >= 1 {
		t.Fatalf("PagePrimaryExactPack validate allocs/run = %.2f, want < 1 (pooled decoder)", allocs)
	}
}

func pageAdmissionKindName(kind storeio.PageKind) string {
	return "kind-" + string(rune('A'+kind-1))
}

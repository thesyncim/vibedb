package storeio

import (
	"bytes"
	"fmt"
	"slices"
)

// GenerationMigrationExactRunRegion is a contiguous sequence of fixed-size
// authenticated run pages. Contiguity lets merge passes rediscover every run
// boundary by scanning headers, without retaining one descriptor per run.
type GenerationMigrationExactRunRegion struct {
	First PageRef
	Pages uint64
	Runs  uint64
}

func (r GenerationMigrationExactRunRegion) RefAt(page uint64) (PageRef, bool) {
	if r.First == (PageRef{}) || r.First.Kind != PageMigrationExactRun ||
		page >= r.Pages || page > (^uint64(0)-r.First.Offset)/uint64(r.First.Length) ||
		page > ^uint64(0)-r.First.LogicalID {
		return PageRef{}, false
	}
	ref := r.First
	ref.Offset += page * uint64(ref.Length)
	ref.LogicalID += page
	return ref, true
}

func (r *GenerationMigrationExactRunRegion) appendContiguous(ref PageRef, label string) error {
	if r.Pages == 0 {
		r.First = ref
	} else {
		want := r.First
		if r.Pages > (^uint64(0)-want.Offset)/uint64(want.Length) ||
			r.Pages > ^uint64(0)-want.LogicalID {
			return fmt.Errorf("%w: %s overflow", ErrInvalidWrite, label)
		}
		want.Offset += r.Pages * uint64(want.Length)
		want.LogicalID += r.Pages
		if ref != want {
			return fmt.Errorf("%w: non-contiguous %s", ErrInvalidWrite, label)
		}
	}
	r.Pages++
	return nil
}

func exactRunPageEnd(records []GenerationMigrationExactRunRecord, first, limit int) (int, error) {
	payloadBytes := generationMigrationExactRunHeaderBytes
	last := first
	for last < len(records) {
		next := generationMigrationExactRunRecordBytes + len(records[last].Key)
		if payloadBytes+next > limit {
			break
		}
		payloadBytes += next
		last++
	}
	if last == first {
		return 0, fmt.Errorf("%w: exact run page progress", ErrInvalidWrite)
	}
	return last, nil
}

// GenerationMigrationExactRunBuilder bounds the unsorted ingestion window by
// both descriptors and canonical-key bytes. A full window is sorted and
// coalesced into one same-file run before its memory is reused.
type GenerationMigrationExactRunBuilder struct {
	sink      PrimaryGraphBuildSink
	pageBytes uint32
	records   []GenerationMigrationExactRunRecord
	keyArena  []byte
	region    GenerationMigrationExactRunRegion
	nextRunID uint64
	runSink   func(GenerationMigrationExactRunRegion) error
}

func NewStreamingGenerationMigrationExactRunBuilder(sink PrimaryGraphBuildSink, pageBytes uint32, recordWindow, keyWindowBytes int, runSink func(GenerationMigrationExactRunRegion) error) (*GenerationMigrationExactRunBuilder, error) {
	if runSink == nil {
		return nil, fmt.Errorf("%w: exact run sink", ErrInvalidWrite)
	}
	b, err := NewGenerationMigrationExactRunBuilder(sink, pageBytes, recordWindow, keyWindowBytes)
	if err != nil {
		return nil, err
	}
	b.runSink = runSink
	return b, nil
}

func NewGenerationMigrationExactRunBuilder(sink PrimaryGraphBuildSink, pageBytes uint32, recordWindow, keyWindowBytes int) (*GenerationMigrationExactRunBuilder, error) {
	if sink == nil || !validPhysicalPageSize(pageBytes) || pageBytes > uint32(sink.MaxBuildPageBytes()) || recordWindow < 2 || keyWindowBytes < IndexTermMaxKeyBytes {
		return nil, fmt.Errorf("%w: exact run builder", ErrInvalidWrite)
	}
	return &GenerationMigrationExactRunBuilder{sink: sink, pageBytes: pageBytes, records: make([]GenerationMigrationExactRunRecord, 0, recordWindow), keyArena: make([]byte, 0, keyWindowBytes), nextRunID: 1}, nil
}

func (b *GenerationMigrationExactRunBuilder) Add(indexID uint32, key []byte, tileID uint32, mask uint64) error {
	if b == nil || mask == 0 || len(key) == 0 || len(key) > IndexTermMaxKeyBytes || !ValidIndexTermKey(key) || generationMigrationExactRunHeaderBytes+generationMigrationExactRunRecordBytes+len(key) > int(b.pageBytes)-PageHeaderSize-PageTrailerSize {
		return fmt.Errorf("%w: exact run record", ErrInvalidWrite)
	}
	if len(b.records) == cap(b.records) || len(key) > cap(b.keyArena)-len(b.keyArena) {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if len(b.records) == cap(b.records) || len(key) > cap(b.keyArena)-len(b.keyArena) {
		return fmt.Errorf("%w: exact run window", ErrInvalidWrite)
	}
	start := len(b.keyArena)
	b.keyArena = append(b.keyArena, key...)
	b.records = append(b.records, GenerationMigrationExactRunRecord{IndexID: indexID, Key: b.keyArena[start:len(b.keyArena):len(b.keyArena)], TileID: tileID, Mask: mask})
	return nil
}

func (b *GenerationMigrationExactRunBuilder) Finish() (GenerationMigrationExactRunRegion, error) {
	if b == nil {
		return GenerationMigrationExactRunRegion{}, ErrInvalidWrite
	}
	if err := b.flush(); err != nil {
		return GenerationMigrationExactRunRegion{}, err
	}
	if b.runSink != nil {
		return GenerationMigrationExactRunRegion{}, nil
	}
	if b.region.Pages == 0 {
		return GenerationMigrationExactRunRegion{}, nil
	}
	return b.region, nil
}

func (b *GenerationMigrationExactRunBuilder) flush() error {
	if len(b.records) == 0 {
		return nil
	}
	slices.SortFunc(b.records, compareGenerationMigrationExactRunRecord)
	out := 0
	for index := range b.records {
		if out != 0 && compareGenerationMigrationExactRunRecord(b.records[out-1], b.records[index]) == 0 {
			b.records[out-1].Mask |= b.records[index].Mask
			continue
		}
		b.records[out] = b.records[index]
		out++
	}
	b.records = b.records[:out]
	limit := int(b.pageBytes) - PageHeaderSize - PageTrailerSize
	pages := uint64(0)
	for first := 0; first < len(b.records); {
		last, err := exactRunPageEnd(b.records, first, limit)
		if err != nil {
			return err
		}
		pages++
		first = last
	}
	if contiguous, ok := b.sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		if err := contiguous.EnsureContiguousBuildBytes(pages * uint64(b.pageBytes)); err != nil {
			return err
		}
	}
	var emitted GenerationMigrationExactRunRegion
	for first, ordinal := 0, uint32(0); first < len(b.records); ordinal++ {
		last, err := exactRunPageEnd(b.records, first, limit)
		if err != nil {
			return err
		}
		page, err := b.sink.AllocatePage(PageMigrationExactRun, b.pageBytes, 0)
		if err != nil {
			return err
		}
		ref := page.Ref()
		region := &b.region
		if b.runSink != nil {
			region = &emitted
		}
		if err := region.appendContiguous(ref, "exact run"); err != nil {
			return err
		}
		if _, err := EncodeGenerationMigrationExactRunPage(page.Bytes(), b.sink.StoreIdentity(), b.sink.BuildGeneration(), ref.LogicalID, b.nextRunID, ordinal, last == len(b.records), b.records[first:last]); err != nil {
			return err
		}
		if err := page.Stage(); err != nil {
			return err
		}
		first = last
	}
	if b.runSink != nil {
		emitted.Runs = 1
		if err := b.runSink(emitted); err != nil {
			return err
		}
	} else {
		b.region.Runs++
	}
	b.nextRunID++
	b.records = b.records[:0]
	b.keyArena = b.keyArena[:0]
	return nil
}

func compareGenerationMigrationExactRunRecord(a, b GenerationMigrationExactRunRecord) int {
	if a.IndexID < b.IndexID {
		return -1
	}
	if a.IndexID > b.IndexID {
		return 1
	}
	if cmp := bytes.Compare(a.Key, b.Key); cmp != 0 {
		return cmp
	}
	if a.TileID < b.TileID {
		return -1
	}
	if a.TileID > b.TileID {
		return 1
	}
	return 0
}

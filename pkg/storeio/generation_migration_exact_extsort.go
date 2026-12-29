package storeio

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibemem/extsort"
)

const (
	GenerationMigrationExactMergeMaxFanIn  = extsort.MaxFanIn
	generationMigrationExactRunRecordBytes = 20
)

// GenerationMigrationExactRunRecord aliases extsort.Record so existing callers
// share the exact external-sort tuple layout.
type GenerationMigrationExactRunRecord = extsort.Record

// GenerationMigrationExactRunReader reads one fixed-size physical run page.
type GenerationMigrationExactRunReader func(PageRef, []byte) error

// GenerationMigrationExactRunRegion is a contiguous sequence of authenticated
// run pages.
type GenerationMigrationExactRunRegion struct {
	First PageRef
	Pages uint64
	Runs  uint64
}

func (r GenerationMigrationExactRunRegion) toExt() extsort.Region {
	return extsort.Region{First: toExtPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

func fromExtRegion(r extsort.Region) GenerationMigrationExactRunRegion {
	return GenerationMigrationExactRunRegion{First: fromExtPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

func (r GenerationMigrationExactRunRegion) RefAt(page uint64) (PageRef, bool) {
	if r.First.Kind != PageMigrationExactRun {
		return PageRef{}, false
	}
	ref, ok := r.toExt().RefAt(page)
	if !ok {
		return PageRef{}, false
	}
	return fromExtPageRef(ref), true
}

func toExtPageRef(r PageRef) extsort.PageRef {
	return extsort.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       uint16(r.Kind),
	}
}

func fromExtPageRef(r extsort.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func exactRunCodec() extsort.PageCodec {
	return extsort.PageCodec{
		HeaderSize:    PageHeaderSize,
		TrailerSize:   PageTrailerSize,
		FormatVersion: DevelopmentFormatVersion,
		PageKind:      uint16(PageMigrationExactRun),
		MaxKeyBytes:   IndexTermMaxKeyBytes,
		ValidPageSize: validPhysicalPageSize,
		ValidateKey:   ValidIndexTermKey,
		InitPage: func(dst []byte, hdr extsort.PageHeader) ([]byte, error) {
			return InitPage(dst, PageHeader{
				StoreID:       hdr.StoreID,
				Generation:    hdr.Generation,
				LogicalID:     hdr.LogicalID,
				PageSize:      hdr.PageSize,
				PayloadLength: hdr.PayloadLength,
				Kind:          PageKind(hdr.Kind),
			})
		},
		SealPage: func(dst []byte) error {
			_, err := sealInitializedPage(dst)
			return err
		},
		OpenPage: func(src []byte) (extsort.PageHeader, []byte, error) {
			hdr, payload, err := OpenPage(src)
			if err != nil {
				return extsort.PageHeader{}, nil, err
			}
			return extsort.PageHeader{
				StoreID:       hdr.StoreID,
				Generation:    hdr.Generation,
				LogicalID:     hdr.LogicalID,
				PageSize:      hdr.PageSize,
				PayloadLength: hdr.PayloadLength,
				Kind:          uint16(hdr.Kind),
			}, payload, nil
		},
	}
}

func mapExtsortErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, extsort.ErrCorruptRun) {
		return ErrGenerationMigrationManifestCorrupt
	}
	if errors.Is(err, extsort.ErrInvalidWrite) {
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	}
	return err
}

func toExtReader(read GenerationMigrationExactRunReader) extsort.RunReader {
	if read == nil {
		return nil
	}
	return func(ref extsort.PageRef, dst []byte) error {
		return read(fromExtPageRef(ref), dst)
	}
}

type extBuildPage struct{ page PrimaryGraphBuildPage }

func (p extBuildPage) Ref() extsort.PageRef { return toExtPageRef(p.page.Ref()) }
func (p extBuildPage) Bytes() []byte        { return p.page.Bytes() }
func (p extBuildPage) Stage() error         { return p.page.Stage() }

type extBuildSink struct{ sink PrimaryGraphBuildSink }

func (s extBuildSink) StoreIdentity() [16]byte { return s.sink.StoreIdentity() }
func (s extBuildSink) BuildGeneration() uint64 { return s.sink.BuildGeneration() }
func (s extBuildSink) MaxBuildPageBytes() int  { return s.sink.MaxBuildPageBytes() }
func (s extBuildSink) AllocatePage(kind uint16, length uint32, _ uint32) (extsort.Page, error) {
	page, err := s.sink.AllocatePage(PageKind(kind), length, 0)
	if err != nil {
		return nil, err
	}
	return extBuildPage{page: page}, nil
}

type extContiguousBuildSink struct {
	extBuildSink
	ensure func(uint64) error
}

func (s extContiguousBuildSink) EnsureContiguousBuildBytes(n uint64) error { return s.ensure(n) }
func (s extContiguousBuildSink) EnsureContiguousBytes(n uint64) error      { return s.ensure(n) }

func wrapExtsortSink(sink PrimaryGraphBuildSink) extsort.Sink {
	if sink == nil {
		return nil
	}
	base := extBuildSink{sink: sink}
	if c, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		return extContiguousBuildSink{extBuildSink: base, ensure: c.EnsureContiguousBuildBytes}
	}
	return base
}

func EncodeGenerationMigrationExactRunPage(
	dst []byte,
	storeID [16]byte,
	generation, logicalID, runID uint64,
	pageOrdinal uint32,
	last bool,
	records []GenerationMigrationExactRunRecord,
) ([]byte, error) {
	out, err := extsort.EncodeRunPage(exactRunCodec(), dst, storeID, generation, logicalID, runID, pageOrdinal, last, records)
	return out, mapExtsortErr(err)
}

type GenerationMigrationExactRunPageView struct{ view extsort.RunPageView }

func OpenGenerationMigrationExactRunPage(src []byte, expected PageRef, storeID [16]byte, generation uint64) (GenerationMigrationExactRunPageView, error) {
	v, err := extsort.OpenRunPage(exactRunCodec(), src, toExtPageRef(expected), storeID, generation)
	if err != nil {
		return GenerationMigrationExactRunPageView{}, mapExtsortErr(err)
	}
	return GenerationMigrationExactRunPageView{view: v}, nil
}

func (v GenerationMigrationExactRunPageView) RunID() uint64       { return v.view.RunID() }
func (v GenerationMigrationExactRunPageView) PageOrdinal() uint32 { return v.view.PageOrdinal() }
func (v GenerationMigrationExactRunPageView) Len() int            { return v.view.Len() }
func (v GenerationMigrationExactRunPageView) Last() bool          { return v.view.Last() }
func (v GenerationMigrationExactRunPageView) Iterator() GenerationMigrationExactRunIterator {
	return GenerationMigrationExactRunIterator{it: v.view.Iterator()}
}

type GenerationMigrationExactRunIterator struct{ it extsort.RunIterator }

func (it *GenerationMigrationExactRunIterator) Next() (GenerationMigrationExactRunRecord, bool) {
	if it == nil {
		return GenerationMigrationExactRunRecord{}, false
	}
	return it.it.Next()
}

type GenerationMigrationExactRunBuilder struct{ inner *extsort.RunBuilder }

func NewStreamingGenerationMigrationExactRunBuilder(
	sink PrimaryGraphBuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
	runSink func(GenerationMigrationExactRunRegion) error,
) (*GenerationMigrationExactRunBuilder, error) {
	if runSink == nil {
		return nil, fmt.Errorf("%w: exact run sink", ErrInvalidWrite)
	}
	inner, err := extsort.NewStreamingRunBuilder(exactRunCodec(), wrapExtsortSink(sink), pageBytes, recordWindow, keyWindowBytes, func(r extsort.Region) error {
		return runSink(fromExtRegion(r))
	})
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &GenerationMigrationExactRunBuilder{inner: inner}, nil
}

func NewGenerationMigrationExactRunBuilder(
	sink PrimaryGraphBuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
) (*GenerationMigrationExactRunBuilder, error) {
	inner, err := extsort.NewRunBuilder(exactRunCodec(), wrapExtsortSink(sink), pageBytes, recordWindow, keyWindowBytes)
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &GenerationMigrationExactRunBuilder{inner: inner}, nil
}

func (b *GenerationMigrationExactRunBuilder) Add(indexID uint32, key []byte, tileID uint32, mask uint64) error {
	if b == nil {
		return ErrInvalidWrite
	}
	return mapExtsortErr(b.inner.Add(indexID, key, tileID, mask))
}

func (b *GenerationMigrationExactRunBuilder) Finish() (GenerationMigrationExactRunRegion, error) {
	if b == nil {
		return GenerationMigrationExactRunRegion{}, ErrInvalidWrite
	}
	r, err := b.inner.Finish()
	return fromExtRegion(r), mapExtsortErr(err)
}

type GenerationMigrationExactRunSet struct{ inner *extsort.RunSet }

func NewGenerationMigrationExactRunSet(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	pageBytes uint32,
) (*GenerationMigrationExactRunSet, error) {
	inner, err := extsort.NewRunSet(exactRunCodec(), wrapExtsortSink(sink), toExtReader(read), pageBytes)
	if err != nil {
		return nil, mapExtsortErr(err)
	}
	return &GenerationMigrationExactRunSet{inner: inner}, nil
}

func (s *GenerationMigrationExactRunSet) Add(run GenerationMigrationExactRunRegion) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapExtsortErr(s.inner.Add(run.toExt()))
}

func (s *GenerationMigrationExactRunSet) Finish() (GenerationMigrationExactRunRegion, error) {
	if s == nil {
		return GenerationMigrationExactRunRegion{}, ErrInvalidWrite
	}
	r, err := s.inner.Finish()
	return fromExtRegion(r), mapExtsortErr(err)
}

func MergeGenerationMigrationExactRunPair(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	left, right GenerationMigrationExactRunRegion,
	pageBytes uint32,
) (GenerationMigrationExactRunRegion, error) {
	r, err := extsort.MergePair(exactRunCodec(), wrapExtsortSink(sink), toExtReader(read), left.toExt(), right.toExt(), pageBytes)
	return fromExtRegion(r), mapExtsortErr(err)
}

func MergeGenerationMigrationExactRuns(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	input GenerationMigrationExactRunRegion,
	pageBytes uint32,
	fanIn int,
) (GenerationMigrationExactRunRegion, error) {
	r, err := extsort.MergeRuns(exactRunCodec(), wrapExtsortSink(sink), toExtReader(read), input.toExt(), pageBytes, fanIn)
	return fromExtRegion(r), mapExtsortErr(err)
}

func compareGenerationMigrationExactRunRecord(a, b GenerationMigrationExactRunRecord) int {
	return extsort.CompareRecord(a, b)
}

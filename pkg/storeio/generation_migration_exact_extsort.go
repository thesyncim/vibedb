package storeio

import (
	"fmt"

	"github.com/thesyncim/vibemem/genmigrate"
)

const (
	GenerationMigrationExactMergeMaxFanIn  = genmigrate.ExactMergeMaxFanIn
	generationMigrationExactRunRecordBytes = 20
)

// GenerationMigrationExactRunRecord aliases genmigrate.ExactRunRecord so
// existing callers share the exact external-sort tuple layout.
type GenerationMigrationExactRunRecord = genmigrate.ExactRunRecord

// GenerationMigrationExactRunReader reads one fixed-size physical run page.
type GenerationMigrationExactRunReader func(PageRef, []byte) error

// GenerationMigrationExactRunRegion is a contiguous sequence of authenticated
// run pages.
type GenerationMigrationExactRunRegion struct {
	First PageRef
	Pages uint64
	Runs  uint64
}

func (r GenerationMigrationExactRunRegion) toGM() genmigrate.ExactRunRegion {
	return genmigrate.ExactRunRegion{First: toGMPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

func fromGMExactRunRegion(r genmigrate.ExactRunRegion) GenerationMigrationExactRunRegion {
	return GenerationMigrationExactRunRegion{First: fromGMPageRef(r.First), Pages: r.Pages, Runs: r.Runs}
}

func (r GenerationMigrationExactRunRegion) RefAt(page uint64) (PageRef, bool) {
	ref, ok := r.toGM().RefAt(page, generationMigrationConfig.Kinds.ExactRun)
	if !ok {
		return PageRef{}, false
	}
	return fromGMPageRef(ref), true
}

var generationMigrationExactRunConfig = genmigrate.ExactRunConfig{
	Config:      generationMigrationConfig,
	MaxKeyBytes: IndexTermMaxKeyBytes,
	ValidateKey: ValidIndexTermKey,
}

func toGMExactRunReader(read GenerationMigrationExactRunReader) genmigrate.ExactRunReader {
	if read == nil {
		return nil
	}
	return func(ref genmigrate.PageRef, dst []byte) error {
		return read(fromGMPageRef(ref), dst)
	}
}

func EncodeGenerationMigrationExactRunPage(
	dst []byte,
	storeID [16]byte,
	generation, logicalID, runID uint64,
	pageOrdinal uint32,
	last bool,
	records []GenerationMigrationExactRunRecord,
) ([]byte, error) {
	out, err := genmigrate.EncodeExactRunPage(
		generationMigrationExactRunConfig, dst, storeID, generation, logicalID, runID, pageOrdinal, last, records,
	)
	return out, mapGenMigrateErr(err)
}

type GenerationMigrationExactRunPageView struct {
	view genmigrate.ExactRunPageView
}

func OpenGenerationMigrationExactRunPage(
	src []byte, expected PageRef, storeID [16]byte, generation uint64,
) (GenerationMigrationExactRunPageView, error) {
	v, err := genmigrate.OpenExactRunPage(
		generationMigrationExactRunConfig, src, toGMPageRef(expected), storeID, generation,
	)
	if err != nil {
		return GenerationMigrationExactRunPageView{}, mapGenMigrateErr(err)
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

type GenerationMigrationExactRunIterator struct {
	it genmigrate.ExactRunIterator
}

func (it *GenerationMigrationExactRunIterator) Next() (GenerationMigrationExactRunRecord, bool) {
	if it == nil {
		return GenerationMigrationExactRunRecord{}, false
	}
	return it.it.Next()
}

type GenerationMigrationExactRunBuilder struct {
	inner *genmigrate.ExactRunBuilder
}

func NewStreamingGenerationMigrationExactRunBuilder(
	sink PrimaryGraphBuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
	runSink func(GenerationMigrationExactRunRegion) error,
) (*GenerationMigrationExactRunBuilder, error) {
	if runSink == nil {
		return nil, fmt.Errorf("%w: exact run sink", ErrInvalidWrite)
	}
	inner, err := genmigrate.NewStreamingExactRunBuilder(
		generationMigrationExactRunConfig, wrapGMBuildSink(sink), pageBytes, recordWindow, keyWindowBytes,
		func(r genmigrate.ExactRunRegion) error {
			return runSink(fromGMExactRunRegion(r))
		},
	)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationExactRunBuilder{inner: inner}, nil
}

func NewGenerationMigrationExactRunBuilder(
	sink PrimaryGraphBuildSink,
	pageBytes uint32,
	recordWindow, keyWindowBytes int,
) (*GenerationMigrationExactRunBuilder, error) {
	inner, err := genmigrate.NewExactRunBuilder(
		generationMigrationExactRunConfig, wrapGMBuildSink(sink), pageBytes, recordWindow, keyWindowBytes,
	)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationExactRunBuilder{inner: inner}, nil
}

func (b *GenerationMigrationExactRunBuilder) Add(indexID uint32, key []byte, tileID uint32, mask uint64) error {
	if b == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(b.inner.Add(indexID, key, tileID, mask))
}

func (b *GenerationMigrationExactRunBuilder) Finish() (GenerationMigrationExactRunRegion, error) {
	if b == nil {
		return GenerationMigrationExactRunRegion{}, ErrInvalidWrite
	}
	r, err := b.inner.Finish()
	return fromGMExactRunRegion(r), mapGenMigrateErr(err)
}

type GenerationMigrationExactRunSet struct {
	inner *genmigrate.ExactRunSet
}

func NewGenerationMigrationExactRunSet(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	pageBytes uint32,
) (*GenerationMigrationExactRunSet, error) {
	inner, err := genmigrate.NewExactRunSet(
		generationMigrationExactRunConfig, wrapGMBuildSink(sink), toGMExactRunReader(read), pageBytes,
	)
	if err != nil {
		return nil, mapGenMigrateErr(err)
	}
	return &GenerationMigrationExactRunSet{inner: inner}, nil
}

func (s *GenerationMigrationExactRunSet) Add(run GenerationMigrationExactRunRegion) error {
	if s == nil {
		return ErrInvalidWrite
	}
	return mapGenMigrateErr(s.inner.Add(run.toGM()))
}

func (s *GenerationMigrationExactRunSet) Finish() (GenerationMigrationExactRunRegion, error) {
	if s == nil {
		return GenerationMigrationExactRunRegion{}, ErrInvalidWrite
	}
	r, err := s.inner.Finish()
	return fromGMExactRunRegion(r), mapGenMigrateErr(err)
}

func MergeGenerationMigrationExactRunPair(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	left, right GenerationMigrationExactRunRegion,
	pageBytes uint32,
) (GenerationMigrationExactRunRegion, error) {
	r, err := genmigrate.MergeExactRunPair(
		generationMigrationExactRunConfig, wrapGMBuildSink(sink), toGMExactRunReader(read),
		left.toGM(), right.toGM(), pageBytes,
	)
	return fromGMExactRunRegion(r), mapGenMigrateErr(err)
}

func MergeGenerationMigrationExactRuns(
	sink PrimaryGraphBuildSink,
	read GenerationMigrationExactRunReader,
	input GenerationMigrationExactRunRegion,
	pageBytes uint32,
	fanIn int,
) (GenerationMigrationExactRunRegion, error) {
	r, err := genmigrate.MergeExactRuns(
		generationMigrationExactRunConfig, wrapGMBuildSink(sink), toGMExactRunReader(read),
		input.toGM(), pageBytes, fanIn,
	)
	return fromGMExactRunRegion(r), mapGenMigrateErr(err)
}

func compareGenerationMigrationExactRunRecord(a, b GenerationMigrationExactRunRecord) int {
	return genmigrate.CompareExactRunRecord(a, b)
}

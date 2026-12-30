package storeio

import (
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibemem/genmigrate"
)

const (
	GenerationMigrationManifestBytes = genmigrate.ManifestBytes
	generationMigrationHeaderBytes   = genmigrate.ManifestHeaderBytes
)

var ErrGenerationMigrationManifestCorrupt = errors.New("vibedb: corrupt generation migration manifest")

type GenerationMigrationPhase = genmigrate.Phase

const (
	GenerationMigrationCopying    = genmigrate.PhaseCopying
	GenerationMigrationCatchingUp = genmigrate.PhaseCatchingUp
	GenerationMigrationReady      = genmigrate.PhaseReady
	GenerationMigrationPublished  = genmigrate.PhasePublished
	// GenerationMigrationAbandoned marks a migration whose target was never
	// installed and whose staging extents are being freed through a
	// retirement list of their own, because they are too many for one root.
	GenerationMigrationAbandoned = genmigrate.PhaseAbandoned
)

// GenerationMigrationManifest is one bounded, restartable migration cut.
// Cursor is the last fully copied bytewise key; capture sequences delimit the
// ordered mutation suffix that must be applied before conditional publication.
type GenerationMigrationManifest struct {
	StoreID                                                     [16]byte
	MigrationID                                                 [16]byte
	Phase                                                       GenerationMigrationPhase
	SourceGeneration                                            uint64
	TargetGeneration                                            uint64
	CapturedSequence                                            uint64
	AppliedSequence                                             uint64
	SourceFileEnd                                               uint64
	TargetFileEnd                                               uint64
	SourcePrimaryRoot, SourceExactIndexRoot, SourceCatalogHead  PageRef
	TargetPrimaryRoot, TargetExactIndexRoot, TargetCatalogHead  PageRef
	SourceCatalogBytes, SourceIndexCount                        uint32
	ManifestSequence                                            uint64
	StagingChainTail                                            PageRef
	StagingExtentCount, StagingAllocatedBytes, StagingUsedBytes uint64
	PendingExtentOffset, PendingExtentBytes                     uint64
	PendingFirstLogicalID, PendingLogicalIDCount                uint64
	StagingChainSequence                                        uint64
	SourceNextLogicalID                                         uint64
	RetirementList                                              GenerationMigrationRetirementListHead
	RetirementCursor                                            GenerationMigrationRetirementCursor
	RetirementOrdinal                                           uint64
	RetirementIntentGeneration                                  uint64
	RetirementIntentCursor                                      GenerationMigrationRetirementCursor
	RetirementIntentOrdinal                                     uint64
	Cursor                                                      []byte
}

func (m GenerationMigrationManifest) RetirementListWritten() bool {
	return m.RetirementList.Tail != (PageRef{})
}

// RetirementDone reports whether every list entry has been retired.
func (m GenerationMigrationManifest) RetirementDone() bool {
	return m.RetirementListWritten() && m.RetirementCursor.Page == (PageRef{})
}

var generationMigrationConfig = genmigrate.Config{
	FormatVersion:            DevelopmentFormatVersion,
	PhysicalPageQuantum:      physicalPageQuantum,
	MaxPhysicalPageSize:      MaxPhysicalPageSize,
	PageHeaderSize:           PageHeaderSize,
	PageTrailerSize:          PageTrailerSize,
	PrimaryLeafLogicalIDBase: PrimaryLeafLogicalIDBase,
	PrimaryLeafMinBytes:      CommonPrimaryLeafNarrowBytes,
	PrimaryLeafMaxBytes:      CommonPrimaryLeafMaxExtentBytes,
	Kinds: genmigrate.PageKinds{
		PrimaryCatalog: genmigrate.PageKind(PagePrimaryCatalog),
		PrimaryLeaf:    genmigrate.PageKind(PagePrimaryLeaf),
		PrimaryExact:   genmigrate.PageKind(PagePrimaryExactRoot),
		CatalogSegment: genmigrate.PageKind(PageCatalogSegment),
		StagingChain:   genmigrate.PageKind(PageMigrationStagingChain),
		RetirementList: genmigrate.PageKind(PageMigrationRetirementList),
		ExactRun:       genmigrate.PageKind(PageMigrationExactRun),
		Padding:        genmigrate.PageKind(PageMigrationPadding),
	},
	InitPage:            gmInitPage,
	SealPage:            gmSealPage,
	SealInitializedPage: gmSealInitializedPage,
	OpenPage:            gmOpenPage,
	Checksum:            PageChecksum,
}

func gmInitPage(dst []byte, hdr genmigrate.PageHeader) ([]byte, error) {
	return InitPage(dst, fromGMPageHeader(hdr))
}

func gmSealPage(dst []byte) error {
	_, err := SealPage(dst)
	return err
}

func gmSealInitializedPage(dst []byte) error {
	_, err := sealInitializedPage(dst)
	return err
}

func gmOpenPage(src []byte) (genmigrate.PageHeader, []byte, error) {
	hdr, payload, err := OpenPage(src)
	if err != nil {
		return genmigrate.PageHeader{}, nil, err
	}
	return toGMPageHeader(hdr), payload, nil
}

func toGMPageRef(r PageRef) genmigrate.PageRef {
	return genmigrate.PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       genmigrate.PageKind(r.Kind),
	}
}

func fromGMPageRef(r genmigrate.PageRef) PageRef {
	return PageRef{
		Offset:     r.Offset,
		LogicalID:  r.LogicalID,
		Generation: r.Generation,
		Length:     r.Length,
		Kind:       PageKind(r.Kind),
	}
}

func toGMPageHeader(h PageHeader) genmigrate.PageHeader {
	return genmigrate.PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          genmigrate.PageKind(h.Kind),
	}
}

func fromGMPageHeader(h genmigrate.PageHeader) PageHeader {
	return PageHeader{
		StoreID:       h.StoreID,
		Generation:    h.Generation,
		LogicalID:     h.LogicalID,
		PageSize:      h.PageSize,
		PayloadLength: h.PayloadLength,
		Kind:          PageKind(h.Kind),
	}
}

func toGMReservation(r UnrootedGenerationReservation) genmigrate.Reservation {
	return genmigrate.Reservation{
		Offset:         r.Offset,
		Length:         r.Length,
		FirstLogicalID: r.FirstLogicalID,
		LogicalIDCount: r.LogicalIDCount,
	}
}

func fromGMReservation(r genmigrate.Reservation) UnrootedGenerationReservation {
	return UnrootedGenerationReservation{
		Offset:         r.Offset,
		Length:         r.Length,
		FirstLogicalID: r.FirstLogicalID,
		LogicalIDCount: r.LogicalIDCount,
	}
}

func toGMRetirementCursor(c GenerationMigrationRetirementCursor) genmigrate.RetirementCursor {
	return genmigrate.RetirementCursor{Page: toGMPageRef(c.Page), Entry: c.Entry}
}

func fromGMRetirementCursor(c genmigrate.RetirementCursor) GenerationMigrationRetirementCursor {
	return GenerationMigrationRetirementCursor{Page: fromGMPageRef(c.Page), Entry: c.Entry}
}

func toGMRetirementListHead(h GenerationMigrationRetirementListHead) genmigrate.RetirementListHead {
	return genmigrate.RetirementListHead{
		Tail:    toGMPageRef(h.Tail),
		Pages:   h.Pages,
		Entries: h.Entries,
		Start:   h.Start,
	}
}

func fromGMRetirementListHead(h genmigrate.RetirementListHead) GenerationMigrationRetirementListHead {
	return GenerationMigrationRetirementListHead{
		Tail:    fromGMPageRef(h.Tail),
		Pages:   h.Pages,
		Entries: h.Entries,
		Start:   h.Start,
	}
}

func toGMManifest(m GenerationMigrationManifest) genmigrate.Manifest {
	return genmigrate.Manifest{
		StoreID:                    m.StoreID,
		MigrationID:                m.MigrationID,
		Phase:                      m.Phase,
		SourceGeneration:           m.SourceGeneration,
		TargetGeneration:           m.TargetGeneration,
		CapturedSequence:           m.CapturedSequence,
		AppliedSequence:            m.AppliedSequence,
		SourceFileEnd:              m.SourceFileEnd,
		TargetFileEnd:              m.TargetFileEnd,
		SourcePrimaryRoot:          toGMPageRef(m.SourcePrimaryRoot),
		SourceExactIndexRoot:       toGMPageRef(m.SourceExactIndexRoot),
		SourceCatalogHead:          toGMPageRef(m.SourceCatalogHead),
		TargetPrimaryRoot:          toGMPageRef(m.TargetPrimaryRoot),
		TargetExactIndexRoot:       toGMPageRef(m.TargetExactIndexRoot),
		TargetCatalogHead:          toGMPageRef(m.TargetCatalogHead),
		SourceCatalogBytes:         m.SourceCatalogBytes,
		SourceIndexCount:           m.SourceIndexCount,
		ManifestSequence:           m.ManifestSequence,
		StagingChainTail:           toGMPageRef(m.StagingChainTail),
		StagingExtentCount:         m.StagingExtentCount,
		StagingAllocatedBytes:      m.StagingAllocatedBytes,
		StagingUsedBytes:           m.StagingUsedBytes,
		PendingExtentOffset:        m.PendingExtentOffset,
		PendingExtentBytes:         m.PendingExtentBytes,
		PendingFirstLogicalID:      m.PendingFirstLogicalID,
		PendingLogicalIDCount:      m.PendingLogicalIDCount,
		StagingChainSequence:       m.StagingChainSequence,
		SourceNextLogicalID:        m.SourceNextLogicalID,
		RetirementList:             toGMRetirementListHead(m.RetirementList),
		RetirementCursor:           toGMRetirementCursor(m.RetirementCursor),
		RetirementOrdinal:          m.RetirementOrdinal,
		RetirementIntentGeneration: m.RetirementIntentGeneration,
		RetirementIntentCursor:     toGMRetirementCursor(m.RetirementIntentCursor),
		RetirementIntentOrdinal:    m.RetirementIntentOrdinal,
		Cursor:                     m.Cursor,
	}
}

func fromGMManifest(m genmigrate.Manifest) GenerationMigrationManifest {
	return GenerationMigrationManifest{
		StoreID:                    m.StoreID,
		MigrationID:                m.MigrationID,
		Phase:                      m.Phase,
		SourceGeneration:           m.SourceGeneration,
		TargetGeneration:           m.TargetGeneration,
		CapturedSequence:           m.CapturedSequence,
		AppliedSequence:            m.AppliedSequence,
		SourceFileEnd:              m.SourceFileEnd,
		TargetFileEnd:              m.TargetFileEnd,
		SourcePrimaryRoot:          fromGMPageRef(m.SourcePrimaryRoot),
		SourceExactIndexRoot:       fromGMPageRef(m.SourceExactIndexRoot),
		SourceCatalogHead:          fromGMPageRef(m.SourceCatalogHead),
		TargetPrimaryRoot:          fromGMPageRef(m.TargetPrimaryRoot),
		TargetExactIndexRoot:       fromGMPageRef(m.TargetExactIndexRoot),
		TargetCatalogHead:          fromGMPageRef(m.TargetCatalogHead),
		SourceCatalogBytes:         m.SourceCatalogBytes,
		SourceIndexCount:           m.SourceIndexCount,
		ManifestSequence:           m.ManifestSequence,
		StagingChainTail:           fromGMPageRef(m.StagingChainTail),
		StagingExtentCount:         m.StagingExtentCount,
		StagingAllocatedBytes:      m.StagingAllocatedBytes,
		StagingUsedBytes:           m.StagingUsedBytes,
		PendingExtentOffset:        m.PendingExtentOffset,
		PendingExtentBytes:         m.PendingExtentBytes,
		PendingFirstLogicalID:      m.PendingFirstLogicalID,
		PendingLogicalIDCount:      m.PendingLogicalIDCount,
		StagingChainSequence:       m.StagingChainSequence,
		SourceNextLogicalID:        m.SourceNextLogicalID,
		RetirementList:             fromGMRetirementListHead(m.RetirementList),
		RetirementCursor:           fromGMRetirementCursor(m.RetirementCursor),
		RetirementOrdinal:          m.RetirementOrdinal,
		RetirementIntentGeneration: m.RetirementIntentGeneration,
		RetirementIntentCursor:     fromGMRetirementCursor(m.RetirementIntentCursor),
		RetirementIntentOrdinal:    m.RetirementIntentOrdinal,
		Cursor:                     m.Cursor,
	}
}

func mapGenMigrateErr(err error) error {
	if err == nil {
		return nil
	}
	switch err {
	case genmigrate.ErrManifestCorrupt:
		return ErrGenerationMigrationManifestCorrupt
	case genmigrate.ErrManifestNotFound:
		return ErrGenerationMigrationManifestNotFound
	case genmigrate.ErrInvalidWrite:
		return ErrInvalidWrite
	case genmigrate.ErrBatchState:
		return ErrBatchState
	case genmigrate.ErrQueueFull:
		return ErrQueueFull
	case genmigrate.ErrFaultInjected:
		return ErrFaultInjected
	case genmigrate.ErrExactIndexCorrupt:
		return ErrPrimaryExactIndexCorrupt
	}
	switch {
	case errors.Is(err, genmigrate.ErrManifestCorrupt):
		return fmt.Errorf("%w: %v", ErrGenerationMigrationManifestCorrupt, err)
	case errors.Is(err, genmigrate.ErrManifestNotFound):
		return fmt.Errorf("%w: %v", ErrGenerationMigrationManifestNotFound, err)
	case errors.Is(err, genmigrate.ErrInvalidWrite):
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	case errors.Is(err, genmigrate.ErrBatchState):
		return fmt.Errorf("%w: %v", ErrBatchState, err)
	case errors.Is(err, genmigrate.ErrQueueFull):
		return fmt.Errorf("%w: %v", ErrQueueFull, err)
	case errors.Is(err, genmigrate.ErrFaultInjected):
		return fmt.Errorf("%w: %v", ErrFaultInjected, err)
	case errors.Is(err, genmigrate.ErrExactIndexCorrupt):
		return fmt.Errorf("%w: %v", ErrPrimaryExactIndexCorrupt, err)
	default:
		return err
	}
}

type gmBuildPageAdapter struct{ page PrimaryGraphBuildPage }

func (p gmBuildPageAdapter) Bytes() []byte           { return p.page.Bytes() }
func (p gmBuildPageAdapter) Ref() genmigrate.PageRef { return toGMPageRef(p.page.Ref()) }
func (p gmBuildPageAdapter) Stage() error            { return p.page.Stage() }

type gmBuildSinkAdapter struct{ sink PrimaryGraphBuildSink }

func (s gmBuildSinkAdapter) StoreIdentity() [16]byte    { return s.sink.StoreIdentity() }
func (s gmBuildSinkAdapter) BuildGeneration() uint64    { return s.sink.BuildGeneration() }
func (s gmBuildSinkAdapter) BuildFileEnd() uint64       { return s.sink.BuildFileEnd() }
func (s gmBuildSinkAdapter) BuildNextLogicalID() uint64 { return s.sink.BuildNextLogicalID() }
func (s gmBuildSinkAdapter) MaxBuildPageBytes() int     { return s.sink.MaxBuildPageBytes() }
func (s gmBuildSinkAdapter) AllocatePage(kind genmigrate.PageKind, length uint32, logicalID uint64) (genmigrate.BuildPage, error) {
	page, err := s.sink.AllocatePage(PageKind(kind), length, logicalID)
	if err != nil {
		return nil, err
	}
	return gmBuildPageAdapter{page: page}, nil
}

type gmContiguousBuildSinkAdapter struct {
	gmBuildSinkAdapter
	ensure func(uint64) error
}

func (s gmContiguousBuildSinkAdapter) EnsureContiguousBuildBytes(n uint64) error {
	return s.ensure(n)
}

func wrapGMBuildSink(sink PrimaryGraphBuildSink) genmigrate.BuildSink {
	if sink == nil {
		return nil
	}
	base := gmBuildSinkAdapter{sink: sink}
	if c, ok := sink.(interface{ EnsureContiguousBuildBytes(uint64) error }); ok {
		return gmContiguousBuildSinkAdapter{gmBuildSinkAdapter: base, ensure: c.EnsureContiguousBuildBytes}
	}
	return base
}

func decodePublicationKeys(descriptor []byte, onKey func(key []byte) error) (int, error) {
	view, err := OpenPublicationDescriptor(descriptor)
	if err != nil {
		return 0, err
	}
	mutations := 0
	for {
		mutation, ok, err := view.Next()
		if err != nil {
			return mutations, err
		}
		if !ok {
			return mutations, nil
		}
		mutations++
		if err := onKey(mutation.Key); err != nil {
			return mutations, err
		}
	}
}

func EncodeGenerationMigrationManifest(dst []byte, m GenerationMigrationManifest) ([]byte, error) {
	out, err := genmigrate.EncodeManifest(dst, toGMManifest(m), generationMigrationConfig)
	return out, mapGenMigrateErr(err)
}

func OpenGenerationMigrationManifest(src []byte) (GenerationMigrationManifest, error) {
	m, err := genmigrate.OpenManifest(src, generationMigrationConfig)
	if err != nil {
		return GenerationMigrationManifest{}, mapGenMigrateErr(err)
	}
	return fromGMManifest(m), nil
}

// ValidateGenerationMigrationAdvance rejects rollback or identity substitution
// before a newer manifest record is made durable.
func ValidateGenerationMigrationAdvance(previous, next GenerationMigrationManifest) error {
	return mapGenMigrateErr(genmigrate.ValidateAdvance(
		toGMManifest(previous), toGMManifest(next), generationMigrationConfig,
	))
}

// GenerationMigrationSourceCatalogExtent reconstructs the old schema/index
// catalog's contiguous physical run from the immutable source lineage. It goes
// on the retirement list only when the target replaces the catalog.
func GenerationMigrationSourceCatalogExtent(
	manifest GenerationMigrationManifest,
	pageSize uint32,
) (FreeExtent, bool, error) {
	extent, ok, err := genmigrate.SourceCatalogExtent(
		toGMManifest(manifest), pageSize, pageCatalogSegmentCountFor,
	)
	return extent, ok, mapGenMigrateErr(err)
}

func AppendGenerationMigrationStagingRetirements(
	dst []FreeExtent, file *os.File, manifest GenerationMigrationManifest,
	scratch []byte, retiredGeneration uint64,
) ([]FreeExtent, error) {
	out, err := genmigrate.AppendStagingRetirements(
		dst, file, toGMManifest(manifest), scratch, retiredGeneration, generationMigrationConfig,
	)
	return out, mapGenMigrateErr(err)
}

// GenerationMigrationManifestFaultMode names how a programmed migration
// manifest write fails. Manifest writes are direct file I/O, not device
// commits, so crash tests program them here.
type GenerationMigrationManifestFaultMode = genmigrate.ManifestFaultMode

const (
	GenerationMigrationManifestFaultNone = genmigrate.ManifestFaultNone
	// GenerationMigrationManifestFaultLost writes nothing and fails: the
	// write never reached stable storage, as when a crash discards an
	// unsynced write.
	GenerationMigrationManifestFaultLost = genmigrate.ManifestFaultLost
	// GenerationMigrationManifestFaultTorn writes the first half of the
	// image, syncs it, and fails.
	GenerationMigrationManifestFaultTorn = genmigrate.ManifestFaultTorn
	// GenerationMigrationManifestFaultLanded writes and syncs the whole image
	// and still fails, so the writer cannot tell that it landed.
	GenerationMigrationManifestFaultLanded = genmigrate.ManifestFaultLanded
)

// GenerationMigrationManifestFaultPlan fails the Write-th (zero-based)
// manifest write to File.
type GenerationMigrationManifestFaultPlan = genmigrate.ManifestFaultPlan

// ProgramGenerationMigrationManifestFault installs plan for test crash
// matrices and resets the write count. A zero plan disables injection.
func ProgramGenerationMigrationManifestFault(plan GenerationMigrationManifestFaultPlan) {
	genmigrate.ProgramManifestFault(plan)
}

// GenerationMigrationManifestFaultState reports how many manifest writes to
// the programmed file were seen and whether the programmed fault fired.
func GenerationMigrationManifestFaultState() (writes int, fired bool) {
	return genmigrate.ManifestFaultState()
}

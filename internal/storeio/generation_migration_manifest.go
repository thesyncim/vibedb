package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	GenerationMigrationManifestBytes = 4096
	generationMigrationHeaderBytes   = 608
	generationMigrationTrailerAt     = GenerationMigrationManifestBytes - 8
	generationMigrationMagic         = "SGMIGR00"
)

var ErrGenerationMigrationManifestCorrupt = errors.New("vibedb: corrupt generation migration manifest")

type GenerationMigrationPhase uint8

const (
	GenerationMigrationCopying GenerationMigrationPhase = iota + 1
	GenerationMigrationCatchingUp
	GenerationMigrationReady
	GenerationMigrationPublished
	// GenerationMigrationAbandoned marks a migration whose target was never
	// installed and whose staging extents are being freed through a
	// retirement list of their own, because they are too many for one root.
	GenerationMigrationAbandoned
)

// retiring reports whether the manifest's phase may carry retirement
// progress: an installed target, or an abandoned migration.
func (p GenerationMigrationPhase) retiring() bool {
	return p == GenerationMigrationPublished || p == GenerationMigrationAbandoned
}

// targetRequired reports whether the phase must name a staged target root.
func (p GenerationMigrationPhase) targetRequired() bool {
	return p == GenerationMigrationReady || p == GenerationMigrationPublished
}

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
	ReservedOffset                                              uint64
	ReservedBytes                                               uint64
	FirstLogicalID                                              uint64
	LogicalIDCount                                              uint64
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
	// RetirementList is written before the Ready advance and never changes
	// afterwards. RetirementCursor is the next entry to retire and
	// RetirementOrdinal counts the entries retired so far; the list is
	// exhausted when the cursor's page is zero.
	RetirementList    GenerationMigrationRetirementListHead
	RetirementCursor  GenerationMigrationRetirementCursor
	RetirementOrdinal uint64
	// RetirementIntent* record where one retirement batch leaves the cursor
	// once its root, published at RetirementIntentGeneration, is durable. It
	// is written before that root under the writer, and the advance that
	// adopts it follows the root under the same writer hold. An open that
	// finds it set resolves it before journal replay or any allocation: a
	// selected root at or past the generation whose free set holds every
	// extent of the batch adopts it; a root older than the generation that
	// holds none of them discards it; anything else is corruption.
	RetirementIntentGeneration uint64
	RetirementIntentCursor     GenerationMigrationRetirementCursor
	RetirementIntentOrdinal    uint64
	Cursor                     []byte
}

// RetirementListWritten reports whether the migration carries a retirement
// list.
func (m GenerationMigrationManifest) RetirementListWritten() bool {
	return m.RetirementList.Tail != (PageRef{})
}

// RetirementDone reports whether every list entry has been retired.
func (m GenerationMigrationManifest) RetirementDone() bool {
	return m.RetirementListWritten() && m.RetirementCursor.Page == (PageRef{})
}

func validGenerationMigrationRetirementState(m GenerationMigrationManifest) bool {
	list := m.RetirementList
	if list.Tail == (PageRef{}) {
		return list == (GenerationMigrationRetirementListHead{}) &&
			m.RetirementCursor == (GenerationMigrationRetirementCursor{}) &&
			m.RetirementOrdinal == 0 && m.RetirementIntentGeneration == 0 &&
			m.RetirementIntentCursor == (GenerationMigrationRetirementCursor{}) &&
			m.RetirementIntentOrdinal == 0 &&
			(m.Phase < GenerationMigrationReady || m.Phase == GenerationMigrationAbandoned)
	}
	if !validGenerationMigrationRoot(list.Tail, PageMigrationRetirementList, true) ||
		list.Tail.Generation != m.TargetGeneration || list.Pages == 0 ||
		list.Entries < list.Pages || list.Start == 0 || list.Start > list.Tail.Offset ||
		m.Phase < GenerationMigrationReady ||
		!validGenerationMigrationCursor(m, m.RetirementCursor, m.RetirementOrdinal) ||
		(m.RetirementOrdinal != 0 && !m.Phase.retiring()) {
		return false
	}
	if m.RetirementIntentGeneration == 0 {
		return m.RetirementIntentCursor == (GenerationMigrationRetirementCursor{}) &&
			m.RetirementIntentOrdinal == 0
	}
	return m.Phase.retiring() &&
		m.RetirementIntentOrdinal > m.RetirementOrdinal &&
		validGenerationMigrationCursor(m, m.RetirementIntentCursor, m.RetirementIntentOrdinal)
}

func validGenerationMigrationCursor(
	m GenerationMigrationManifest, cursor GenerationMigrationRetirementCursor, ordinal uint64,
) bool {
	if ordinal > m.RetirementList.Entries {
		return false
	}
	if cursor.Page == (PageRef{}) {
		return cursor.Entry == 0 && ordinal == m.RetirementList.Entries
	}
	return ordinal < m.RetirementList.Entries &&
		validGenerationMigrationRoot(cursor.Page, PageMigrationRetirementList, true) &&
		cursor.Page.Generation == m.TargetGeneration &&
		cursor.Page.Offset >= m.RetirementList.Start &&
		cursor.Entry < uint64(GenerationMigrationRetirementListCapacity(cursor.Page.Length))
}

func validGenerationMigrationRoot(ref PageRef, kind PageKind, required bool) bool {
	if ref == (PageRef{}) {
		return !required
	}
	return ref.Offset != 0 && ref.LogicalID != 0 && ref.Generation != 0 &&
		ref.Length != 0 && validPhysicalPageSize(ref.Length) && ref.Kind == kind
}

func validGenerationMigrationPrimaryRoot(ref PageRef, required bool) bool {
	if ref == (PageRef{}) {
		return !required
	}
	if ref.Offset == 0 || ref.LogicalID == 0 || ref.Generation == 0 || ref.Length == 0 {
		return false
	}
	switch ref.Kind {
	case PagePrimaryCatalog:
		return validPhysicalPageSize(ref.Length)
	case PagePrimaryLeaf:
		return ref.LogicalID == PrimaryLeafLogicalIDBase &&
			ref.Length >= CommonPrimaryLeafNarrowBytes &&
			ref.Length <= CommonPrimaryLeafMaxExtentBytes &&
			ref.Length%physicalPageQuantum == 0
	default:
		return false
	}
}

func EncodeGenerationMigrationManifest(dst []byte, m GenerationMigrationManifest) ([]byte, error) {
	if len(dst) < GenerationMigrationManifestBytes || m.StoreID == ([16]byte{}) ||
		m.MigrationID == ([16]byte{}) || m.Phase < GenerationMigrationCopying ||
		m.Phase > GenerationMigrationAbandoned || m.SourceGeneration == 0 ||
		m.TargetGeneration <= m.SourceGeneration ||
		m.AppliedSequence > m.CapturedSequence || len(m.Cursor) >
		generationMigrationTrailerAt-generationMigrationHeaderBytes ||
		!validGenerationMigrationLegacyReservation(m) ||
		m.ReservedOffset > ^uint64(0)-m.ReservedBytes ||
		m.FirstLogicalID > ^uint64(0)-m.LogicalIDCount ||
		!validGenerationMigrationPrimaryRoot(m.SourcePrimaryRoot, true) ||
		!validGenerationMigrationRoot(m.SourceExactIndexRoot, PagePrimaryExactRoot, false) ||
		!validGenerationMigrationRoot(m.SourceCatalogHead, PageCatalogSegment, false) ||
		!validGenerationMigrationPrimaryRoot(m.TargetPrimaryRoot, m.Phase.targetRequired()) ||
		!validGenerationMigrationRoot(m.TargetExactIndexRoot, PagePrimaryExactRoot, false) ||
		!validGenerationMigrationRoot(m.TargetCatalogHead, PageCatalogSegment, false) ||
		(m.SourceCatalogBytes == 0) != (m.SourceCatalogHead == (PageRef{})) ||
		(m.SourceIndexCount == 0) != (m.SourceExactIndexRoot == (PageRef{})) ||
		!validGenerationMigrationRetirementState(m) ||
		!validGenerationMigrationStagingState(m) ||
		m.SourcePrimaryRoot.Generation > m.SourceGeneration ||
		m.TargetPrimaryRoot.Generation > m.TargetGeneration {
		return nil, fmt.Errorf("%w: fields", ErrInvalidWrite)
	}
	image := dst[:GenerationMigrationManifestBytes]
	clear(image)
	copy(image[:8], generationMigrationMagic)
	binary.LittleEndian.PutUint32(image[8:12], DevelopmentFormatVersion)
	image[12] = byte(m.Phase)
	copy(image[16:32], m.StoreID[:])
	copy(image[32:48], m.MigrationID[:])
	binary.LittleEndian.PutUint64(image[48:56], m.SourceGeneration)
	binary.LittleEndian.PutUint64(image[56:64], m.TargetGeneration)
	binary.LittleEndian.PutUint64(image[64:72], m.CapturedSequence)
	binary.LittleEndian.PutUint64(image[72:80], m.AppliedSequence)
	binary.LittleEndian.PutUint64(image[80:88], m.SourceFileEnd)
	binary.LittleEndian.PutUint64(image[88:96], m.TargetFileEnd)
	binary.LittleEndian.PutUint64(image[96:104], m.ReservedOffset)
	binary.LittleEndian.PutUint64(image[104:112], m.ReservedBytes)
	binary.LittleEndian.PutUint64(image[112:120], m.FirstLogicalID)
	binary.LittleEndian.PutUint64(image[120:128], m.LogicalIDCount)
	encodePageRef(image[128:160], m.SourcePrimaryRoot)
	encodePageRef(image[160:192], m.SourceExactIndexRoot)
	encodePageRef(image[192:224], m.SourceCatalogHead)
	encodePageRef(image[224:256], m.TargetPrimaryRoot)
	encodePageRef(image[256:288], m.TargetExactIndexRoot)
	encodePageRef(image[288:320], m.TargetCatalogHead)
	binary.LittleEndian.PutUint32(image[320:324], uint32(len(m.Cursor)))
	binary.LittleEndian.PutUint32(image[324:328], m.SourceCatalogBytes)
	binary.LittleEndian.PutUint32(image[328:332], m.SourceIndexCount)
	binary.LittleEndian.PutUint64(image[336:344], m.ManifestSequence)
	binary.LittleEndian.PutUint64(image[344:352], m.RetirementOrdinal)
	binary.LittleEndian.PutUint64(image[352:360], m.RetirementList.Entries)
	binary.LittleEndian.PutUint64(image[360:368], m.RetirementList.Start)
	encodePageRef(image[368:400], m.StagingChainTail)
	binary.LittleEndian.PutUint64(image[400:408], m.StagingExtentCount)
	binary.LittleEndian.PutUint64(image[408:416], m.StagingAllocatedBytes)
	binary.LittleEndian.PutUint64(image[416:424], m.StagingUsedBytes)
	binary.LittleEndian.PutUint64(image[424:432], m.PendingExtentOffset)
	binary.LittleEndian.PutUint64(image[432:440], m.PendingExtentBytes)
	binary.LittleEndian.PutUint64(image[440:448], m.PendingFirstLogicalID)
	binary.LittleEndian.PutUint64(image[448:456], m.PendingLogicalIDCount)
	binary.LittleEndian.PutUint64(image[456:464], m.StagingChainSequence)
	binary.LittleEndian.PutUint64(image[464:472], m.SourceNextLogicalID)
	encodePageRef(image[472:504], m.RetirementList.Tail)
	binary.LittleEndian.PutUint64(image[504:512], m.RetirementList.Pages)
	encodePageRef(image[512:544], m.RetirementCursor.Page)
	binary.LittleEndian.PutUint64(image[544:552], m.RetirementCursor.Entry)
	binary.LittleEndian.PutUint64(image[552:560], m.RetirementIntentGeneration)
	binary.LittleEndian.PutUint64(image[560:568], m.RetirementIntentOrdinal)
	encodePageRef(image[568:600], m.RetirementIntentCursor.Page)
	binary.LittleEndian.PutUint64(image[600:608], m.RetirementIntentCursor.Entry)
	copy(image[generationMigrationHeaderBytes:], m.Cursor)
	checksum := PageChecksum(image[:generationMigrationTrailerAt])
	binary.LittleEndian.PutUint32(image[generationMigrationTrailerAt:], checksum)
	binary.LittleEndian.PutUint32(image[generationMigrationTrailerAt+4:], ^checksum)
	return image, nil
}

func OpenGenerationMigrationManifest(src []byte) (GenerationMigrationManifest, error) {
	var m GenerationMigrationManifest
	if len(src) != GenerationMigrationManifestBytes ||
		!bytes.Equal(src[:8], []byte(generationMigrationMagic)) ||
		binary.LittleEndian.Uint32(src[8:12]) != DevelopmentFormatVersion {
		return m, ErrGenerationMigrationManifestCorrupt
	}
	checksum := binary.LittleEndian.Uint32(src[generationMigrationTrailerAt:])
	if binary.LittleEndian.Uint32(src[generationMigrationTrailerAt+4:]) != ^checksum ||
		PageChecksum(src[:generationMigrationTrailerAt]) != checksum {
		return m, ErrGenerationMigrationManifestCorrupt
	}
	m.Phase = GenerationMigrationPhase(src[12])
	copy(m.StoreID[:], src[16:32])
	copy(m.MigrationID[:], src[32:48])
	m.SourceGeneration = binary.LittleEndian.Uint64(src[48:56])
	m.TargetGeneration = binary.LittleEndian.Uint64(src[56:64])
	m.CapturedSequence = binary.LittleEndian.Uint64(src[64:72])
	m.AppliedSequence = binary.LittleEndian.Uint64(src[72:80])
	m.SourceFileEnd = binary.LittleEndian.Uint64(src[80:88])
	m.TargetFileEnd = binary.LittleEndian.Uint64(src[88:96])
	m.ReservedOffset = binary.LittleEndian.Uint64(src[96:104])
	m.ReservedBytes = binary.LittleEndian.Uint64(src[104:112])
	m.FirstLogicalID = binary.LittleEndian.Uint64(src[112:120])
	m.LogicalIDCount = binary.LittleEndian.Uint64(src[120:128])
	m.SourcePrimaryRoot = decodePageRef(src[128:160])
	m.SourceExactIndexRoot = decodePageRef(src[160:192])
	m.SourceCatalogHead = decodePageRef(src[192:224])
	m.TargetPrimaryRoot = decodePageRef(src[224:256])
	m.TargetExactIndexRoot = decodePageRef(src[256:288])
	m.TargetCatalogHead = decodePageRef(src[288:320])
	m.SourceCatalogBytes = binary.LittleEndian.Uint32(src[324:328])
	m.SourceIndexCount = binary.LittleEndian.Uint32(src[328:332])
	m.ManifestSequence = binary.LittleEndian.Uint64(src[336:344])
	m.RetirementOrdinal = binary.LittleEndian.Uint64(src[344:352])
	m.RetirementList.Entries = binary.LittleEndian.Uint64(src[352:360])
	m.RetirementList.Start = binary.LittleEndian.Uint64(src[360:368])
	m.StagingChainTail = decodePageRef(src[368:400])
	m.StagingExtentCount = binary.LittleEndian.Uint64(src[400:408])
	m.StagingAllocatedBytes = binary.LittleEndian.Uint64(src[408:416])
	m.StagingUsedBytes = binary.LittleEndian.Uint64(src[416:424])
	m.PendingExtentOffset = binary.LittleEndian.Uint64(src[424:432])
	m.PendingExtentBytes = binary.LittleEndian.Uint64(src[432:440])
	m.PendingFirstLogicalID = binary.LittleEndian.Uint64(src[440:448])
	m.PendingLogicalIDCount = binary.LittleEndian.Uint64(src[448:456])
	m.StagingChainSequence = binary.LittleEndian.Uint64(src[456:464])
	m.SourceNextLogicalID = binary.LittleEndian.Uint64(src[464:472])
	m.RetirementList.Tail = decodePageRef(src[472:504])
	m.RetirementList.Pages = binary.LittleEndian.Uint64(src[504:512])
	m.RetirementCursor.Page = decodePageRef(src[512:544])
	m.RetirementCursor.Entry = binary.LittleEndian.Uint64(src[544:552])
	m.RetirementIntentGeneration = binary.LittleEndian.Uint64(src[552:560])
	m.RetirementIntentOrdinal = binary.LittleEndian.Uint64(src[560:568])
	m.RetirementIntentCursor.Page = decodePageRef(src[568:600])
	m.RetirementIntentCursor.Entry = binary.LittleEndian.Uint64(src[600:608])
	cursorBytes := int(binary.LittleEndian.Uint32(src[320:324]))
	if m.StoreID == ([16]byte{}) || m.MigrationID == ([16]byte{}) ||
		m.Phase < GenerationMigrationCopying || m.Phase > GenerationMigrationAbandoned ||
		m.SourceGeneration == 0 || m.TargetGeneration <= m.SourceGeneration ||
		m.AppliedSequence > m.CapturedSequence || cursorBytes < 0 ||
		!validGenerationMigrationLegacyReservation(m) ||
		m.ReservedOffset > ^uint64(0)-m.ReservedBytes ||
		m.FirstLogicalID > ^uint64(0)-m.LogicalIDCount ||
		!validGenerationMigrationPrimaryRoot(m.SourcePrimaryRoot, true) ||
		!validGenerationMigrationRoot(m.SourceExactIndexRoot, PagePrimaryExactRoot, false) ||
		!validGenerationMigrationRoot(m.SourceCatalogHead, PageCatalogSegment, false) ||
		!validGenerationMigrationPrimaryRoot(m.TargetPrimaryRoot, m.Phase.targetRequired()) ||
		!validGenerationMigrationRoot(m.TargetExactIndexRoot, PagePrimaryExactRoot, false) ||
		!validGenerationMigrationRoot(m.TargetCatalogHead, PageCatalogSegment, false) ||
		(m.SourceCatalogBytes == 0) != (m.SourceCatalogHead == (PageRef{})) ||
		(m.SourceIndexCount == 0) != (m.SourceExactIndexRoot == (PageRef{})) ||
		!validGenerationMigrationRetirementState(m) ||
		!validGenerationMigrationStagingState(m) ||
		m.SourcePrimaryRoot.Generation > m.SourceGeneration ||
		m.TargetPrimaryRoot.Generation > m.TargetGeneration ||
		!allZero(src[332:336]) ||
		cursorBytes > generationMigrationTrailerAt-generationMigrationHeaderBytes ||
		!allZero(src[generationMigrationHeaderBytes+cursorBytes:generationMigrationTrailerAt]) {
		return GenerationMigrationManifest{}, ErrGenerationMigrationManifestCorrupt
	}
	m.Cursor = src[generationMigrationHeaderBytes : generationMigrationHeaderBytes+cursorBytes]
	return m, nil
}

func validGenerationMigrationLegacyReservation(m GenerationMigrationManifest) bool {
	absent := m.ReservedOffset == 0 && m.ReservedBytes == 0 &&
		m.FirstLogicalID == 0 && m.LogicalIDCount == 0
	if absent {
		return true
	}
	return m.ReservedOffset != 0 && m.ReservedBytes != 0 &&
		m.FirstLogicalID != 0 && m.LogicalIDCount != 0 &&
		m.ReservedOffset <= ^uint64(0)-m.ReservedBytes &&
		m.FirstLogicalID <= ^uint64(0)-m.LogicalIDCount
}

func validGenerationMigrationStagingState(m GenerationMigrationManifest) bool {
	tailAbsent := m.StagingChainTail == (PageRef{})
	countsAbsent := m.StagingExtentCount == 0 && m.StagingAllocatedBytes == 0 && m.StagingUsedBytes == 0 && m.StagingChainSequence == 0
	if tailAbsent != countsAbsent || m.StagingUsedBytes > m.StagingAllocatedBytes ||
		(!tailAbsent && !validGenerationMigrationRoot(m.StagingChainTail, PageMigrationStagingChain, true)) ||
		m.StagingChainTail.Generation > m.TargetGeneration ||
		(m.PendingExtentOffset == 0) != (m.PendingExtentBytes == 0) ||
		(m.PendingExtentOffset == 0) != (m.PendingFirstLogicalID == 0) ||
		(m.PendingExtentOffset == 0) != (m.PendingLogicalIDCount == 0) ||
		m.PendingExtentOffset&4095 != 0 || m.PendingExtentBytes&4095 != 0 ||
		m.PendingExtentOffset > ^uint64(0)-m.PendingExtentBytes ||
		m.PendingFirstLogicalID > ^uint64(0)-m.PendingLogicalIDCount ||
		(m.PendingExtentBytes != 0 && m.Phase == GenerationMigrationPublished) {
		return false
	}
	return true
}

// ValidateGenerationMigrationAdvance rejects rollback or identity substitution
// before a newer manifest record is made durable.
func ValidateGenerationMigrationAdvance(previous, next GenerationMigrationManifest) error {
	// Until its abandon list is recorded, an Abandoned manifest may drop a
	// list written for a target that was never installed and a growth intent
	// whose root never published; the abandon list replaces them.
	abandoning := next.Phase == GenerationMigrationAbandoned && !next.RetirementListWritten() &&
		!(previous.Phase == GenerationMigrationAbandoned && previous.RetirementListWritten())
	if previous.StoreID != next.StoreID || previous.MigrationID != next.MigrationID ||
		previous.SourceGeneration != next.SourceGeneration ||
		previous.TargetGeneration != next.TargetGeneration || next.Phase < previous.Phase ||
		next.CapturedSequence < previous.CapturedSequence ||
		next.AppliedSequence < previous.AppliedSequence ||
		next.AppliedSequence > next.CapturedSequence ||
		next.SourceFileEnd != previous.SourceFileEnd ||
		next.SourceNextLogicalID != previous.SourceNextLogicalID ||
		next.ReservedOffset != previous.ReservedOffset ||
		next.ReservedBytes != previous.ReservedBytes ||
		next.FirstLogicalID != previous.FirstLogicalID ||
		next.LogicalIDCount != previous.LogicalIDCount ||
		next.SourcePrimaryRoot != previous.SourcePrimaryRoot ||
		next.SourceExactIndexRoot != previous.SourceExactIndexRoot ||
		next.SourceCatalogHead != previous.SourceCatalogHead ||
		next.SourceCatalogBytes != previous.SourceCatalogBytes ||
		next.SourceIndexCount != previous.SourceIndexCount ||
		(previous.ManifestSequence != 0 && next.ManifestSequence <= previous.ManifestSequence) ||
		next.RetirementOrdinal < previous.RetirementOrdinal ||
		(previous.RetirementListWritten() && !abandoning && next.RetirementList != previous.RetirementList) ||
		(previous.RetirementListWritten() && !abandoning &&
			next.RetirementOrdinal == previous.RetirementOrdinal &&
			next.RetirementCursor != previous.RetirementCursor) ||
		!validGenerationMigrationRetirementState(next) ||
		previous.TargetPrimaryRoot != (PageRef{}) && next.TargetPrimaryRoot != previous.TargetPrimaryRoot ||
		previous.TargetExactIndexRoot != (PageRef{}) && next.TargetExactIndexRoot != previous.TargetExactIndexRoot ||
		previous.TargetCatalogHead != (PageRef{}) && next.TargetCatalogHead != previous.TargetCatalogHead ||
		!validGenerationMigrationPrimaryRoot(next.SourcePrimaryRoot, true) ||
		!validGenerationMigrationPrimaryRoot(next.TargetPrimaryRoot, next.Phase.targetRequired()) ||
		next.SourcePrimaryRoot.Generation > next.SourceGeneration ||
		next.TargetPrimaryRoot.Generation > next.TargetGeneration ||
		next.TargetFileEnd < previous.TargetFileEnd ||
		next.StagingExtentCount < previous.StagingExtentCount ||
		next.StagingAllocatedBytes < previous.StagingAllocatedBytes ||
		next.StagingUsedBytes < previous.StagingUsedBytes ||
		next.StagingChainSequence < previous.StagingChainSequence ||
		(previous.StagingChainTail != (PageRef{}) &&
			next.StagingExtentCount == previous.StagingExtentCount &&
			next.StagingChainTail != previous.StagingChainTail) ||
		(next.StagingExtentCount > previous.StagingExtentCount &&
			(next.StagingChainTail == previous.StagingChainTail ||
				next.StagingChainSequence <= previous.StagingChainSequence)) ||
		(previous.PendingExtentBytes != 0 && next.PendingExtentBytes != 0 &&
			(next.PendingExtentOffset != previous.PendingExtentOffset ||
				next.PendingExtentBytes != previous.PendingExtentBytes ||
				next.PendingFirstLogicalID != previous.PendingFirstLogicalID ||
				next.PendingLogicalIDCount != previous.PendingLogicalIDCount)) ||
		(previous.PendingExtentBytes != 0 && next.PendingExtentBytes == 0 && !abandoning &&
			next.StagingExtentCount == previous.StagingExtentCount) ||
		!validGenerationMigrationStagingState(next) ||
		(next.Phase == GenerationMigrationCopying &&
			bytes.Compare(next.Cursor, previous.Cursor) < 0) ||
		(next.Phase.targetRequired() &&
			next.AppliedSequence != next.CapturedSequence) {
		return fmt.Errorf("%w: non-monotonic advance", ErrInvalidWrite)
	}
	return nil
}

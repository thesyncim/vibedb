package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	// MaterializationJournalMinSectorSize and MaterializationJournalMaxData
	// preserve format-0 bounds so legacy roots carrying
	// StateOptionCanonicalMaterialization remain decodable and fail closed at
	// Open rather than appearing corrupt.
	MaterializationJournalMinSectorSize = 512
	MaterializationJournalMaxData       = 3584

	// StateRootPayloadSize leaves a zero-filled suffix for development fields
	// within each inline root.
	StateRootPayloadSize = 512
	// PageRefSize is the fixed encoded width of one pointer-free physical page
	// reference.
	PageRefSize = 32

	stateRootVersion               = DevelopmentFormatVersion
	stateRootMaterializationOffset = 40
	stateRootMaterializationEnd    = stateRootMaterializationOffset + 4
	stateRootMaxPageSizeOffset     = stateRootMaterializationEnd
	stateRootMaxPageSizeEnd        = stateRootMaxPageSizeOffset + 4
	stateRootPageCatalogOffset     = stateRootMaxPageSizeEnd
	stateRootPageCatalogEnd        = stateRootPageCatalogOffset + PageRefSize
	stateRootPageCatalogDigestEnd  = stateRootPageCatalogEnd + PageCatalogDigestSize
	stateRootPageCatalogBytesEnd   = stateRootPageCatalogDigestEnd + 4
	stateRootMaxKeyBytesEnd        = stateRootPageCatalogBytesEnd + 4
	stateRootInlineValueBytesEnd   = stateRootMaxKeyBytesEnd + 4
	stateRootMaxDocumentBytesEnd   = stateRootInlineValueBytesEnd + 4
	stateRootPrimaryOffset         = stateRootMaxDocumentBytesEnd
	stateRootPrimaryEnd            = stateRootPrimaryOffset + PageRefSize
	// stateRootJournalIDOffset names the paired recovery journal. The journal
	// file's own header carries {StoreID, JournalID}; recovery cross-checks both
	// before replaying.
	stateRootJournalIDOffset = stateRootPrimaryEnd
	stateRootJournalIDEnd    = stateRootJournalIDOffset + 16
	// stateRootExactIndexOffset names the PagePrimaryExactRoot published beside
	// PrimaryRoot for exact indexes carried as posting tiles on the ordered
	// graph.
	stateRootExactIndexOffset = stateRootJournalIDEnd
	stateRootExactIndexEnd    = stateRootExactIndexOffset + PageRefSize
	// stateRootPhysicalCapacityOffset carries the immutable maximum main-file
	// high-water mark. Zero selects elastic allocation; a non-zero
	// value is page aligned and bounds every physical reference the Store may
	// ever publish.
	stateRootPhysicalCapacityOffset = stateRootExactIndexEnd
	stateRootPhysicalCapacityEnd    = stateRootPhysicalCapacityOffset + 8
	// stateRootMigrationManifestOffset locates the two authenticated, fixed-size
	// online-migration manifest slots allocated from ordinary file space. Zero
	// means no migration is active. Keeping the locator in both root copies
	// makes recovery independent of trailing-byte discovery.
	stateRootMigrationManifestOffset = stateRootPhysicalCapacityEnd
	stateRootMigrationManifestEnd    = stateRootMigrationManifestOffset + 8
	// stateRootMigrationInstalledOffset carries the generation of the root
	// that installed the active migration's target, zero before that.
	stateRootMigrationInstalledOffset = stateRootMigrationManifestEnd
	stateRootMigrationInstalledEnd    = stateRootMigrationInstalledOffset + 8
	// stateRootStagingOffset locates the page-aligned region a schema build
	// reserved inside FileEnd for pages it writes without the writer.
	stateRootStagingOffset = stateRootMigrationInstalledEnd
	stateRootStagingEnd    = stateRootStagingOffset + 16
	// stateRootTxnWatermarkOffset records the highest multi-table transaction
	// decision reflected by this root as (MarkerID, Epoch, TxnID). Once a
	// participant checkpoints past a committed decision and recycles its
	// journal, catalog recovery compares this watermark against txn.vtm to fail
	// closed if the decision log was truncated, corrupted, or rolled back.
	stateRootTxnWatermarkOffset = stateRootStagingEnd
	stateRootTxnWatermarkEnd    = stateRootTxnWatermarkOffset + 32
	// stateRootReservedOffset begins the zero-filled suffix described on
	// StateRootPayloadSize.
	stateRootReservedOffset = stateRootTxnWatermarkEnd
)

// State-root option bits are durable equivalents of Store construction
// options. Unknown bits fail closed.
const (
	// StateOptionSchema means the durable catalog hash also binds an
	// application-supplied document schema. The schema definition remains
	// caller configuration; reopening with a different definition fails.
	StateOptionSchema uint32 = 1 << iota
	// StateOptionSkipIndexes means the durable catalog also binds compact
	// primary-stripe min/max paths.
	StateOptionSkipIndexes
	// StateOptionCanonicalMaterialization means the file may contain
	// recovery-journaled canonical page replacements. The exact qualified
	// power-loss damage granule is carried by StateRoot so Open can recover
	// safely before consulting caller options.
	StateOptionCanonicalMaterialization
	// StateOptionOpaqueValues means primary values are uninterpreted byte
	// strings. Opaque tables carry no JSON schema, exact/skip index, or
	// structural-index semantics; the bit is durable so Open cannot silently
	// reinterpret arbitrary bytes as JSON.
	StateOptionOpaqueValues
	// StateOptionTinIndexes means the durable catalog also binds declared
	// full-text definitions. Tin carries no postings yet; the bit keeps a
	// tin-only catalog present so roots, digests, and hashes stay
	// consistent between a writer that declares tin and a reader reopening
	// it.
	StateOptionTinIndexes
	// StateOptionPartialFold marks the root of a checkpoint that needs several
	// commits, except the last one. Rows in the recovery journal at or before
	// its generation may be missing from the leaves, so Open replays the whole
	// journal. DocumentCount counts the rows in the leaves.
	StateOptionPartialFold
)

// stateRootCatalogOptions are the options that a later generation may set or
// clear: flags that follow the index catalog, and the state of a checkpoint.
// Every other option is fixed at creation.
// Root-copy pairing compares only the fixed options; the catalog itself
// verifies the content flags on open.
const stateRootCatalogOptions = StateOptionTinIndexes | StateOptionPartialFold

// optionsFollow reports whether newer's options may succeed older's in one
// Store history.
func optionsFollow(older, newer uint32) bool {
	return older&^stateRootCatalogOptions == newer&^stateRootCatalogOptions
}

const stateRootKnownOptions = StateOptionSchema |
	StateOptionSkipIndexes |
	StateOptionCanonicalMaterialization |
	StateOptionOpaqueValues |
	StateOptionTinIndexes |
	StateOptionPartialFold

// ErrStateRootCorrupt reports a common page that passed basic framing but does
// not encode a valid Store state root.
var ErrStateRootCorrupt = errors.New("vibedb: corrupt Store state root")

// PageRef is a durable pointer to one immutable logical-page version. Offset
// is physical and changes on replacement; LogicalID is stable. Generation may
// be older than the state root because unchanged pages are shared across
// copy-on-write generations.
type PageRef struct {
	Offset     uint64
	LogicalID  uint64
	Generation uint64
	Length     uint32
	Kind       PageKind
}

// fitsIn checks the physical range without overflowing Offset + Length.
// Each page kind imposes its own alignment and size requirements.
func (ref PageRef) fitsIn(fileEnd uint64) bool {
	length := uint64(ref.Length)
	return length <= fileEnd && ref.Offset <= fileEnd-length
}

// TxnWatermark is the durable proof in a participant StateRoot that the root
// reflects a committed multi-table transaction decision identified by
// (MarkerID, Epoch, TxnID). All fields are either zero (no multi-table commit
// recorded) or non-zero.
type TxnWatermark struct {
	MarkerID [16]byte
	Epoch    uint64
	TxnID    uint64
}

// StateRoot is the compact, pointer-free graph root embedded in an InlineSuperblock.
// PrimaryRoot selects the ordered document graph, ExactIndexRoot selects its
// secondary indexes, and free-page state is carried by the inline root.
type StateRoot struct {
	StoreID       [16]byte
	Generation    uint64
	PageSize      uint32
	Options       uint32
	DocumentCount uint64
	NextLogicalID uint64
	IndexCount    uint32
	IndexMaxDepth uint32
	// IndexCatalogHash is a compact non-authoritative rejection key for the
	// exact PageCatalog identity. Open must reconstruct and compare the
	// canonical catalog bytes; this value is never a fallback authority.
	IndexCatalogHash uint64
	// MaterializationDamageGranule is the largest complete sector a power
	// failure may damage during one qualified canonical overwrite. Zero means
	// the file never uses in-place materialization.
	MaterializationDamageGranule uint32
	// MaxPageSize is the largest physical extent this Store may admit. It is
	// persisted so Open can size recovery scratch before constructing runtime
	// resources.
	MaxPageSize uint32
	// PageCatalogHead names an immutable, contiguous PageSize run. The number
	// of pages is derived exactly from PageCatalogBytes and the catalog segment
	// geometry; logical IDs are contiguous by the same count.
	PageCatalogHead PageRef
	// PageCatalogDigest authenticates the exact canonical bytes. The all-zero
	// digest is a valid hash value, so catalog presence is determined only by
	// PageCatalogBytes and PageCatalogHead.
	PageCatalogDigest [PageCatalogDigestSize]byte
	PageCatalogBytes  uint32
	// These immutable FileStore admission bounds make zero-option reopen exact:
	// it cannot silently shrink accepted keys/values or change inline versus
	// overflow placement. A zero triplet denotes a StorePage root, whose
	// single-page document bound is MaxPageSize.
	MaxKeyBytes      uint32
	InlineValueBytes uint32
	MaxDocumentBytes uint32
	// PrimaryRoot selects the ordered tablet graph and is the sole document root.
	PrimaryRoot PageRef
	// ExactIndexRoot names the PagePrimaryExactRoot carrying the physical
	// exact-term posting leaves associated with PrimaryRoot. It is absent for an
	// ordered primary without indexes.
	ExactIndexRoot PageRef
	// JournalID is the UUID of the recovery journal file paired with this store.
	// Zero means no journal is referenced: the store never acknowledged a
	// mutation through the redo journal, and recovery must find no journal to
	// replay. A non-zero value binds a specific sibling journal file; recovery
	// fails closed if that journal is missing or its header identity does not
	// match both StoreID and this JournalID.
	JournalID [16]byte
	// PhysicalCapacityBytes is the immutable sealed main-file ceiling. It does
	// not claim that the complete ceiling is allocated: the apparent file size,
	// after strict platform proof, is the current allocation certificate. Zero
	// selects elastic allocation.
	PhysicalCapacityBytes uint64
	// MigrationManifestOffset names two contiguous 4-KiB authenticated manifest
	// slots. They remain allocator-owned until the root clears this field and
	// snapshot/recovery floors permit retirement.
	MigrationManifestOffset uint64
	// MigrationInstalledGeneration is the generation of the root that
	// installed the active migration's target. The install root sets it,
	// every later root copies it, and the root that clears
	// MigrationManifestOffset clears it, so it is durable evidence of the
	// install that later writes cannot erase. Zero means not installed.
	MigrationInstalledGeneration uint64
	// StagingRegion is the extent an online index build reserved inside
	// FileEnd to write its pages without holding the writer. It is neither
	// reachable nor free: the root that publishes the index clears it and
	// retires whatever the index does not reference, and a store reopened
	// with it set releases the whole region, since nothing durable can
	// reference it. Zero length means no reservation.
	StagingRegion FreeExtent
	// TxnWatermark records the highest committed multi-table transaction
	// reflected by this root so catalog recovery fails closed if txn.vtm is
	// truncated, corrupted, or rolled back behind a flushed participant.
	TxnWatermark TxnWatermark
}

// encodeStateRootPayload writes the identity-free StateRoot body shared by the
// inline root envelope. The caller validates root against its enclosing FileEnd
// before calling it.
func encodeStateRootPayload(payload []byte, root StateRoot) {
	clear(payload)
	binary.LittleEndian.PutUint32(payload[0:4], stateRootVersion)
	binary.LittleEndian.PutUint32(payload[4:8], root.Options)
	binary.LittleEndian.PutUint64(payload[8:16], root.DocumentCount)
	binary.LittleEndian.PutUint64(payload[16:24], root.NextLogicalID)
	binary.LittleEndian.PutUint32(payload[24:28], root.IndexCount)
	binary.LittleEndian.PutUint32(payload[28:32], root.IndexMaxDepth)
	binary.LittleEndian.PutUint64(payload[32:40], root.IndexCatalogHash)
	binary.LittleEndian.PutUint32(
		payload[stateRootMaterializationOffset:stateRootMaterializationEnd],
		root.MaterializationDamageGranule,
	)
	binary.LittleEndian.PutUint32(
		payload[stateRootMaxPageSizeOffset:stateRootMaxPageSizeEnd],
		root.MaxPageSize,
	)
	encodePageRef(
		payload[stateRootPageCatalogOffset:stateRootPageCatalogEnd],
		root.PageCatalogHead,
	)
	copy(
		payload[stateRootPageCatalogEnd:stateRootPageCatalogDigestEnd],
		root.PageCatalogDigest[:],
	)
	binary.LittleEndian.PutUint32(
		payload[stateRootPageCatalogDigestEnd:stateRootPageCatalogBytesEnd],
		root.PageCatalogBytes,
	)
	binary.LittleEndian.PutUint32(
		payload[stateRootPageCatalogBytesEnd:stateRootMaxKeyBytesEnd],
		root.MaxKeyBytes,
	)
	binary.LittleEndian.PutUint32(
		payload[stateRootMaxKeyBytesEnd:stateRootInlineValueBytesEnd],
		root.InlineValueBytes,
	)
	binary.LittleEndian.PutUint32(
		payload[stateRootInlineValueBytesEnd:stateRootMaxDocumentBytesEnd],
		root.MaxDocumentBytes,
	)
	encodePageRef(
		payload[stateRootPrimaryOffset:stateRootPrimaryEnd],
		root.PrimaryRoot,
	)
	copy(payload[stateRootJournalIDOffset:stateRootJournalIDEnd], root.JournalID[:])
	encodePageRef(
		payload[stateRootExactIndexOffset:stateRootExactIndexEnd],
		root.ExactIndexRoot,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootPhysicalCapacityOffset:stateRootPhysicalCapacityEnd],
		root.PhysicalCapacityBytes,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootMigrationManifestOffset:stateRootMigrationManifestEnd],
		root.MigrationManifestOffset,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootMigrationInstalledOffset:stateRootMigrationInstalledEnd],
		root.MigrationInstalledGeneration,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootStagingOffset:stateRootStagingOffset+8],
		root.StagingRegion.Offset,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootStagingOffset+8:stateRootStagingEnd],
		root.StagingRegion.Length,
	)
	copy(
		payload[stateRootTxnWatermarkOffset:stateRootTxnWatermarkOffset+16],
		root.TxnWatermark.MarkerID[:],
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootTxnWatermarkOffset+16:stateRootTxnWatermarkOffset+24],
		root.TxnWatermark.Epoch,
	)
	binary.LittleEndian.PutUint64(
		payload[stateRootTxnWatermarkOffset+24:stateRootTxnWatermarkEnd],
		root.TxnWatermark.TxnID,
	)
}

// decodeStateRootPayload decodes the identity-free StateRoot body shared by
// inline roots. Identity comes from the checksummed enclosing
// envelope and is validated with every state field before return.
func decodeStateRootPayload(
	payload []byte, storeID [16]byte, generation uint64, pageSize uint32, fileEnd uint64,
) (StateRoot, error) {
	if len(payload) != StateRootPayloadSize ||
		binary.LittleEndian.Uint32(payload[0:4]) != stateRootVersion ||
		!pageRefReservedZero(payload[stateRootPageCatalogOffset:stateRootPageCatalogEnd]) ||
		!pageRefReservedZero(payload[stateRootPrimaryOffset:stateRootPrimaryEnd]) ||
		!pageRefReservedZero(payload[stateRootExactIndexOffset:stateRootExactIndexEnd]) ||
		!allZero(payload[stateRootReservedOffset:]) {
		return StateRoot{}, fmt.Errorf("%w: header, version, or reserved bytes", ErrStateRootCorrupt)
	}
	root := StateRoot{
		StoreID:          storeID,
		Generation:       generation,
		PageSize:         pageSize,
		Options:          binary.LittleEndian.Uint32(payload[4:8]),
		DocumentCount:    binary.LittleEndian.Uint64(payload[8:16]),
		NextLogicalID:    binary.LittleEndian.Uint64(payload[16:24]),
		IndexCount:       binary.LittleEndian.Uint32(payload[24:28]),
		IndexMaxDepth:    binary.LittleEndian.Uint32(payload[28:32]),
		IndexCatalogHash: binary.LittleEndian.Uint64(payload[32:40]),
		MaterializationDamageGranule: binary.LittleEndian.Uint32(
			payload[stateRootMaterializationOffset:stateRootMaterializationEnd],
		),
		MaxPageSize: binary.LittleEndian.Uint32(
			payload[stateRootMaxPageSizeOffset:stateRootMaxPageSizeEnd],
		),
		PageCatalogHead: decodePageRef(
			payload[stateRootPageCatalogOffset:stateRootPageCatalogEnd],
		),
		PageCatalogBytes: binary.LittleEndian.Uint32(
			payload[stateRootPageCatalogDigestEnd:stateRootPageCatalogBytesEnd],
		),
		MaxKeyBytes: binary.LittleEndian.Uint32(
			payload[stateRootPageCatalogBytesEnd:stateRootMaxKeyBytesEnd],
		),
		InlineValueBytes: binary.LittleEndian.Uint32(
			payload[stateRootMaxKeyBytesEnd:stateRootInlineValueBytesEnd],
		),
		MaxDocumentBytes: binary.LittleEndian.Uint32(
			payload[stateRootInlineValueBytesEnd:stateRootMaxDocumentBytesEnd],
		),
		PrimaryRoot: decodePageRef(
			payload[stateRootPrimaryOffset:stateRootPrimaryEnd],
		),
		ExactIndexRoot: decodePageRef(
			payload[stateRootExactIndexOffset:stateRootExactIndexEnd],
		),
		PhysicalCapacityBytes: binary.LittleEndian.Uint64(
			payload[stateRootPhysicalCapacityOffset:stateRootPhysicalCapacityEnd],
		),
		MigrationManifestOffset: binary.LittleEndian.Uint64(
			payload[stateRootMigrationManifestOffset:stateRootMigrationManifestEnd],
		),
		MigrationInstalledGeneration: binary.LittleEndian.Uint64(
			payload[stateRootMigrationInstalledOffset:stateRootMigrationInstalledEnd],
		),
		StagingRegion: FreeExtent{
			Offset: binary.LittleEndian.Uint64(
				payload[stateRootStagingOffset : stateRootStagingOffset+8],
			),
			Length: binary.LittleEndian.Uint64(
				payload[stateRootStagingOffset+8 : stateRootStagingEnd],
			),
		},
		TxnWatermark: TxnWatermark{
			Epoch: binary.LittleEndian.Uint64(
				payload[stateRootTxnWatermarkOffset+16 : stateRootTxnWatermarkOffset+24],
			),
			TxnID: binary.LittleEndian.Uint64(
				payload[stateRootTxnWatermarkOffset+24 : stateRootTxnWatermarkEnd],
			),
		},
	}
	copy(root.JournalID[:], payload[stateRootJournalIDOffset:stateRootJournalIDEnd])
	copy(
		root.TxnWatermark.MarkerID[:],
		payload[stateRootTxnWatermarkOffset:stateRootTxnWatermarkOffset+16],
	)
	copy(
		root.PageCatalogDigest[:],
		payload[stateRootPageCatalogEnd:stateRootPageCatalogDigestEnd],
	)
	if err := validateStateRoot(root, fileEnd); err != nil {
		return StateRoot{}, fmt.Errorf("%w: %v", ErrStateRootCorrupt, err)
	}
	return root, nil
}

func encodePageRef(dst []byte, ref PageRef) {
	binary.LittleEndian.PutUint64(dst[0:8], ref.Offset)
	binary.LittleEndian.PutUint64(dst[8:16], ref.LogicalID)
	binary.LittleEndian.PutUint64(dst[16:24], ref.Generation)
	binary.LittleEndian.PutUint32(dst[24:28], ref.Length)
	dst[28] = byte(ref.Kind)
	clear(dst[29:32])
}

func decodePageRef(src []byte) PageRef {
	return PageRef{
		Offset:     binary.LittleEndian.Uint64(src[0:8]),
		LogicalID:  binary.LittleEndian.Uint64(src[8:16]),
		Generation: binary.LittleEndian.Uint64(src[16:24]),
		Length:     binary.LittleEndian.Uint32(src[24:28]),
		Kind:       PageKind(src[28]),
	}
}

func pageRefReservedZero(src []byte) bool {
	return allZero(src[29:PageRefSize])
}

func validateStateRoot(root StateRoot, fileEnd uint64) error {
	if root.StoreID == ([16]byte{}) || root.Generation == 0 ||
		!validPhysicalPageSize(root.PageSize) || root.Options&^stateRootKnownOptions != 0 {
		return fmt.Errorf("%w: state identity, page size, or options", ErrInvalidWrite)
	}
	materializationEnabled :=
		root.Options&StateOptionCanonicalMaterialization != 0
	damageGranule := root.MaterializationDamageGranule
	if materializationEnabled != (damageGranule != 0) ||
		damageGranule != 0 &&
			(damageGranule < MaterializationJournalMinSectorSize ||
				damageGranule&(damageGranule-1) != 0 ||
				damageGranule > MaterializationJournalMaxData ||
				root.PageSize%damageGranule != 0) {
		return fmt.Errorf("%w: canonical materialization geometry", ErrInvalidWrite)
	}
	pageSize := uint64(root.PageSize)
	layout, err := MutableStoreLayout(root.PageSize)
	if err != nil {
		return err
	}
	if fileEnd < layout.DataStart || fileEnd > maxSuperblockFileOffset || fileEnd%pageSize != 0 {
		return fmt.Errorf("%w: state file high-water mark", ErrInvalidWrite)
	}
	if root.PhysicalCapacityBytes != 0 &&
		(root.PhysicalCapacityBytes < fileEnd ||
			root.PhysicalCapacityBytes > maxSuperblockFileOffset ||
			root.PhysicalCapacityBytes%pageSize != 0) {
		return fmt.Errorf("%w: sealed physical capacity", ErrInvalidWrite)
	}
	if root.MigrationManifestOffset != 0 &&
		(root.MigrationManifestOffset < layout.DataStart ||
			root.MigrationManifestOffset%uint64(GenerationMigrationManifestBytes) != 0 ||
			root.MigrationManifestOffset > fileEnd-
				uint64(2*GenerationMigrationManifestBytes)) {
		return fmt.Errorf("%w: migration manifest locator", ErrInvalidWrite)
	}
	if root.MigrationInstalledGeneration != 0 &&
		(root.MigrationManifestOffset == 0 || root.MigrationInstalledGeneration > root.Generation) {
		return fmt.Errorf("%w: migration install marker", ErrInvalidWrite)
	}
	if staging := root.StagingRegion; staging != (FreeExtent{}) &&
		(staging.Length == 0 || staging.RetiredGeneration != 0 ||
			staging.Offset < layout.DataStart ||
			staging.Offset%pageSize != 0 || staging.Length%pageSize != 0 ||
			staging.Offset > fileEnd || staging.Length > fileEnd-staging.Offset) {
		return fmt.Errorf("%w: staging region", ErrInvalidWrite)
	}
	if root.PhysicalCapacityBytes != 0 &&
		(root.JournalID != ([16]byte{}) || materializationEnabled) {
		return fmt.Errorf(
			"%w: sealed physical capacity requires a rooted copy-on-write state",
			ErrInvalidWrite,
		)
	}
	if wm := root.TxnWatermark; wm != (TxnWatermark{}) &&
		(wm.MarkerID == ([16]byte{}) || wm.Epoch == 0 || wm.TxnID == 0 ||
			root.PhysicalCapacityBytes != 0) {
		return fmt.Errorf("%w: transaction watermark", ErrInvalidWrite)
	}
	hasCatalog := root.IndexCount != 0 ||
		root.Options&(StateOptionSchema|StateOptionSkipIndexes|StateOptionTinIndexes) != 0
	hasExactCatalog := root.PageCatalogBytes != 0
	if root.Options&StateOptionOpaqueValues != 0 &&
		(hasCatalog || root.ExactIndexRoot != (PageRef{}) ||
			root.IndexMaxDepth != 0) {
		return fmt.Errorf("%w: opaque values with JSON catalog semantics", ErrInvalidWrite)
	}
	if !validPhysicalPageSize(root.MaxPageSize) ||
		root.MaxPageSize < root.PageSize ||
		root.MaxPageSize%root.PageSize != 0 {
		return fmt.Errorf("%w: maximum page geometry", ErrInvalidWrite)
	}
	hasAdmissionBounds := root.MaxKeyBytes != 0 ||
		root.InlineValueBytes != 0 ||
		root.MaxDocumentBytes != 0
	if hasAdmissionBounds &&
		(root.MaxKeyBytes == 0 ||
			root.InlineValueBytes == 0 ||
			root.MaxDocumentBytes == 0 ||
			root.InlineValueBytes > root.MaxDocumentBytes) {
		return fmt.Errorf("%w: immutable admission geometry", ErrInvalidWrite)
	}
	if hasCatalog != hasExactCatalog ||
		hasCatalog != (root.IndexCatalogHash != 0) {
		return fmt.Errorf("%w: canonical catalog presence", ErrInvalidWrite)
	}
	if !hasCatalog {
		if root.PageCatalogHead != (PageRef{}) ||
			root.PageCatalogDigest != ([PageCatalogDigestSize]byte{}) {
			return fmt.Errorf("%w: empty canonical catalog identity", ErrInvalidWrite)
		}
	} else if root.PageCatalogHead == (PageRef{}) ||
		root.PageCatalogBytes < PageCatalogCanonicalHeaderSize ||
		root.PageCatalogBytes > PageCatalogMaxCanonicalBytes {
		return fmt.Errorf("%w: canonical catalog identity", ErrInvalidWrite)
	}
	if root.NextLogicalID == 0 {
		return fmt.Errorf("%w: state counts", ErrInvalidWrite)
	}
	if root.DocumentCount != 0 && root.PrimaryRoot == (PageRef{}) {
		return fmt.Errorf("%w: documents without primary root", ErrInvalidWrite)
	}

	if err := validateStatePrimaryRoot(root, fileEnd); err != nil {
		return err
	}
	if err := validateStateExactIndexRoot(root, fileEnd); err != nil {
		return err
	}
	if root.ExactIndexRoot != (PageRef{}) &&
		(root.PrimaryRoot.LogicalID == root.ExactIndexRoot.LogicalID ||
			root.PrimaryRoot.Offset == root.ExactIndexRoot.Offset) {
		return fmt.Errorf("%w: duplicate primary/exact-index root", ErrInvalidWrite)
	}
	if hasCatalog {
		if err := validateStatePageCatalog(root, fileEnd); err != nil {
			return err
		}
	}
	return nil
}

func validateStatePageCatalog(root StateRoot, fileEnd uint64) error {
	if err := validateStatePageRef(
		root.PageCatalogHead, PageCatalogSegment, true, root, fileEnd,
	); err != nil {
		return err
	}
	catalogExtent, logicalEnd, ok := stateRootPageCatalogRun(root)
	runEnd := catalogExtent.Offset + catalogExtent.Length
	if !ok || runEnd > fileEnd ||
		logicalEnd > root.NextLogicalID {
		return fmt.Errorf("%w: canonical catalog run", ErrInvalidWrite)
	}
	refs := [...]PageRef{
		root.PrimaryRoot,
		root.ExactIndexRoot,
	}
	for _, ref := range refs {
		if ref == (PageRef{}) {
			continue
		}
		refExtent := FreeExtent{
			Offset: ref.Offset,
			Length: uint64(ref.Length),
		}
		if extentsOverlap(catalogExtent, refExtent) ||
			ref.LogicalID >= root.PageCatalogHead.LogicalID &&
				ref.LogicalID < logicalEnd {
			return fmt.Errorf(
				"%w: canonical catalog overlaps live root",
				ErrInvalidWrite,
			)
		}
	}
	return nil
}

func validateStatePrimaryRoot(root StateRoot, fileEnd uint64) error {
	ref := root.PrimaryRoot
	if ref == (PageRef{}) {
		return nil
	}
	layout, err := MutableStoreLayout(root.PageSize)
	if err != nil {
		return err
	}
	validKindAndShape := false
	switch ref.Kind {
	case PagePrimaryCatalog:
		validKindAndShape = (ref.Length == GlobalTabletCatalogRootBytes || ref.Length == GlobalTabletCatalogSingleRootBytes) &&
			ref.LogicalID == PrimaryCatalogRootLogicalID
	case PagePrimaryLeaf:
		validKindAndShape = ref.LogicalID == PrimaryLeafLogicalIDBase &&
			ref.Length >= CommonPrimaryLeafNarrowBytes &&
			ref.Length <= CommonPrimaryLeafMaxExtentBytes &&
			ref.Length%root.PageSize == 0
	}
	if !validKindAndShape ||
		root.MaxPageSize < ref.Length ||
		ref.Generation == 0 || ref.Generation > root.Generation ||
		root.NextLogicalID < PrimaryFirstDynamicLogicalID ||
		ref.Offset < layout.DataStart ||
		ref.Offset%uint64(root.PageSize) != 0 ||
		ref.Offset > maxSuperblockFileOffset || !ref.fitsIn(fileEnd) {
		return fmt.Errorf("%w: invalid ordered primary root", ErrInvalidWrite)
	}
	return nil
}

// validateStateExactIndexRoot validates the PagePrimaryExactRoot published for
// exact indexes carried as posting tiles on the ordered graph. The root is
// required exactly when an ordered primary declares indexes, and is forbidden
// otherwise.
func validateStateExactIndexRoot(root StateRoot, fileEnd uint64) error {
	ref := root.ExactIndexRoot
	required := root.PrimaryRoot != (PageRef{}) && root.IndexCount != 0
	if ref == (PageRef{}) {
		if required {
			return fmt.Errorf("%w: missing ordered-primary exact-index root", ErrInvalidWrite)
		}
		return nil
	}
	if !required {
		return fmt.Errorf("%w: unneeded ordered-primary exact-index root", ErrInvalidWrite)
	}
	bounds := PrimaryExactIndexBounds{
		StoreID: root.StoreID, Generation: root.Generation,
		FileEnd: fileEnd, NextLogicalID: root.NextLogicalID,
		AllocationQuantum: root.PageSize, MaxPageSize: root.MaxPageSize,
		IndexCount: root.IndexCount,
	}
	if ref.Kind != PagePrimaryExactRoot ||
		!validPrimaryExactRef(ref, PagePrimaryExactRoot, bounds) {
		return fmt.Errorf("%w: invalid ordered-primary exact-index root", ErrInvalidWrite)
	}
	return nil
}

func stateRootPageCatalogRun(
	root StateRoot,
) (FreeExtent, uint64, bool) {
	if root.PageCatalogBytes == 0 ||
		root.PageCatalogHead == (PageRef{}) {
		return FreeExtent{}, 0, false
	}
	segmentCount := pageCatalogSegmentCountFor(
		root.PageCatalogBytes, root.PageSize,
	)
	if segmentCount == 0 {
		return FreeExtent{}, 0, false
	}
	runLength := uint64(segmentCount) * uint64(root.PageSize)
	runEnd := root.PageCatalogHead.Offset + runLength
	logicalEnd := root.PageCatalogHead.LogicalID + uint64(segmentCount)
	if runEnd < root.PageCatalogHead.Offset ||
		logicalEnd < root.PageCatalogHead.LogicalID {
		return FreeExtent{}, 0, false
	}
	return FreeExtent{
		Offset: root.PageCatalogHead.Offset,
		Length: runLength,
	}, logicalEnd, true
}

// StateRootPageCatalogExtent returns the immutable physical catalog run
// published by root. Callers that replay or restore external free-space state
// use this value as FreeLogBounds.ProtectedExtent before admitting reusable
// extents.
func StateRootPageCatalogExtent(root StateRoot) (FreeExtent, bool) {
	extent, _, ok := stateRootPageCatalogRun(root)
	return extent, ok
}

func validateStatePageRef(ref PageRef, kind PageKind, required bool, root StateRoot, fileEnd uint64) error {
	if ref == (PageRef{}) {
		if required {
			return fmt.Errorf("%w: missing %d root", ErrInvalidWrite, kind)
		}
		return nil
	}
	pageSize := uint64(root.PageSize)
	layout, err := MutableStoreLayout(root.PageSize)
	if err != nil {
		return err
	}
	if ref.Kind != kind || ref.Length != root.PageSize ||
		ref.Generation == 0 || ref.Generation > root.Generation ||
		ref.LogicalID == 0 || ref.LogicalID >= root.NextLogicalID ||
		ref.Offset < layout.DataStart || ref.Offset%pageSize != 0 ||
		ref.Offset > maxSuperblockFileOffset || ref.Offset > fileEnd-pageSize {
		return fmt.Errorf("%w: invalid %d root reference", ErrInvalidWrite, kind)
	}
	return nil
}

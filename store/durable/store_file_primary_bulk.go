package durable

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// PrimaryBulkRecord is one key/document pair borrowed by CreateFromRecords for
// the duration of the call. The native durable bulk path validates,
// canonicalizes, sorts, and writes these rows directly; it does not construct
// an intermediate in-memory store.Table.
type PrimaryBulkRecord struct {
	Key   string
	Value []byte
}

// PrimaryBulkBytesRecord is the byte-native form of PrimaryBulkRecord. Both
// fields are borrowed for CreateFromByteRecords; no string conversion or key
// copy is required while the immutable graph is planned and staged.
type PrimaryBulkBytesRecord struct {
	Key   []byte
	Value []byte
}

// CreateFromRecords writes borrowed rows directly into the ordered durable
// primary graph. It is the native bulk-load entry point for callers that
// already own a complete batch. Inputs may be reused after the call returns.
func CreateFromRecords(
	input []PrimaryBulkRecord,
	file *os.File,
	options Options,
) (fileEnd int64, err error) {
	return createFromBorrowedRecords(input, nil, file, options)
}

// CreateFromByteRecords is CreateFromRecords without a string-shaped key
// boundary. Input bytes remain borrowed through the call and may be reused as
// soon as it returns.
func CreateFromByteRecords(
	input []PrimaryBulkBytesRecord,
	file *os.File,
	options Options,
) (fileEnd int64, err error) {
	return createFromBorrowedRecords(nil, input, file, options)
}

func createFromBorrowedRecords(
	recordsIn []PrimaryBulkRecord,
	byteRecordsIn []PrimaryBulkBytesRecord,
	file *os.File,
	options Options,
) (fileEnd int64, err error) {
	if file == nil {
		return 0, fmt.Errorf("vibedb: CreateFromRecords requires a non-nil file")
	}
	releaseNamespace, err := acquireCheckpointGroupGenericNamespace(file)
	if err != nil {
		return 0, err
	}
	defer releaseNamespace()
	if err := storeio.LockWriter(file); err != nil {
		return 0, err
	}
	defer func() {
		if unlockErr := unlockTableWriter(file); unlockErr != nil {
			err = errors.Join(err, unlockErr)
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() != 0 {
		return 0, ErrNotEmpty
	}
	if options.Table.Schema != nil {
		return 0, fmt.Errorf(
			"%w: schemas are not available in CreateFromRecords",
			ErrPrimaryCutoverUnsupported,
		)
	}
	requestedBuffers := options.BufferCount
	normalized, err := options.normalized()
	if err != nil {
		return 0, err
	}
	if normalized.OpaqueValues {
		return 0, fmt.Errorf(
			"%w: opaque values are not available in CreateFromRecords",
			ErrPrimaryCutoverUnsupported,
		)
	}
	if normalized.PageSize != 4096 ||
		normalized.MaxPageSize < storeio.GlobalTabletCatalogRootBytes {
		return 0, fmt.Errorf(
			"%w: CreateFromRecords requires 4 KiB pages and a 64 KiB maximum page",
			ErrPrimaryCutoverUnsupported,
		)
	}
	count := len(recordsIn)
	var source any = recordsIn
	if byteRecordsIn != nil {
		count = len(byteRecordsIn)
		source = byteRecordsIn
	}
	if count == 0 {
		return 0, fmt.Errorf(
			"%w: CreateFromRecords requires at least one document",
			ErrPrimaryCutoverUnsupported,
		)
	}
	maxKey := min(normalized.MaxKeyBytes, storeio.CommonPrimaryLeafMaxKeyBytes)
	maxDoc := normalized.MaxDocumentBytes
	maxInline := normalized.InlineValueBytes
	pooledRecords := acquireFileStoreBulkRecords(count)
	defer releaseFileStoreBulkRecords(pooledRecords)
	records := *pooledRecords
	if byteRecordsIn != nil {
		for i := range byteRecordsIn {
			key := byteRecordsIn[i].Key
			value := byteRecordsIn[i].Value
			if len(key) == 0 || len(key) > maxKey {
				return 0, ErrKeyTooLarge
			}
			if len(value) == 0 || len(value) > maxDoc {
				return 0, ErrDocumentTooLarge
			}
			if len(value) > maxInline {
				return 0, ErrPrimaryCutoverUnsupported
			}
			records[i] = storeio.BorrowPrimaryGraphRecord(key, value)
		}
	} else {
		for i := range recordsIn {
			key := recordsIn[i].Key
			value := recordsIn[i].Value
			if len(key) == 0 || len(key) > maxKey {
				return 0, ErrKeyTooLarge
			}
			if len(value) == 0 || len(value) > maxDoc {
				return 0, ErrDocumentTooLarge
			}
			if len(value) > maxInline {
				return 0, ErrPrimaryCutoverUnsupported
			}
			records[i] = storeio.PrimaryGraphRecord{
				Key: key, Value: byteview.String(value),
			}
		}
	}
	if err := sortPrimaryBulkRecords(records); err != nil {
		return 0, err
	}
	return createFromPrimaryGraphRecords(
		records, source, file, normalized, requestedBuffers,
	)
}

// CreateFromPrimary writes one immutable ordered primary graph and publishes it
// through StateRoot.PrimaryRoot. The
// resulting table supports point reads, snapshots, and serialized
// Put/Delete through the ordered-primary COW path.
//
// Exact indexes are built as posting tiles beside the ordered primary. Every
// document is canonicalized once and every leaf uses the compact stripe
// grammar. Schemas and overflow values are not implemented by this entry;
// create an empty table with Create and load it through Put when required.
func CreateFromPrimary(
	collection *store.Table,
	file *os.File,
	options Options,
) (fileEnd int64, err error) {
	if collection == nil || file == nil {
		return 0, fmt.Errorf(
			"vibedb: CreateFromPrimary requires non-nil table and file",
		)
	}
	releaseNamespace, err := acquireCheckpointGroupGenericNamespace(file)
	if err != nil {
		return 0, err
	}
	defer releaseNamespace()
	if err := storeio.LockWriter(file); err != nil {
		return 0, err
	}
	defer func() {
		if unlockErr := unlockTableWriter(file); unlockErr != nil {
			err = errors.Join(err, unlockErr)
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() != 0 {
		return 0, ErrNotEmpty
	}
	if options.Table.Schema != nil {
		return 0, fmt.Errorf(
			"%w: schemas are not available in CreateFromPrimary",
			ErrPrimaryCutoverUnsupported,
		)
	}
	requestedBuffers := options.BufferCount
	normalized, err := options.normalized()
	if err != nil {
		return 0, err
	}
	if normalized.OpaqueValues {
		return 0, fmt.Errorf(
			"%w: opaque values are not available in CreateFromPrimary",
			ErrPrimaryCutoverUnsupported,
		)
	}
	if normalized.PageSize != 4096 ||
		normalized.MaxPageSize < storeio.GlobalTabletCatalogRootBytes {
		return 0, fmt.Errorf(
			"%w: CreateFromPrimary requires 4 KiB pages and a 64 KiB maximum page",
			ErrPrimaryCutoverUnsupported,
		)
	}

	var (
		source        *store.State
		pooledRecords *[]storeio.PrimaryGraphRecord
		records       []storeio.PrimaryGraphRecord
	)
	err = collection.WithBulkSnapshot(func(snapshot *store.State) error {
		source = snapshot
		var collectErr error
		pooledRecords, collectErr = collectFileStoreBulkRecords(snapshot, normalized)
		if collectErr != nil {
			return collectErr
		}
		records = *pooledRecords
		return sortPrimaryBulkRecords(records)
	})
	if pooledRecords != nil {
		defer releaseFileStoreBulkRecords(pooledRecords)
	}
	if err != nil {
		return 0, err
	}
	if len(records) == 0 {
		return 0, fmt.Errorf(
			"%w: CreateFromPrimary requires at least one document",
			ErrPrimaryCutoverUnsupported,
		)
	}
	return createFromPrimaryGraphRecords(
		records, source, file, normalized, requestedBuffers,
	)
}

// Test seams for offline-verification tests that need an exact index which
// disagrees with its rows. Both are nil/false in production.
var (
	// primaryBulkTestExactInput replaces the rows and placements the exact
	// index build sees; the primary graph is still built from the real rows.
	primaryBulkTestExactInput func(
		[]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement,
	) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement)
	// primaryBulkTestSkipUnique admits duplicate unique terms.
	primaryBulkTestSkipUnique bool
)

func createFromPrimaryGraphRecords(
	records []storeio.PrimaryGraphRecord,
	source any,
	file *os.File,
	normalized normalizedFileStoreOptions,
	requestedBuffers int,
) (int64, error) {
	// Canonicalize every document once, up front, so the leaf encoder, exact
	// index term derivation, and every later read observe exactly one spelling.
	if err := canonicalizePrimaryBulkRecords(
		records, normalized.Table.IndexOptions,
		normalized.MaxDocumentBytes, normalized.InlineValueBytes,
	); err != nil {
		return 0, err
	}
	if !primaryBulkTestSkipUnique {
		if err := validatePrimaryBulkUnique(records, normalized); err != nil {
			return 0, err
		}
	}
	storeID := primaryBulkStoreID(records, normalized)
	placed := len(normalized.indexes) != 0
	primaryPlan, err := storeio.PlanPrimaryGraphSummarized(
		storeID, records, placed, normalized.skipIndexes,
	)
	if err != nil {
		return 0, err
	}
	defer primaryPlan.Release()
	primaryPageCount := primaryPlan.PageCount()
	pageCount := primaryPageCount
	if placed {
		// The spanned exact indexes stage one page per cutter-emitted term
		// leaf plus each index's catalog and the shared root; the bound is
		// computed by planning the leaves and running the real cutter over
		// simulated posting tiles, so the single transaction that stages the
		// graph and every exact-index page together reserves a count that can
		// never under-provision (see primaryExactIndexPageBound).
		spans, spanErr := primaryPlan.LeafSpans()
		if spanErr != nil {
			return 0, spanErr
		}
		exactPageBound, boundErr := primaryExactIndexPageBound(
			storeID, records, spans, normalized.indexes,
			uint32(normalized.MaxPageSize),
		)
		if boundErr != nil {
			return 0, boundErr
		}
		pageCount += exactPageBound
	}
	bufferCount := pageCount + 1
	if requestedBuffers != 0 {
		if requestedBuffers <= pageCount {
			return 0, fmt.Errorf(
				"%w: CreateFromPrimary needs at least %d commit buffers",
				ErrPrimaryCutoverUnsupported, pageCount+1,
			)
		}
		// BufferCount sizes the long-lived mutation committer. This committer
		// publishes exactly one fully planned transaction and closes, so retaining
		// caller surplus cannot increase concurrency or absorb a later batch.
		// Keep the explicit under-provision check, but stage only the exact graph.
	}
	if bufferCount > 1<<15 {
		return 0, fmt.Errorf(
			"%w: ordered primary graph needs %d transaction pages",
			ErrPrimaryCutoverUnsupported, pageCount,
		)
	}

	layout, err := storeio.MutableStoreLayout(uint32(normalized.PageSize))
	if err != nil {
		return 0, err
	}
	catalog, err := planFilePageCatalog(
		normalized.pageCatalog, storeID, 1,
		uint32(normalized.PageSize), layout.DataStart,
		storeio.PrimaryFirstDynamicLogicalID,
	)
	if err != nil {
		return 0, err
	}

	committer, err := storeio.NewCommitter(
		file,
		storeio.DeviceOptions{
			Backend:     storeio.Backend(normalized.Backend),
			BufferCount: bufferCount,
			BufferSize:  max(normalized.MaxPageSize, os.Getpagesize()),
			QueueDepth:  bufferCount,
			CheckpointSync: storeio.CheckpointSync(
				normalized.CheckpointStrength,
			),
		},
		storeio.CommitterOptions{
			QueueSlots: 1, MaxPagesPerBatch: pageCount, GroupLimit: 1,
		},
	)
	if err != nil {
		return 0, err
	}
	tx, err := storeio.BeginWriteTransaction(
		committer, nil, pageCount,
		storeio.WriteTransactionOptions{
			StoreID: storeID, Generation: 1,
			PageSize:               uint32(normalized.PageSize),
			FileEnd:                catalog.fileEnd,
			PhysicalHighWaterBytes: normalized.PhysicalCapacityBytes,
			NextLogicalID:          catalog.nextID,
		},
	)
	if err != nil {
		_ = committer.Close()
		return 0, err
	}
	var placements []storeio.PrimaryGraphPlacement
	var primaryRoot storeio.PageRef
	if !placed {
		primaryRoot, err = storeio.BuildPlannedPrimaryGraph(
			tx, &primaryPlan, nil,
		)
	} else {
		placements = make([]storeio.PrimaryGraphPlacement, len(records))
		primaryRoot, err = storeio.BuildPlannedPrimaryGraph(
			tx, &primaryPlan, placements,
		)
	}
	if err != nil {
		_ = tx.Abort()
		_ = committer.Close()
		return 0, err
	}
	exactRecords, exactPlacements := records, placements
	if primaryBulkTestExactInput != nil {
		exactRecords, exactPlacements = primaryBulkTestExactInput(
			records, placements,
		)
	}
	exactIndexRoot, err := buildPrimaryExactIndexes(
		tx, exactRecords, exactPlacements, normalized.indexes,
		uint32(normalized.PageSize), uint32(normalized.MaxPageSize),
	)
	runtime.KeepAlive(source)
	if err != nil {
		_ = tx.Abort()
		_ = committer.Close()
		return 0, err
	}
	root := storeio.StateRoot{
		StoreID: storeID, Generation: 1,
		PageSize:         uint32(normalized.PageSize),
		DocumentCount:    uint64(len(records)),
		NextLogicalID:    tx.NextLogicalID(),
		IndexCount:       uint32(len(normalized.indexes)),
		IndexCatalogHash: normalized.indexCatalogHash,
		IndexMaxDepth: uint32(max(
			normalized.Table.IndexOptions.MaxDepth, 0,
		)),
		MaxKeyBytes:           uint32(normalized.MaxKeyBytes),
		InlineValueBytes:      uint32(normalized.InlineValueBytes),
		MaxDocumentBytes:      uint32(normalized.MaxDocumentBytes),
		PhysicalCapacityBytes: normalized.PhysicalCapacityBytes,
		PrimaryRoot:           primaryRoot,
		ExactIndexRoot:        exactIndexRoot,
	}
	root.Options = fileStoreTableOptionFlags(
		normalized.Table, len(normalized.SkipIndexes) != 0,
		len(normalized.tinIndexes) != 0, normalized.OpaqueValues,
	)
	if normalized.MaterializationDamageGranule != 0 {
		root.Options |= storeio.StateOptionCanonicalMaterialization
		root.MaterializationDamageGranule =
			uint32(normalized.MaterializationDamageGranule)
	}
	if err := catalog.apply(
		&root, uint32(normalized.MaxPageSize),
	); err != nil {
		_ = tx.Abort()
		_ = committer.Close()
		return 0, err
	}
	// Every graph and index page is staged only in committer memory up to this
	// point. Provision the exact final main-file prefix before writing the
	// catalog or allowing PublishInline to issue its first data write.
	physicalEnd := tx.FileEnd()
	if normalized.PhysicalCapacityBytes != 0 {
		if physicalEnd > normalized.PhysicalCapacityBytes {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, fmt.Errorf(
				"%w: bulk build needs=%d ceiling=%d",
				ErrPhysicalCapacity, physicalEnd,
				normalized.PhysicalCapacityBytes,
			)
		}
		if err := fileStoreCapacityOps.allocate(
			file, 0, int64(physicalEnd),
		); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, fmt.Errorf(
				"%w: strictly allocate bulk main file: %w",
				ErrPhysicalCapacity, err,
			)
		}
		if err := fileStoreCapacityOps.sync(file); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, fmt.Errorf(
				"%w: sync strictly allocated bulk main file: %w",
				ErrPhysicalCapacity, err,
			)
		}
	} else if err := file.Truncate(int64(catalog.fileEnd)); err != nil {
		_ = tx.Abort()
		_ = committer.Close()
		return 0, err
	}
	if catalog.segments != 0 {
		scratch := make([]byte, normalized.PageSize)
		if err := catalog.write(
			file, catalog.fileEnd, catalog.nextID, scratch,
		); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, err
		}
		if err := pageio.DataSync(file); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, err
		}
	}
	// Mint the paired journal before the root that names it is published, so a
	// crash after the root is durable finds the journal file present.
	// DurabilitySync is journal-backed on the primary graph unconditionally — it
	// is how sync acknowledges — and explicit RecoveryJournal mode needs one for
	// per-mutation acknowledgement. Ordinary buffered-visible bulk stores defer
	// the sibling until their first valid mutation, preserving the compact
	// immutable/log-serving footprint. Async-visible never carries one.
	if normalized.Durability == DurabilitySync ||
		normalized.Durability == DurabilityBufferedVisible &&
			normalized.RecoveryJournal {
		var journalID [16]byte
		if _, err := rand.Read(journalID[:]); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, fmt.Errorf(
				"vibedb: mint recovery journal identity: %w", err)
		}
		if err := createSiblingRecoveryJournal(
			file.Name(),
			recoveryJournalHeaderFor(
				storeID, journalID, uint32(normalized.PageSize),
				normalized.MaxKeyBytes, normalized.InlineValueBytes,
				recoveryJournalInitialDocumentBytes(
					normalized.Durability,
					normalized.InlineValueBytes,
					normalized.MaxDocumentBytes,
				), 1,
				func() int {
					if normalized.Durability == DurabilityBufferedVisible &&
						!normalized.RecoveryJournal {
						return normalized.primaryUnifiedOverlayBytes
					}
					return 0
				}(), normalized.SealedRecoveryJournalBytes, normalized.PortableSealedCapacity,
			),
		); err != nil {
			_ = tx.Abort()
			_ = committer.Close()
			return 0, err
		}
		root.JournalID = journalID
	}
	if err := tx.PublishInline(
		root,
		storeio.NewInlineFreeDelta(storeio.PageRef{}, storeio.PageRef{}),
	); err != nil {
		_ = tx.Abort()
		_ = committer.Close()
		return 0, err
	}
	fileEnd := int64(tx.FileEnd())
	if err := committer.Wait(root.Generation); err != nil {
		_ = committer.Close()
		return 0, err
	}
	if err := committer.Close(); err != nil {
		return 0, err
	}
	return fileEnd, nil
}

// canonicalizePrimaryBulkRecords rewrites every record value to its vibejson
// canonical form. Already-canonical values — the steady state for
// engine-generated input — are left borrowed from the
// bulk snapshot; rewritten spellings live in one arena allocated lazily at the
// first rewrite. Only that cold path scans the remaining corpus to reserve raw
// bytes plus the possible expansion of raw U+2028/U+2029. This extra scan keeps
// the arena compact without moving earlier rewritten records or reserving each
// document's configured maximum. The pinned encoder preserves number spellings
// and otherwise only preserves or shrinks source bytes.
const maxCanonicalEntryPoolCap = 4096

var canonicalBulkEntryPool = memlife.NewPool[[]vibejson.IndexEntry](
	func() *[]vibejson.IndexEntry {
		entries := make([]vibejson.IndexEntry, 0, 128)
		return &entries
	},
	func(entries *[]vibejson.IndexEntry) bool {
		if cap(*entries) > maxCanonicalEntryPoolCap {
			*entries = nil
			return false
		}
		*entries = memlife.ReuseCap(*entries, maxCanonicalEntryPoolCap)
		return true
	},
)

func canonicalizePrimaryBulkRecords(
	records []storeio.PrimaryGraphRecord,
	indexOptions document.IndexOptions,
	maxDocumentBytes, inlineValueBytes int,
) error {
	var arena []byte
	var ws storeio.CanonicalWorkspace
	pooledEntries := canonicalBulkEntryPool.Get()
	entryStore := (*pooledEntries)[:0]
	defer func() {
		*pooledEntries = entryStore
		canonicalBulkEntryPool.Put(pooledEntries)
	}()
	for at := range records {
		raw := byteview.Bytes(records[at].Value)
		if len(raw) == 0 || len(raw) > maxDocumentBytes {
			return ErrDocumentTooLarge
		}
		if len(raw) > inlineValueBytes {
			return ErrPrimaryCutoverUnsupported
		}
		var index vibejson.Index
		for {
			var err error
			index, err = vibejson.BuildIndexOptions(
				raw, entryStore[:cap(entryStore)], indexOptions,
			)
			if err == nil {
				entryStore = index.Entries
				break
			}
			if !errors.Is(err, document.ErrIndexFull) {
				return err
			}
			grown := max(cap(entryStore)*2, 128)
			entryStore = make([]vibejson.IndexEntry, 0, grown)
		}
		if storeio.IndexIsCanonical(index, &ws) {
			continue
		}
		if arena == nil {
			total, err := primaryBulkCanonicalArenaBytes(records[at:])
			if err != nil {
				return err
			}
			arena = make([]byte, 0, total)
		}
		off := len(arena)
		out, err := storeio.AppendCanonicalIndexed(arena, index, &ws)
		if err != nil {
			return err
		}
		if cap(out) != cap(arena) {
			return fmt.Errorf(
				"vibedb: canonical bulk arena grew past its sized capacity",
			)
		}
		if len(out)-off > maxDocumentBytes {
			return ErrDocumentTooLarge
		}
		if len(out)-off > inlineValueBytes {
			return ErrPrimaryCutoverUnsupported
		}
		arena = out
		records[at].Value = byteview.String(arena[off:len(arena):len(arena)])
	}
	return nil
}

func primaryBulkCanonicalArenaBytes(records []storeio.PrimaryGraphRecord) (int, error) {
	var total int
	for _, record := range records {
		raw := byteview.Bytes(record.Value)
		separators := bytes.Count(raw, []byte{0xe2, 0x80, 0xa8}) +
			bytes.Count(raw, []byte{0xe2, 0x80, 0xa9})
		if separators > (math.MaxInt-len(raw))/3 {
			return 0, store.ErrTooLarge
		}
		bound := len(raw) + 3*separators
		if bound > math.MaxInt-total {
			return 0, store.ErrTooLarge
		}
		total += bound
	}
	return total, nil
}

// sortPrimaryBulkRecords establishes the exact ordering contract shared by
// Builder and the durable primary graph. Builder rejects the second occurrence
// at Append time; a bulk source that violates that invariant reports the same
// typed error after lexical sorting, before any page is allocated or written.
func sortPrimaryBulkRecords(records []storeio.PrimaryGraphRecord) error {
	slices.SortFunc(records, func(a, b storeio.PrimaryGraphRecord) int {
		return strings.Compare(a.Key, b.Key)
	})
	for at := 1; at < len(records); at++ {
		if records[at-1].Key == records[at].Key {
			return fmt.Errorf("%w %q", store.ErrDuplicateKey, records[at].Key)
		}
	}
	return nil
}

// primaryBulkStoreID makes an immutable primary build reproducible. The
// identity covers every byte that affects the ordered graph plus the durable
// table policy recorded in StateRoot. Operational read/cache/queue
// options deliberately do not perturb the file image.
func primaryBulkStoreID(
	records []storeio.PrimaryGraphRecord,
	options normalizedFileStoreOptions,
) [16]byte {
	hash := sha256.New()
	var buf [4096]byte
	pos := 0
	flush := func() {
		if pos > 0 {
			_, _ = hash.Write(buf[:pos])
			pos = 0
		}
	}
	writeBytes := func(p []byte) {
		if len(p) <= len(buf)-pos {
			pos += copy(buf[pos:], p)
			return
		}
		flush()
		if len(p) >= len(buf) {
			_, _ = hash.Write(p)
			return
		}
		pos = copy(buf[:], p)
	}
	writeUint64 := func(value uint64) {
		if len(buf)-pos < 8 {
			flush()
		}
		binary.LittleEndian.PutUint64(buf[pos:], value)
		pos += 8
	}
	writeBytes([]byte("vibejson unified primary bulk v0\x00"))
	writeUint64(uint64(options.PageSize))
	writeUint64(uint64(options.MaxPageSize))
	writeUint64(uint64(options.MaterializationDamageGranule))
	writeUint64(options.PhysicalCapacityBytes)
	writeUint64(uint64(max(options.Table.IndexOptions.MaxDepth, 0)))
	writeUint64(uint64(options.MaxKeyBytes))
	writeUint64(uint64(options.InlineValueBytes))
	writeUint64(uint64(options.MaxDocumentBytes))
	writeUint64(uint64(fileStoreTableOptionFlags(
		options.Table, len(options.SkipIndexes) != 0,
		len(options.tinIndexes) != 0, options.OpaqueValues,
	)))
	// The canonical index catalog is part of the immutable file image: a build
	// with different indexes must produce a different identity. indexCatalogHash
	// is the deterministic FNV of the canonical alias names and paths, so it
	// makes the identity index-aware without re-walking the definitions here.
	writeUint64(uint64(len(options.indexes)))
	writeUint64(options.indexCatalogHash)
	writeUint64(uint64(len(records)))
	for _, record := range records {
		key := byteview.Bytes(record.Key)
		val := byteview.Bytes(record.Value)
		writeUint64(uint64(len(key)))
		writeBytes(key)
		writeUint64(uint64(len(val)))
		writeBytes(val)
	}
	flush()
	var sumBuf [sha256.Size]byte
	sum := hash.Sum(sumBuf[:0])
	var storeID [16]byte
	copy(storeID[:], sum)
	if storeID == ([16]byte{}) {
		storeID[0] = 1
	}
	return storeID
}

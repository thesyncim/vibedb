package durable

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// compileFileTinDefinition validates one USING tin definition for the
// durable catalog: a name, exactly one compilable path, no uniqueness.
// It mirrors store.CompileTinDefinition's contract without adopting its
// in-memory build; durable postings are a later slice.
func compileFileTinDefinition(
	definition store.IndexDefinition,
) (storeio.PageCatalogTinIndex, error) {
	if definition.Name == "" {
		return storeio.PageCatalogTinIndex{}, fmt.Errorf(
			"%w: name is empty", store.ErrIndexDefinition,
		)
	}
	if len(definition.Paths) != 1 {
		return storeio.PageCatalogTinIndex{}, fmt.Errorf(
			"%w: tin indexes exactly one path, got %d",
			store.ErrIndexDefinition, len(definition.Paths),
		)
	}
	if definition.Unique {
		return storeio.PageCatalogTinIndex{}, fmt.Errorf(
			"%w: tin indexes do not support UNIQUE", store.ErrIndexDefinition,
		)
	}
	path := strings.Clone(definition.Paths[0])
	if _, err := vibejson.CompilePointer(path); err != nil {
		return storeio.PageCatalogTinIndex{}, fmt.Errorf(
			"%w: path: %v", store.ErrIndexDefinition, err,
		)
	}
	return storeio.PageCatalogTinIndex{
		Name: strings.Clone(definition.Name), Path: path,
	}, nil
}

const (
	// Physical index IDs are encoded into a uint64 bitmap by the packed
	// scalar-group catalog. Logical names do not consume a bit: aliases resolve
	// to the canonical physical definition with the same ordered paths.
	fileStoreMaxPhysicalIndexes = 64
	// Logical aliases are memory-only catalog entries, but still need a finite
	// bound so an untrusted configuration cannot force unbounded compilation,
	// hashing, and lookup-map growth.
	fileStoreMaxLogicalIndexes = 4096

	// fileStoreExactStagePagesMin/Max bound the per-transaction staging
	// allowance for dirty spanned exact-index term leaves (see the
	// exactIndexPages derivation in normalized()). The allowance scales with
	// ResidentBytes — a quarter of residency at one MaxPageSize per leaf —
	// because the worst-case dirty transaction must remain resident; 256
	// leaves ≈ a full re-cut of a ~1M-posting index, far past what a bounded
	// overlay window can dirty.
	fileStoreExactStagePagesMin = 16
	fileStoreExactStagePagesMax = 256
)

func (o Options) normalized() (normalizedFileStoreOptions, error) {
	if err := o.normalizeRepresentation(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	if err := o.normalizeStorage(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	if err := o.normalizeLimits(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	if err := o.validateIO(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	normalized := normalizedFileStoreOptions{Options: o}
	catalog, err := o.canonicalCatalog()
	if err != nil {
		return normalizedFileStoreOptions{}, err
	}
	if err := normalized.compileCatalog(catalog); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	if err := normalized.sizeTransactions(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	normalized.sizeOverlay()
	if err := normalized.validateCapacity(); err != nil {
		return normalizedFileStoreOptions{}, err
	}
	return normalized, nil
}

func (o *Options) normalizeRepresentation() error {
	// Opening policy is not table state or an immutable format option.
	o.OpenWriterLockContext = nil
	o.OpenWriterLockDeadline = time.Time{}
	storeOptions, err := o.Table.Normalized()
	if err != nil {
		return err
	}
	o.Table = storeOptions
	if o.OpaqueValues &&
		(len(o.Indexes) != 0 || len(o.SkipIndexes) != 0 || len(o.ColumnarCols) != 0 ||
			o.Table.Schema != nil || o.Table.ShapeTapes ||
			o.Table.Postings || o.Table.ValueDict ||
			o.Table.IndexOptions.MaxDepth != 0 ||
			o.Table.IndexOptions.HashKeys) {
		return fmt.Errorf(
			"vibedb: opaque values cannot enable JSON schema, index, or representation options",
		)
	}
	if len(o.ColumnarCols) != 0 {
		if len(o.Indexes) != 0 || len(o.SkipIndexes) != 0 {
			return fmt.Errorf(
				"vibedb: columnar tables do not support local exact or skip indexes",
			)
		}
		cloned := make([]columnbatch.ColSpec, len(o.ColumnarCols))
		for i, spec := range o.ColumnarCols {
			if spec.Name == "" || !spec.Type.Valid() {
				return fmt.Errorf(
					"vibedb: invalid columnar column spec at ordinal %d", i,
				)
			}
			cloned[i] = spec
		}
		o.ColumnarCols = cloned
	}
	return nil
}

func (o *Options) normalizeStorage() error {
	if o.PageSize == 0 {
		o.PageSize = 4096
	}
	if o.PageSize != 4096 {
		// The ordered primary graph fixes the base page at 4096; leaf extents grow
		// to MaxPageSize but every tree/root/metadata page is exactly one base page.
		return ErrUnsupportedPageSize
	}
	if o.PhysicalCapacityBytes != 0 &&
		(o.PhysicalCapacityBytes > math.MaxInt64 ||
			o.PhysicalCapacityBytes%uint64(o.PageSize) != 0) {
		return fmt.Errorf(
			"%w: PhysicalCapacityBytes must be page aligned and representable",
			ErrPhysicalCapacity,
		)
	}
	if o.PhysicalCapacityBytes != 0 {
		layout, layoutErr := storeio.MutableStoreLayout(uint32(o.PageSize))
		if layoutErr != nil || o.PhysicalCapacityBytes < layout.DataStart {
			return fmt.Errorf(
				"%w: PhysicalCapacityBytes is smaller than the Store prefix",
				ErrPhysicalCapacity,
			)
		}
		// Sealed capacity serves rooted copy-on-write only. Deferred
		// canonical/journal acknowledgements can require more than one replay-time
		// checkpoint window when an opener selects smaller runtime batch arenas;
		// without a persisted physical-suffix certificate they are not safe to
		// serve.
		if o.Durability != DurabilityAsyncVisible || o.RecoveryJournal ||
			o.MaterializationDamageGranule != 0 {
			return fmt.Errorf(
				"%w: sealed physical capacity requires rooted DurabilityAsyncVisible without a recovery journal or canonical materialization",
				ErrPhysicalCapacity,
			)
		}
	}
	if o.PortableSealedCapacity && o.SealedRecoveryJournalBytes == 0 {
		return fmt.Errorf("%w: portable capacity requires a sealed journal", ErrSealedJournalCapacity)
	}
	if o.SealedRecoveryJournalBytes != 0 &&
		(o.SealedRecoveryJournalBytes > storeio.RecoveryJournalMaxCapacityBytes ||
			o.SealedRecoveryJournalBytes%storeio.RecoveryJournalMinSectorSize != 0 ||
			o.Durability != DurabilitySync) {
		return fmt.Errorf(
			"%w: sealed recovery journal requires synchronous durability and a bounded sector-aligned capacity",
			ErrSealedJournalCapacity,
		)
	}
	return nil
}

func (o *Options) normalizeLimits() error {
	if o.MaxPageSize == 0 {
		o.MaxPageSize = 64 << 10
	}
	if o.ResidentBytes == 0 {
		o.ResidentBytes = 64 << 20
	}
	if o.ReadConcurrency == 0 {
		o.ReadConcurrency = 4
	}
	if o.PrefetchQueue == 0 {
		o.PrefetchQueue = 64
	}
	if o.ReadQueueDepth == 0 {
		o.ReadQueueDepth = o.PrefetchQueue
	}
	if o.MaxKeyBytes == 0 {
		o.MaxKeyBytes = 256
	}
	if o.MaxDocumentBytes == 0 {
		o.MaxDocumentBytes = 4 << 20
	}
	if o.InlineValueBytes == 0 {
		o.InlineValueBytes = min(
			o.PageSize-primaryOverflowPageOverhead, o.MaxDocumentBytes,
		)
	}
	if o.MaxSnapshotLeases == 0 {
		o.MaxSnapshotLeases = 1024
	}
	if o.MaxRetiredExtents == 0 {
		o.MaxRetiredExtents = 1 << 16
	}
	if o.MaxRetiredExtents < 1 || o.MaxRetiredExtents > 1<<24 {
		return fmt.Errorf(
			"vibedb: table MaxRetiredExtents must be between 1 and %d",
			1<<24,
		)
	}
	if o.MaxBatchDocuments == 0 {
		o.MaxBatchDocuments = store.MaxChunkDocuments
	}
	if o.MaxBatchDocuments < 1 {
		return fmt.Errorf("vibedb: table MaxBatchDocuments must be positive")
	}
	batchKeyBytes, batchKeyBytesOK := fileStoreCheckedMul(
		o.MaxBatchDocuments, o.MaxKeyBytes,
	)
	minBatchBytes, minBatchBytesOK := fileStoreCheckedAdd(
		o.MaxDocumentBytes, batchKeyBytes,
	)
	if !batchKeyBytesOK || !minBatchBytesOK {
		return fmt.Errorf("vibedb: table batch byte bound overflows")
	}
	if o.MaxBatchBytes == 0 {
		valueBytes := defaultBatchValueBytes
		valueBytes = min(valueBytes, fileStoreSaturatingMul(
			o.MaxBatchDocuments, o.MaxDocumentBytes,
		))
		o.MaxBatchBytes = fileStoreSaturatingAdd(
			batchKeyBytes, max(o.MaxDocumentBytes, valueBytes),
		)
	}
	if o.MaxBatchBytes < minBatchBytes {
		return fmt.Errorf(
			"vibedb: table MaxBatchBytes must hold one maximum document and every batch key",
		)
	}
	if o.SealedRecoveryJournalBytes != 0 {
		if o.MaxBatchBytes > math.MaxInt-storeio.RecoveryConditionalHeaderSize {
			return fmt.Errorf(
				"%w: conditional journal record bound overflows",
				ErrSealedJournalCapacity,
			)
		}
		required := storeio.RecoveryBatchRecordPaddedSizeForPayload(
			storeio.RecoveryJournalMinSectorSize,
			o.MaxBatchDocuments,
			o.MaxBatchBytes+storeio.RecoveryConditionalHeaderSize,
		)
		if required <= 0 || uint64(required) > o.SealedRecoveryJournalBytes {
			return fmt.Errorf(
				"%w: largest conditional batch needs=%d capacity=%d",
				ErrSealedJournalCapacity, required,
				o.SealedRecoveryJournalBytes,
			)
		}
	}
	return nil
}

func (o *Options) validateIO() error {
	if o.Backend > BackendIOUring || o.ReadMode > ReadDirectRequire ||
		o.WriteMode > WriteDirectRequire ||
		o.Durability > DurabilityBufferedVisible ||
		o.CheckpointStrength > CheckpointFilesystem ||
		o.CheckpointStrength == CheckpointFilesystem &&
			(o.Durability != DurabilityBufferedVisible ||
				o.Backend != BackendPortable ||
				o.WriteMode != WriteBuffered) ||
		o.CommitCoalesce < 0 || o.CommitCoalesce > time.Second ||
		o.MaxPageSize < o.PageSize || o.MaxPageSize&(o.MaxPageSize-1) != 0 || o.MaxPageSize%o.PageSize != 0 ||
		o.MaxKeyBytes < 1 ||
		o.MaxKeyBytes > storeio.CommonPrimaryLeafMaxKeyBytes ||
		o.InlineValueBytes < 1 || o.MaxDocumentBytes < 1 ||
		o.InlineValueBytes > o.MaxDocumentBytes ||
		uint64(o.MaxPageSize) > uint64(storeio.MaxPhysicalPageSize) ||
		uint64(o.MaxKeyBytes) > math.MaxUint32 ||
		uint64(o.InlineValueBytes) > math.MaxUint32 ||
		uint64(o.MaxDocumentBytes) > math.MaxUint32 ||
		o.MaterializationDamageGranule < 0 ||
		o.Durability == DurabilityBufferedVisible &&
			o.MaterializationDamageGranule != 0 ||
		o.MaterializationDamageGranule != 0 &&
			(o.MaterializationDamageGranule < storeio.MaterializationJournalMinSectorSize ||
				o.MaterializationDamageGranule&(o.MaterializationDamageGranule-1) != 0 ||
				o.MaterializationDamageGranule > storeio.MaterializationJournalMaxData ||
				o.PageSize%o.MaterializationDamageGranule != 0 ||
				o.WriteMode != WriteBuffered) ||
		o.ReadConcurrency < 1 || o.ReadConcurrency > 32768 ||
		o.ReadQueueDepth < 1 || o.ReadQueueDepth > 32768 ||
		o.PrefetchQueue < 1 || o.PrefetchQueue > 32768 ||
		o.QueueSlots < 0 || o.QueueSlots > 1<<16 {
		return fmt.Errorf(
			"vibedb: invalid Store page, key, value, backend, durability, checkpoint, or read option",
		)
	}
	return nil
}

func (o *Options) canonicalCatalog() (*storeio.CanonicalPageCatalog, error) {
	if len(o.Indexes) > fileStoreMaxLogicalIndexes {
		return nil, fmt.Errorf(
			"%w: table supports at most %d logical index names",
			store.ErrIndexDefinition, fileStoreMaxLogicalIndexes,
		)
	}
	if len(o.SkipIndexes) > storeio.PageCatalogMaxSkipIndexes {
		return nil, fmt.Errorf(
			"vibedb: table supports at most %d skip indexes",
			storeio.PageCatalogMaxSkipIndexes,
		)
	}
	inputSkipPaths := make([]string, len(o.SkipIndexes))
	for i, path := range o.SkipIndexes {
		owned := strings.Clone(path)
		if _, compileErr := vibejson.CompilePointer(owned); compileErr != nil {
			return nil, fmt.Errorf(
				"%w: skip path %d: %v", store.ErrIndexDefinition, i, compileErr,
			)
		}
		inputSkipPaths[i] = owned
	}
	inputIndexes := make([]storeio.PageCatalogIndex, 0, len(o.Indexes))
	inputTin := make([]storeio.PageCatalogTinIndex, 0, len(o.Indexes))
	seenIndexes := bytemap.NewSet(len(o.Indexes))
	for _, definition := range o.Indexes {
		if !seenIndexes.AddString(definition.Name) {
			return nil, store.ErrIndexExists
		}
		if definition.Kind == store.IndexTin {
			tin, tinErr := compileFileTinDefinition(definition)
			if tinErr != nil {
				return nil, tinErr
			}
			inputTin = append(inputTin, tin)
			continue
		}
		exact, compileErr := store.CompileExactIndex(definition)
		if compileErr != nil {
			return nil, compileErr
		}
		inputIndexes = append(inputIndexes, storeio.PageCatalogIndex{
			Name:   strings.Clone(definition.Name),
			Paths:  slices.Clone(exact.Specs[:exact.N]),
			Unique: definition.Unique,
		})
	}
	var catalogSchema *storeio.PageCatalogSchema
	if o.Table.Schema != nil {
		catalogSchema = pageCatalogSchema(o.Table.Schema.Definition())
		if schemaErr := validateFilePageCatalogSchema(catalogSchema); schemaErr != nil {
			return nil, fmt.Errorf(
				"%w: %v", store.ErrSchemaDefinition, schemaErr,
			)
		}
	}
	pageCatalog, catalogErr := storeio.BuildCanonicalPageCatalog(
		storeio.PageCatalogDefinition{
			Indexes: inputIndexes, TinIndexes: inputTin,
			SkipPaths: inputSkipPaths, Schema: catalogSchema,
		},
	)
	if catalogErr != nil {
		return nil, fmt.Errorf(
			"%w: %v", store.ErrIndexDefinition, catalogErr,
		)
	}
	return pageCatalog, nil
}

func (o *normalizedFileStoreOptions) compileCatalog(pageCatalog *storeio.CanonicalPageCatalog) error {
	canonical := pageCatalog.Definition()
	compiledSkipIndexes := make([]vibejson.CompiledPointer, len(canonical.SkipPaths))
	for i, path := range canonical.SkipPaths {
		pointer, compileErr := vibejson.CompilePointer(path)
		if compileErr != nil {
			return fmt.Errorf(
				"%w: canonical skip path %q: %v",
				store.ErrIndexDefinition, path, compileErr,
			)
		}
		compiledSkipIndexes[i] = pointer
	}
	o.SkipIndexes = slices.Clone(canonical.SkipPaths)
	compiled, aliasIDs, compileErr := compilePageCatalogExactIndexes(pageCatalog)
	if compileErr != nil {
		return compileErr
	}
	// Publish one immutable catalog. Cap the two sub-slices so append
	// cannot overwrite the adjacent definitions.
	catalogDefs := make([]store.IndexDefinition, len(canonical.Indexes)+len(canonical.TinIndexes))
	definitions := catalogDefs[:len(canonical.Indexes):len(canonical.Indexes)]
	var indexNameIDs *bytemap.Table[uint32]
	if len(canonical.Indexes) > 0 {
		indexNameIDs = bytemap.NewTable[uint32](len(canonical.Indexes))
	}
	uniqueIndexIDs := make([]uint32, 0, len(compiled))
	var uniqueIndexSeen [fileStoreMaxPhysicalIndexes]bool
	catalogHash := uint64(14695981039346656037)
	for i, alias := range canonical.Indexes {
		definitions[i] = store.IndexDefinition{
			Name: alias.Name, Paths: slices.Clone(alias.Paths),
			Unique: alias.Unique,
		}
		physicalID := aliasIDs[i]
		indexNameIDs.PutString(alias.Name, uint32(physicalID))
		if alias.Unique && !uniqueIndexSeen[physicalID] {
			uniqueIndexSeen[physicalID] = true
			uniqueIndexIDs = append(uniqueIndexIDs, uint32(physicalID))
		}
		catalogHash = fileIndexHashBytes(catalogHash, []byte(alias.Name))
		catalogHash = fileIndexHashBytes(
			catalogHash, []byte{0xff, byte(len(alias.Paths))},
		)
		if alias.Unique {
			// Preserve the historical non-unique hash spelling so existing
			// durable catalogs continue to reopen. Canonical catalog bytes remain
			// authoritative; this marker only gives unique aliases a distinct
			// root-level fast-rejection summary.
			catalogHash = fileIndexHashBytes(
				catalogHash, []byte{0x55, 0x4e, 0x51},
			)
		}
		for _, path := range alias.Paths {
			catalogHash = fileIndexHashBytes(catalogHash, []byte(path))
			catalogHash = fileIndexHashBytes(catalogHash, []byte{0})
		}
	}
	o.Indexes = definitions
	// Tin definitions persist in canonical catalog order beside the exact
	// aliases. The 0x54,0x49,0x4e marker keeps their hash domain disjoint
	// from exact aliases, schema, and skip paths.
	tinDefinitions := catalogDefs[len(definitions):]
	for i, tin := range canonical.TinIndexes {
		tinDefinitions[i] = store.IndexDefinition{
			Name: tin.Name, Paths: []string{tin.Path}, Kind: store.IndexTin,
		}
		catalogHash = fileIndexHashBytes(
			catalogHash, []byte{0x54, 0x49, 0x4e},
		)
		catalogHash = fileIndexHashBytes(catalogHash, []byte(tin.Name))
		catalogHash = fileIndexHashBytes(catalogHash, []byte{0})
		catalogHash = fileIndexHashBytes(catalogHash, []byte(tin.Path))
		catalogHash = fileIndexHashBytes(catalogHash, []byte{0})
	}
	if o.Table.Schema != nil {
		catalogHash = fileIndexHashBytes(
			catalogHash, []byte{0x53, 0x43, 0x48},
		)
		var identity [8]byte
		binary.LittleEndian.PutUint64(
			identity[:], o.Table.Schema.Hash,
		)
		catalogHash = fileIndexHashBytes(
			catalogHash, identity[:],
		)
	}
	for _, path := range o.SkipIndexes {
		catalogHash = fileIndexHashBytes(catalogHash, []byte{0x53, 0x4b, 0x50})
		catalogHash = fileIndexHashBytes(catalogHash, []byte(path))
		catalogHash = fileIndexHashBytes(catalogHash, []byte{0})
	}
	if len(compiled) == 0 && len(compiledSkipIndexes) == 0 &&
		len(tinDefinitions) == 0 && o.Table.Schema == nil {
		catalogHash = 0
	} else if catalogHash == 0 {
		// StateRoot reserves zero to mean that no exact catalog exists. FNV is
		// only a fast rejection key and an adversarial valid definition can
		// drive it to zero, so keep that sentinel out of the populated domain;
		// canonical bytes and their digest remain the authority.
		catalogHash = 1
	}
	o.pageCatalog = pageCatalog
	o.indexes = compiled
	o.tinIndexes = tinDefinitions
	o.snapshotDefinitions = catalogDefs
	o.indexNameIDs = indexNameIDs
	o.uniqueIndexIDs = uniqueIndexIDs
	o.skipIndexes = compiledSkipIndexes
	o.indexCatalogHash = catalogHash
	return nil
}

// compilePageCatalogExactIndexes compiles a canonical catalog's physical exact
// indexes in durable-ID order and maps each logical alias (in the catalog's
// Definition().Indexes order) to its physical ID. Runtime index IDs come from
// this order, never from caller alias order, so a zero-option reopen and the
// offline verifier read postings under the IDs that wrote them.
func compilePageCatalogExactIndexes(
	pageCatalog *storeio.CanonicalPageCatalog,
) ([]*store.ExactIndex, []int, error) {
	canonical := pageCatalog.Definition()
	physicalDefinitions := pageCatalog.PhysicalIndexes()
	if len(physicalDefinitions) > fileStoreMaxPhysicalIndexes {
		return nil, nil, fmt.Errorf(
			"%w: table supports at most %d distinct physical index definitions",
			store.ErrIndexDefinition, fileStoreMaxPhysicalIndexes,
		)
	}
	compiled := make([]*store.ExactIndex, len(physicalDefinitions))
	for physicalID, paths := range physicalDefinitions {
		name := ""
		for _, alias := range canonical.Indexes {
			if slices.Equal(alias.Paths, paths) {
				name = alias.Name
				break
			}
		}
		exact, err := store.CompileExactIndex(store.IndexDefinition{
			Name: name, Paths: paths,
		})
		if err != nil {
			return nil, nil, err
		}
		compiled[physicalID] = exact
	}
	aliasIDs := make([]int, len(canonical.Indexes))
	for i, alias := range canonical.Indexes {
		physicalID := -1
		for candidateID, paths := range physicalDefinitions {
			if slices.Equal(paths, alias.Paths) {
				physicalID = candidateID
				break
			}
		}
		if physicalID < 0 {
			return nil, nil, fmt.Errorf(
				"%w: missing canonical physical definition",
				store.ErrIndexDefinition,
			)
		}
		aliasIDs[i] = physicalID
	}
	return compiled, aliasIDs, nil
}

// validateFilePageCatalogSchema preserves the public error category at the
// boundary where a valid in-memory schema enters the narrower durable format.
// It mirrors the schema-only byte bounds without constructing and immediately
// discarding a second canonical image during Open.
func pageCatalogSchema(definition store.SchemaDefinition) *storeio.PageCatalogSchema {
	schema := &storeio.PageCatalogSchema{
		Root:   uint16(definition.Root),
		Fields: make([]storeio.PageCatalogSchemaField, len(definition.Fields)),
	}
	for i, field := range definition.Fields {
		schema.Fields[i] = storeio.PageCatalogSchemaField{
			Path: field.Path, Types: uint16(field.Types),
			Required: field.Required,
		}
	}
	return schema
}

func validateFilePageCatalogSchema(schema *storeio.PageCatalogSchema) error {
	if schema == nil {
		return nil
	}
	if len(schema.Fields) > storeio.PageCatalogMaxSchemaFields {
		return fmt.Errorf(
			"schema has %d fields, durable maximum is %d",
			len(schema.Fields), storeio.PageCatalogMaxSchemaFields,
		)
	}
	canonicalBytes := uint64(storeio.PageCatalogCanonicalHeaderSize) +
		uint64(len(schema.Fields))*6
	previous := ""
	for fieldIndex, field := range schema.Fields {
		if len(field.Path) > storeio.PageCatalogMaxStringBytes {
			return fmt.Errorf(
				"schema field %d path has %d bytes, durable maximum is %d",
				fieldIndex, len(field.Path), storeio.PageCatalogMaxStringBytes,
			)
		}
		prefix := 0
		for prefix < len(previous) && prefix < len(field.Path) &&
			previous[prefix] == field.Path[prefix] {
			prefix++
		}
		canonicalBytes += uint64(4 + len(field.Path) - prefix)
		previous = field.Path
	}
	if canonicalBytes > storeio.PageCatalogMaxCanonicalBytes {
		return fmt.Errorf(
			"durable schema image has %d bytes, maximum is %d",
			canonicalBytes, storeio.PageCatalogMaxCanonicalBytes,
		)
	}
	return nil
}

func fileIndexHashBytes(hash uint64, src []byte) uint64 {
	for _, value := range src {
		hash = (hash ^ uint64(value)) * 1099511628211
	}
	return hash
}

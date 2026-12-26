package storeio

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const (
	PageCatalogMaxIndexColumns    = 8
	PageCatalogMaxLogicalIndexes  = 4096
	PageCatalogMaxPhysicalIndexes = 64
	// PageCatalogMaxSkipIndexes bounds the compact min/max summaries carried by
	// every primary stripe. A small fixed ceiling keeps write amplification and
	// per-leaf metadata predictable; wider predicates can still use exact
	// indexes or residual scans.
	PageCatalogMaxSkipIndexes  = 8
	PageCatalogMaxSchemaFields = 4096
	// PageCatalogMaxTinIndexes bounds the versioned full-text definitions
	// carried beside the exact family. Tin records hold no postings yet;
	// they persist the declared name and path so a reopen advertises the
	// same catalog the writer published.
	PageCatalogMaxTinIndexes = 64
	// PageCatalogMaxUniqueStrings is the exact sum of every independently
	// addressable maximum: 4096 exact aliases, 64*8 physical paths, 8 skip
	// paths, 4096 schema fields, and 64 tin names plus 64 tin paths.
	PageCatalogMaxUniqueStrings  = 8840
	PageCatalogMaxStringBytes    = 1<<16 - 1
	PageCatalogMaxCanonicalBytes = 32 << 20
	PageCatalogDigestSize        = 16

	PageCatalogCanonicalHeaderSize      = 64
	PageCatalogSegmentPageSize          = uint32(4096)
	PageCatalogSegmentPayloadHeaderSize = 64
	PageCatalogSegmentDataCapacity      = int(PageCatalogSegmentPageSize) -
		PageHeaderSize - PageTrailerSize - PageCatalogSegmentPayloadHeaderSize

	pageCatalogCanonicalVersion = DevelopmentFormatVersion
	pageCatalogSegmentVersion   = DevelopmentFormatVersion
)

const (
	pageCatalogSchemaNull uint16 = 1 << iota
	pageCatalogSchemaBool
	pageCatalogSchemaNumber
	pageCatalogSchemaInteger
	pageCatalogSchemaString
	pageCatalogSchemaArray
	pageCatalogSchemaObject
)

const (
	PageCatalogSchemaNull    = pageCatalogSchemaNull
	PageCatalogSchemaBool    = pageCatalogSchemaBool
	PageCatalogSchemaNumber  = pageCatalogSchemaNumber
	PageCatalogSchemaInteger = pageCatalogSchemaInteger
	PageCatalogSchemaString  = pageCatalogSchemaString
	PageCatalogSchemaArray   = pageCatalogSchemaArray
	PageCatalogSchemaObject  = pageCatalogSchemaObject
	PageCatalogSchemaAny     = pageCatalogSchemaNull | pageCatalogSchemaBool |
		pageCatalogSchemaNumber | pageCatalogSchemaString |
		pageCatalogSchemaArray | pageCatalogSchemaObject

	pageCatalogSchemaKnown = PageCatalogSchemaAny | PageCatalogSchemaInteger
)

const (
	pageCatalogCanonicalSchema    = uint16(1)
	pageCatalogCanonicalSkipPaths = uint16(1 << 1)
	// pageCatalogCanonicalTinIndexes marks a trailing versioned tin
	// section. Binaries that predate the section reject the flag rather
	// than misreading the tail as a corrupt exact catalog.
	pageCatalogCanonicalTinIndexes = uint16(1 << 2)
	pageCatalogIndexUnique         = byte(1)
)

// pageCatalogTinEncodingVersion versions the tin record spelling itself:
// one name string, one path string, and the tokenizer contract that
// version implies. The decoder accepts exactly this version; a newer
// writer must bump it and older readers then refuse loudly.
const pageCatalogTinEncodingVersion = uint16(1)

// pageCatalogTinRecordSize is the fixed record width: name and path string
// IDs, the record encoding version, and a reserved zero.
const pageCatalogTinRecordSize = 8

var (
	pageCatalogCanonicalMagic = [8]byte{'S', 'J', 'C', 'A', 'T', 'C', '0', '0'}

	// ErrPageCatalogDefinition reports caller input that cannot have one
	// unambiguous durable meaning.
	ErrPageCatalogDefinition = errors.New("vibedb: invalid Store page catalog definition")
	// ErrPageCatalogCorrupt reports a checksum-valid catalog page or complete
	// chain that is malformed, non-canonical, out of bounds, or grafted from a
	// different Store image.
	ErrPageCatalogCorrupt = errors.New("vibedb: corrupt Store page catalog")
)

// PageCatalogIndex is one logical alias and its ordered physical exact-index
// columns. Several names with identical Paths share one physical definition.
type PageCatalogIndex struct {
	Name   string
	Paths  []string
	Unique bool
}

// PageCatalogSchemaField is one canonical RFC 6901 schema constraint.
type PageCatalogSchemaField struct {
	Path     string
	Types    uint16
	Required bool
}

// PageCatalogSchema is an optional schema. A nil schema means no schema;
// a non-nil zero value means an explicit SchemaAny root.
type PageCatalogSchema struct {
	Root   uint16
	Fields []PageCatalogSchemaField
}

// PageCatalogTinIndex is one declared full-text definition: its catalog
// name and the single text path it covers. Tin records carry no postings;
// the section exists so the catalog round-trips the declaration with a
// version stamp the future postings format can key off.
type PageCatalogTinIndex struct {
	Name string
	Path string
}

// PageCatalogDefinition is the complete configuration needed to reopen a
// Store without caller-supplied index or schema options.
type PageCatalogDefinition struct {
	Indexes    []PageCatalogIndex
	TinIndexes []PageCatalogTinIndex
	SkipPaths  []string
	Schema     *PageCatalogSchema
}

type pageCatalogPhysicalDefinition struct {
	paths []string
}

// CanonicalPageCatalog owns immutable canonical bytes and the corresponding
// value model. The byte image, not Digest, is the durable authority.
type CanonicalPageCatalog struct {
	canonical []byte
	digest    [PageCatalogDigestSize]byte
	indexes   []PageCatalogIndex
	tin       []PageCatalogTinIndex
	physical  []pageCatalogPhysicalDefinition
	skipPaths []string
	schema    *PageCatalogSchema
}

// CanonicalSize returns the exact number of authoritative catalog bytes.
func (c *CanonicalPageCatalog) CanonicalSize() int {
	if c == nil {
		return 0
	}
	return len(c.canonical)
}

// Digest returns the truncated SHA-256 fast-reject identity carried by every
// segment. Readers still reconstruct and validate the exact canonical bytes.
func (c *CanonicalPageCatalog) Digest() [PageCatalogDigestSize]byte {
	if c == nil {
		return [PageCatalogDigestSize]byte{}
	}
	return c.digest
}

// AppendCanonical appends the authoritative bytes without exposing mutable
// catalog-owned storage.
func (c *CanonicalPageCatalog) AppendCanonical(dst []byte) []byte {
	if c == nil {
		return dst
	}
	return append(dst, c.canonical...)
}

// Equal reports exact canonical-byte equality. Digest equality is only a
// cheap rejection before this comparison.
func (c *CanonicalPageCatalog) Equal(other *CanonicalPageCatalog) bool {
	if c == nil || other == nil {
		return c == other
	}
	return c.digest == other.digest && bytes.Equal(c.canonical, other.canonical)
}

// Definition returns an independent canonical declarative copy.
func (c *CanonicalPageCatalog) Definition() PageCatalogDefinition {
	if c == nil {
		return PageCatalogDefinition{}
	}
	out := PageCatalogDefinition{
		Indexes:    clonePageCatalogIndexes(c.indexes),
		TinIndexes: clonePageCatalogTinIndexes(c.tin),
		SkipPaths:  slices.Clone(c.skipPaths),
	}
	if c.schema != nil {
		out.Schema = &PageCatalogSchema{
			Root:   c.schema.Root,
			Fields: slices.Clone(c.schema.Fields),
		}
	}
	return out
}

// PhysicalIndexCount is the number of distinct physical exact-index layouts
// after alias deduplication.
func (c *CanonicalPageCatalog) PhysicalIndexCount() int {
	if c == nil {
		return 0
	}
	return len(c.physical)
}

// PhysicalIndexes returns independent ordered path vectors in their canonical
// durable-ID order. Runtime index IDs must be compiled from this order rather
// than caller alias order, or a zero-option reopen could reinterpret postings.
func (c *CanonicalPageCatalog) PhysicalIndexes() [][]string {
	if c == nil {
		return nil
	}
	out := make([][]string, len(c.physical))
	for i, definition := range c.physical {
		out[i] = slices.Clone(definition.paths)
	}
	return out
}

// SegmentCount returns the deterministic number of minimum-quantum pages
// required for this catalog.
func (c *CanonicalPageCatalog) SegmentCount() int {
	count, _ := c.SegmentCountFor(PageCatalogSegmentPageSize)
	return count
}

// SegmentCountFor returns the deterministic number of allocation-quantum
// pages required for this catalog. The bool is false for an invalid Store page
// size. An empty catalog needs zero segments at every valid page size.
func (c *CanonicalPageCatalog) SegmentCountFor(pageSize uint32) (int, bool) {
	capacity, ok := pageCatalogSegmentDataCapacity(pageSize)
	if !ok {
		return 0, false
	}
	if c == nil || len(c.canonical) == 0 {
		return 0, true
	}
	return (len(c.canonical) + capacity - 1) / capacity, true
}

// BuildCanonicalPageCatalog validates, owns, orders, deduplicates, front-codes,
// and encodes one definition. Caller order and nil versus empty slices do not
// affect the result.
func BuildCanonicalPageCatalog(
	definition PageCatalogDefinition,
) (*CanonicalPageCatalog, error) {
	normalized, physical, normalizedTin, err := normalizePageCatalogDefinition(definition)
	if err != nil {
		return nil, err
	}
	if len(normalized.Indexes) == 0 && len(normalizedTin) == 0 &&
		len(normalized.SkipPaths) == 0 && normalized.Schema == nil {
		return &CanonicalPageCatalog{}, nil
	}
	stringsTable, stringIDs, err := pageCatalogStrings(normalized, physical)
	if err != nil {
		return nil, err
	}
	stringBytes := 0
	previous := ""
	for _, value := range stringsTable {
		prefix := pageCatalogCommonPrefix(previous, value)
		stringBytes += 4 + len(value) - prefix
		previous = value
	}
	physicalBytes := 0
	for _, definition := range physical {
		physicalBytes += 2 + 2*len(definition.paths)
	}
	total64 := uint64(PageCatalogCanonicalHeaderSize) +
		uint64(stringBytes) + uint64(physicalBytes) +
		uint64(len(normalized.Indexes))*4 +
		uint64(len(normalized.SkipPaths))*2 +
		uint64(len(normalizedTin))*pageCatalogTinRecordSize
	if normalized.Schema != nil {
		total64 += uint64(len(normalized.Schema.Fields)) * 6
	}
	if total64 > PageCatalogMaxCanonicalBytes {
		return nil, fmt.Errorf(
			"%w: canonical image has %d bytes, maximum is %d",
			ErrPageCatalogDefinition, total64, PageCatalogMaxCanonicalBytes,
		)
	}
	canonical := make([]byte, int(total64))
	copy(canonical[0:8], pageCatalogCanonicalMagic[:])
	binary.LittleEndian.PutUint32(canonical[8:12], pageCatalogCanonicalVersion)
	binary.LittleEndian.PutUint16(canonical[12:14], PageCatalogCanonicalHeaderSize)
	flags := uint16(0)
	schemaFields := 0
	schemaRoot := uint16(0)
	if normalized.Schema != nil {
		flags |= pageCatalogCanonicalSchema
		schemaFields = len(normalized.Schema.Fields)
		schemaRoot = normalized.Schema.Root
	}
	if len(normalized.SkipPaths) != 0 {
		flags |= pageCatalogCanonicalSkipPaths
	}
	if len(normalizedTin) != 0 {
		flags |= pageCatalogCanonicalTinIndexes
	}
	binary.LittleEndian.PutUint16(canonical[14:16], flags)
	binary.LittleEndian.PutUint32(canonical[16:20], uint32(len(canonical)))
	binary.LittleEndian.PutUint32(canonical[20:24], uint32(len(stringsTable)))
	binary.LittleEndian.PutUint32(canonical[24:28], uint32(len(physical)))
	binary.LittleEndian.PutUint32(canonical[28:32], uint32(len(normalized.Indexes)))
	binary.LittleEndian.PutUint32(canonical[32:36], uint32(schemaFields))
	binary.LittleEndian.PutUint32(canonical[36:40], uint32(stringBytes))
	binary.LittleEndian.PutUint32(canonical[40:44], uint32(physicalBytes))
	binary.LittleEndian.PutUint16(canonical[44:46], schemaRoot)
	binary.LittleEndian.PutUint32(canonical[46:50], uint32(len(normalized.SkipPaths)))
	// The tin count and record version occupy formerly reserved header
	// bytes. Images written before the section exist read back as zero
	// here; images carrying a section fail a pre-section decoder on its
	// nonzero reserved bytes before any section math runs.
	binary.LittleEndian.PutUint32(canonical[50:54], uint32(len(normalizedTin)))
	if len(normalizedTin) != 0 {
		binary.LittleEndian.PutUint16(
			canonical[54:56], pageCatalogTinEncodingVersion,
		)
	}

	cursor := PageCatalogCanonicalHeaderSize
	previous = ""
	for _, value := range stringsTable {
		prefix := pageCatalogCommonPrefix(previous, value)
		suffix := value[prefix:]
		binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], uint16(prefix))
		binary.LittleEndian.PutUint16(canonical[cursor+2:cursor+4], uint16(len(suffix)))
		copy(canonical[cursor+4:], suffix)
		cursor += 4 + len(suffix)
		previous = value
	}
	lookup := func(s string) uint16 {
		id, _ := stringIDs.GetString(s)
		return id
	}
	for _, definition := range physical {
		canonical[cursor] = byte(len(definition.paths))
		cursor += 2
		for _, path := range definition.paths {
			binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], lookup(path))
			cursor += 2
		}
	}
	for _, index := range normalized.Indexes {
		physicalID := pageCatalogPhysicalIndex(physical, index.Paths)
		binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], lookup(index.Name))
		canonical[cursor+2] = byte(physicalID)
		if index.Unique {
			canonical[cursor+3] = pageCatalogIndexUnique
		}
		cursor += 4
	}
	for _, path := range normalized.SkipPaths {
		binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], lookup(path))
		cursor += 2
	}
	if normalized.Schema != nil {
		for _, field := range normalized.Schema.Fields {
			binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], lookup(field.Path))
			binary.LittleEndian.PutUint16(canonical[cursor+2:cursor+4], field.Types)
			if field.Required {
				canonical[cursor+4] = 1
			}
			cursor += 6
		}
	}
	for _, tin := range normalizedTin {
		binary.LittleEndian.PutUint16(canonical[cursor:cursor+2], lookup(tin.Name))
		binary.LittleEndian.PutUint16(canonical[cursor+2:cursor+4], lookup(tin.Path))
		binary.LittleEndian.PutUint16(
			canonical[cursor+4:cursor+6], pageCatalogTinEncodingVersion,
		)
		cursor += pageCatalogTinRecordSize
	}
	if cursor != len(canonical) {
		panic("page catalog size calculation disagrees with encoder")
	}
	return &CanonicalPageCatalog{
		canonical: canonical,
		digest:    pageCatalogDigest(canonical),
		indexes:   normalized.Indexes,
		tin:       normalizedTin,
		physical:  physical,
		skipPaths: normalized.SkipPaths,
		schema:    normalized.Schema,
	}, nil
}

// OpenCanonicalPageCatalog rejects any non-canonical byte spelling, even when
// it describes the same logical configuration.
func OpenCanonicalPageCatalog(src []byte) (*CanonicalPageCatalog, error) {
	if len(src) == 0 {
		return &CanonicalPageCatalog{}, nil
	}
	return openOwnedCanonicalPageCatalog(slices.Clone(src))
}

// openOwnedCanonicalPageCatalog validates and adopts canonical. Callers must
// not retain another mutable alias. The decoder checks every canonical
// ordering, identifier, reserved-byte, and section-tiling rule directly, so an
// already-owned image does not need a second encoded rebuild merely to compare
// it with itself.
func openOwnedCanonicalPageCatalog(
	canonical []byte,
) (*CanonicalPageCatalog, error) {
	if len(canonical) == 0 {
		return &CanonicalPageCatalog{}, nil
	}
	definition, physical, err := decodeCanonicalPageCatalog(canonical)
	if err != nil {
		return nil, err
	}
	return &CanonicalPageCatalog{
		canonical: canonical,
		digest:    pageCatalogDigest(canonical),
		indexes:   definition.Indexes,
		tin:       definition.TinIndexes,
		physical:  physical,
		skipPaths: definition.SkipPaths,
		schema:    definition.Schema,
	}, nil
}

func decodeCanonicalPageCatalog(
	src []byte,
) (PageCatalogDefinition, []pageCatalogPhysicalDefinition, error) {
	return decodeCanonicalPageCatalogDefinition(src)
}

func normalizePageCatalogDefinition(
	definition PageCatalogDefinition,
) (PageCatalogDefinition, []pageCatalogPhysicalDefinition, []PageCatalogTinIndex, error) {
	if len(definition.Indexes) > PageCatalogMaxLogicalIndexes {
		return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
			"%w: catalog count exceeds format limit", ErrPageCatalogDefinition,
		)
	}
	if len(definition.TinIndexes) > PageCatalogMaxTinIndexes {
		return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
			"%w: %d tin indexes, maximum is %d",
			ErrPageCatalogDefinition,
			len(definition.TinIndexes), PageCatalogMaxTinIndexes,
		)
	}
	indexes := make([]PageCatalogIndex, len(definition.Indexes))
	totalIndexPaths := 0
	var strBytes int
	for i, index := range definition.Indexes {
		if err := pageCatalogString(index.Name, false); err != nil {
			return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
				"%w: index %d name: %v", ErrPageCatalogDefinition, i, err,
			)
		}
		if len(index.Paths) == 0 || len(index.Paths) > PageCatalogMaxIndexColumns {
			return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
				"%w: index %q path count", ErrPageCatalogDefinition, index.Name,
			)
		}
		strBytes += len(index.Name)
		for pathIndex, path := range index.Paths {
			if err := pageCatalogPointer(path, true); err != nil {
				return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
					"%w: index %q path %d: %v",
					ErrPageCatalogDefinition, index.Name, pathIndex, err,
				)
			}
			strBytes += len(path)
		}
		totalIndexPaths += len(index.Paths)
	}
	var strArena strings.Builder
	if strBytes > 0 {
		strArena.Grow(strBytes)
	}
	for _, index := range definition.Indexes {
		strArena.WriteString(index.Name)
		for _, path := range index.Paths {
			strArena.WriteString(path)
		}
	}
	ownedStrings := strArena.String()
	var pathsArena []string
	if totalIndexPaths > 0 {
		pathsArena = make([]string, totalIndexPaths)
	}
	strCursor := 0
	pathCursor := 0
	for i, index := range definition.Indexes {
		name := ownedStrings[strCursor : strCursor+len(index.Name)]
		strCursor += len(index.Name)
		start := pathCursor
		for _, path := range index.Paths {
			pathsArena[pathCursor] = ownedStrings[strCursor : strCursor+len(path)]
			strCursor += len(path)
			pathCursor++
		}
		indexes[i] = PageCatalogIndex{
			Name:   name,
			Paths:  pathsArena[start:pathCursor:pathCursor],
			Unique: index.Unique,
		}
	}
	slices.SortFunc(indexes, func(a, b PageCatalogIndex) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i := 1; i < len(indexes); i++ {
		if indexes[i-1].Name == indexes[i].Name {
			return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
				"%w: duplicate index alias %q",
				ErrPageCatalogDefinition, indexes[i].Name,
			)
		}
	}

	physical := make([]pageCatalogPhysicalDefinition, len(indexes))
	for i, index := range indexes {
		physical[i] = pageCatalogPhysicalDefinition{paths: index.Paths}
	}
	slices.SortFunc(physical, comparePageCatalogPhysical)
	physical = slices.CompactFunc(physical, func(a, b pageCatalogPhysicalDefinition) bool {
		return comparePageCatalogPhysical(a, b) == 0
	})
	skipPaths, err := normalizePageCatalogSkipPaths(definition.SkipPaths)
	if err != nil {
		return PageCatalogDefinition{}, nil, nil, err
	}
	if len(physical) > PageCatalogMaxPhysicalIndexes {
		return PageCatalogDefinition{}, nil, nil, fmt.Errorf(
			"%w: %d physical indexes, maximum is %d",
			ErrPageCatalogDefinition, len(physical), PageCatalogMaxPhysicalIndexes,
		)
	}

	schema, err := normalizePageCatalogSchema(definition.Schema)
	if err != nil {
		return PageCatalogDefinition{}, nil, nil, err
	}
	tin, err := normalizePageCatalogTinIndexes(definition.TinIndexes, indexes)
	if err != nil {
		return PageCatalogDefinition{}, nil, nil, err
	}
	return PageCatalogDefinition{
		Indexes: indexes, TinIndexes: tin, SkipPaths: skipPaths, Schema: schema,
	}, physical, tin, nil
}

// normalizePageCatalogTinIndexes validates the tin family against the
// already-normalized exact aliases. Tin and exact share one catalog
// namespace — a tin name must not shadow an exact alias — while paths may
// overlap freely: the families answer different predicates over the same
// document. Each family keeps its own count budget, so maximum exact
// catalogs and maximum tin declarations compose.
func normalizePageCatalogTinIndexes(
	tin []PageCatalogTinIndex,
	indexes []PageCatalogIndex,
) ([]PageCatalogTinIndex, error) {

	out := make([]PageCatalogTinIndex, len(tin))
	for i, entry := range tin {
		if err := pageCatalogString(entry.Name, false); err != nil {
			return nil, fmt.Errorf(
				"%w: tin index %d name: %v", ErrPageCatalogDefinition, i, err,
			)
		}
		if err := pageCatalogPointer(entry.Path, true); err != nil {
			return nil, fmt.Errorf(
				"%w: tin index %q path: %v",
				ErrPageCatalogDefinition, entry.Name, err,
			)
		}
		out[i] = PageCatalogTinIndex{
			Name: strings.Clone(entry.Name), Path: strings.Clone(entry.Path),
		}
	}
	slices.SortFunc(out, func(a, b PageCatalogTinIndex) int {
		return strings.Compare(a.Name, b.Name)
	})
	for i := 1; i < len(out); i++ {
		if out[i-1].Name == out[i].Name {
			return nil, fmt.Errorf(
				"%w: duplicate tin index %q",
				ErrPageCatalogDefinition, out[i].Name,
			)
		}
	}
	for _, entry := range out {
		if _, found := slices.BinarySearchFunc(indexes, entry.Name, func(index PageCatalogIndex, name string) int {
			return strings.Compare(index.Name, name)
		}); found {
			return nil, fmt.Errorf(
				"%w: tin index %q shadows an exact alias",
				ErrPageCatalogDefinition, entry.Name,
			)
		}
	}
	return out, nil
}

func normalizePageCatalogSkipPaths(paths []string) ([]string, error) {
	if len(paths) > PageCatalogMaxSkipIndexes {
		return nil, fmt.Errorf(
			"%w: %d skip paths, maximum is %d",
			ErrPageCatalogDefinition, len(paths), PageCatalogMaxSkipIndexes,
		)
	}
	out := make([]string, len(paths))
	for i, path := range paths {
		if err := pageCatalogPointer(path, true); err != nil {
			return nil, fmt.Errorf(
				"%w: skip path %d: %v", ErrPageCatalogDefinition, i, err,
			)
		}
		out[i] = strings.Clone(path)
	}
	slices.Sort(out)
	for i := 1; i < len(out); i++ {
		if out[i-1] == out[i] {
			return nil, fmt.Errorf(
				"%w: duplicate skip path %q", ErrPageCatalogDefinition, out[i],
			)
		}
	}
	return out, nil
}

func normalizePageCatalogSchema(schema *PageCatalogSchema) (*PageCatalogSchema, error) {
	if schema == nil {
		return nil, nil
	}
	if len(schema.Fields) > PageCatalogMaxSchemaFields {
		return nil, fmt.Errorf(
			"%w: schema has too many fields", ErrPageCatalogDefinition,
		)
	}
	root := schema.Root
	if root == 0 {
		root = PageCatalogSchemaAny
	}
	if !validPageCatalogSchemaTypes(root) {
		return nil, fmt.Errorf(
			"%w: schema root types %#x", ErrPageCatalogDefinition, root,
		)
	}
	root = canonicalPageCatalogSchemaTypes(root)
	fields := make([]PageCatalogSchemaField, len(schema.Fields))
	var strBytes int
	for i, field := range schema.Fields {
		if err := pageCatalogPointer(field.Path, false); err != nil {
			return nil, fmt.Errorf(
				"%w: schema field %d: %v", ErrPageCatalogDefinition, i, err,
			)
		}
		if !validPageCatalogSchemaTypes(field.Types) {
			return nil, fmt.Errorf(
				"%w: schema field %q types %#x",
				ErrPageCatalogDefinition, field.Path, field.Types,
			)
		}
		strBytes += len(field.Path)
	}
	var strArena strings.Builder
	if strBytes > 0 {
		strArena.Grow(strBytes)
	}
	for _, field := range schema.Fields {
		strArena.WriteString(field.Path)
	}
	ownedStrings := strArena.String()
	strCursor := 0
	for i, field := range schema.Fields {
		path := ownedStrings[strCursor : strCursor+len(field.Path)]
		strCursor += len(field.Path)
		fields[i] = PageCatalogSchemaField{
			Path:     path,
			Types:    canonicalPageCatalogSchemaTypes(field.Types),
			Required: field.Required,
		}
	}
	slices.SortFunc(fields, func(a, b PageCatalogSchemaField) int {
		return strings.Compare(a.Path, b.Path)
	})
	for i := 1; i < len(fields); i++ {
		if fields[i-1].Path == fields[i].Path {
			return nil, fmt.Errorf(
				"%w: duplicate schema path %q",
				ErrPageCatalogDefinition, fields[i].Path,
			)
		}
	}
	return &PageCatalogSchema{Root: root, Fields: fields}, nil
}

func pageCatalogStrings(
	definition PageCatalogDefinition,
	physical []pageCatalogPhysicalDefinition,
) ([]string, *bytemap.Table[uint16], error) {
	capacity := len(definition.Indexes) + len(definition.TinIndexes)*2 + len(definition.SkipPaths)
	for _, entry := range physical {
		capacity += len(entry.paths)
	}
	if definition.Schema != nil {
		capacity += len(definition.Schema.Fields)
	}
	values := make([]string, 0, capacity)
	for _, index := range definition.Indexes {
		values = append(values, index.Name)
	}
	for _, tin := range definition.TinIndexes {
		values = append(values, tin.Name, tin.Path)
	}
	for _, entry := range physical {
		values = append(values, entry.paths...)
	}
	values = append(values, definition.SkipPaths...)
	if definition.Schema != nil {
		for _, field := range definition.Schema.Fields {
			values = append(values, field.Path)
		}
	}
	slices.Sort(values)
	values = slices.Compact(values)
	if len(values) > PageCatalogMaxUniqueStrings {
		return nil, nil, fmt.Errorf(
			"%w: %d unique strings, maximum is %d",
			ErrPageCatalogDefinition, len(values), PageCatalogMaxUniqueStrings,
		)
	}
	ids := bytemap.NewTable[uint16](len(values))
	for i, value := range values {
		ids.PutString(value, uint16(i))
	}
	return values, ids, nil
}

func decodeCanonicalPageCatalogDefinition(
	src []byte,
) (PageCatalogDefinition, []pageCatalogPhysicalDefinition, error) {
	if len(src) < PageCatalogCanonicalHeaderSize ||
		!bytes.Equal(src[0:8], pageCatalogCanonicalMagic[:]) ||
		binary.LittleEndian.Uint32(src[8:12]) != pageCatalogCanonicalVersion ||
		binary.LittleEndian.Uint16(src[12:14]) != PageCatalogCanonicalHeaderSize ||
		!allZero(src[56:PageCatalogCanonicalHeaderSize]) {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: canonical header", ErrPageCatalogCorrupt,
		)
	}
	flags := binary.LittleEndian.Uint16(src[14:16])
	total := binary.LittleEndian.Uint32(src[16:20])
	stringCount := binary.LittleEndian.Uint32(src[20:24])
	physicalCount := binary.LittleEndian.Uint32(src[24:28])
	aliasCount := binary.LittleEndian.Uint32(src[28:32])
	fieldCount := binary.LittleEndian.Uint32(src[32:36])
	stringBytes := binary.LittleEndian.Uint32(src[36:40])
	physicalBytes := binary.LittleEndian.Uint32(src[40:44])
	root := binary.LittleEndian.Uint16(src[44:46])
	skipCount := binary.LittleEndian.Uint32(src[46:50])
	tinCount := binary.LittleEndian.Uint32(src[50:54])
	tinVersion := binary.LittleEndian.Uint16(src[54:56])
	if flags&^(pageCatalogCanonicalSchema|pageCatalogCanonicalSkipPaths|pageCatalogCanonicalTinIndexes) != 0 ||
		total != uint32(len(src)) || len(src) > PageCatalogMaxCanonicalBytes ||
		stringCount > PageCatalogMaxUniqueStrings ||
		aliasCount > PageCatalogMaxLogicalIndexes ||
		physicalCount > PageCatalogMaxPhysicalIndexes ||
		fieldCount > PageCatalogMaxSchemaFields ||
		skipCount > PageCatalogMaxSkipIndexes ||
		tinCount > PageCatalogMaxTinIndexes ||
		(flags&pageCatalogCanonicalSkipPaths == 0) != (skipCount == 0) ||
		(flags&pageCatalogCanonicalTinIndexes == 0) != (tinCount == 0) ||
		(flags&pageCatalogCanonicalTinIndexes == 0) !=
			(tinVersion == 0) ||
		tinVersion != 0 && tinVersion != pageCatalogTinEncodingVersion ||
		flags&pageCatalogCanonicalSchema == 0 && (root != 0 || fieldCount != 0) ||
		flags&pageCatalogCanonicalSchema != 0 &&
			(!validPageCatalogSchemaTypes(root) ||
				canonicalPageCatalogSchemaTypes(root) != root) ||
		uint64(stringCount)*4 > uint64(stringBytes) {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: canonical counts or flags", ErrPageCatalogCorrupt,
		)
	}
	sections64 := uint64(PageCatalogCanonicalHeaderSize) +
		uint64(stringBytes) + uint64(physicalBytes) +
		uint64(aliasCount)*4 + uint64(skipCount)*2 + uint64(fieldCount)*6 +
		uint64(tinCount)*pageCatalogTinRecordSize
	if sections64 != uint64(len(src)) {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: canonical section bounds", ErrPageCatalogCorrupt,
		)
	}

	type strSpan struct{ off, end uint32 }
	cursor := PageCatalogCanonicalHeaderSize
	stringEnd := cursor + int(stringBytes)
	// Pre-sum exact decoded byte length so strArena allocates once with zero growth.
	exactStringBytes := 0
	prevLen := 0
	scan := cursor
	for range int(stringCount) {
		if scan > stringEnd-4 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: front-coded string header", ErrPageCatalogCorrupt,
			)
		}
		prefix := int(binary.LittleEndian.Uint16(src[scan : scan+2]))
		suffix := int(binary.LittleEndian.Uint16(src[scan+2 : scan+4]))
		scan += 4
		if prefix > prevLen || suffix > stringEnd-scan ||
			prefix+suffix > PageCatalogMaxStringBytes {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: front-coded string bounds", ErrPageCatalogCorrupt,
			)
		}
		prevLen = prefix + suffix
		exactStringBytes += prevLen
		scan += suffix
	}
	if scan != stringEnd {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: front-coded string tail", ErrPageCatalogCorrupt,
		)
	}
	var spansStack [256]strSpan
	var spans []strSpan
	if int(stringCount) <= len(spansStack) {
		spans = spansStack[:int(stringCount)]
	} else {
		spans = make([]strSpan, int(stringCount))
	}
	strArena := make([]byte, 0, exactStringBytes)
	var prevBytes []byte
	for i := range spans {
		prefix := int(binary.LittleEndian.Uint16(src[cursor : cursor+2]))
		suffix := int(binary.LittleEndian.Uint16(src[cursor+2 : cursor+4]))
		cursor += 4
		start := len(strArena)
		strArena = append(strArena, prevBytes[:prefix]...)
		strArena = append(strArena, src[cursor:cursor+suffix]...)
		valueBytes := strArena[start:]
		if !utf8.Valid(valueBytes) ||
			i != 0 && bytes.Compare(valueBytes, prevBytes) <= 0 ||
			prefix != pageCatalogCommonPrefixBytes(prevBytes, valueBytes) {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: front-coded string order", ErrPageCatalogCorrupt,
			)
		}
		spans[i] = strSpan{off: uint32(start), end: uint32(len(strArena))}
		prevBytes = valueBytes
		cursor += suffix
	}
	allStrings := string(strArena)
	stringAt := func(id uint16) string {
		sp := spans[id]
		return allStrings[sp.off:sp.end]
	}

	physicalEnd := cursor + int(physicalBytes)
	physical := make([]pageCatalogPhysicalDefinition, int(physicalCount))
	var usedStringsStack [256]bool
	var usedStrings []bool
	if len(spans) <= len(usedStringsStack) {
		usedStrings = usedStringsStack[:len(spans)]
	} else {
		usedStrings = make([]bool, len(spans))
	}
	var physicalArena []string
	if maxPaths := (int(physicalBytes) - 2*int(physicalCount)) / 2; maxPaths > 0 {
		physicalArena = make([]string, 0, maxPaths)
	}
	for i := range physical {
		if cursor > physicalEnd-2 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: physical index header", ErrPageCatalogCorrupt,
			)
		}
		count := int(src[cursor])
		if count < 1 || count > PageCatalogMaxIndexColumns ||
			src[cursor+1] != 0 ||
			count > (physicalEnd-cursor-2)/2 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: physical index bounds", ErrPageCatalogCorrupt,
			)
		}
		cursor += 2
		start := len(physicalArena)
		for range count {
			id := binary.LittleEndian.Uint16(src[cursor : cursor+2])
			cursor += 2
			if int(id) >= len(spans) ||
				pageCatalogPointerSyntax(stringAt(id), true) != nil {
				return PageCatalogDefinition{}, nil, fmt.Errorf(
					"%w: physical index string", ErrPageCatalogCorrupt,
				)
			}
			physicalArena = append(physicalArena, stringAt(id))
			usedStrings[id] = true
		}
		end := len(physicalArena)
		physical[i] = pageCatalogPhysicalDefinition{paths: physicalArena[start:end:end]}
		if i != 0 && comparePageCatalogPhysical(physical[i-1], physical[i]) >= 0 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: physical index order", ErrPageCatalogCorrupt,
			)
		}
	}
	if cursor != physicalEnd {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: physical index tail", ErrPageCatalogCorrupt,
		)
	}

	indexes := make([]PageCatalogIndex, int(aliasCount))
	var usedPhysicalStack [256]bool
	var usedPhysical []bool
	if len(physical) <= len(usedPhysicalStack) {
		usedPhysical = usedPhysicalStack[:len(physical)]
	} else {
		usedPhysical = make([]bool, len(physical))
	}
	totalAliasPaths := 0
	for i := range indexes {
		physicalID := src[cursor+i*4+2]
		if int(physicalID) < len(physical) {
			totalAliasPaths += len(physical[physicalID].paths)
		}
	}
	var aliasArena []string
	if totalAliasPaths > 0 {
		aliasArena = make([]string, 0, totalAliasPaths)
	}
	previousName := ""
	for i := range indexes {
		nameID := binary.LittleEndian.Uint16(src[cursor : cursor+2])
		physicalID := src[cursor+2]
		recordFlags := src[cursor+3]
		cursor += 4
		if int(nameID) >= len(spans) ||
			int(physicalID) >= len(physical) ||
			recordFlags&^pageCatalogIndexUnique != 0 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: logical index alias", ErrPageCatalogCorrupt,
			)
		}
		name := stringAt(nameID)
		if name == "" || i != 0 && name <= previousName {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: logical index alias", ErrPageCatalogCorrupt,
			)
		}
		start := len(aliasArena)
		aliasArena = append(aliasArena, physical[physicalID].paths...)
		end := len(aliasArena)
		indexes[i] = PageCatalogIndex{
			Name:   name,
			Paths:  aliasArena[start:end:end],
			Unique: recordFlags&pageCatalogIndexUnique != 0,
		}
		previousName = name
		usedStrings[nameID] = true
		usedPhysical[physicalID] = true
	}
	for _, used := range usedPhysical {
		if !used {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: unreferenced physical index", ErrPageCatalogCorrupt,
			)
		}
	}

	skipPaths := make([]string, int(skipCount))
	previous := ""
	for i := range skipPaths {
		id := binary.LittleEndian.Uint16(src[cursor : cursor+2])
		cursor += 2
		if int(id) >= len(spans) {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: skip path", ErrPageCatalogCorrupt,
			)
		}
		path := stringAt(id)
		if pageCatalogPointerSyntax(path, true) != nil ||
			i != 0 && path <= previous {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: skip path", ErrPageCatalogCorrupt,
			)
		}
		skipPaths[i] = path
		previous = path
		usedStrings[id] = true
	}

	var schema *PageCatalogSchema
	if flags&pageCatalogCanonicalSchema != 0 {
		schema = &PageCatalogSchema{
			Root: root, Fields: make([]PageCatalogSchemaField, int(fieldCount)),
		}
		previous = ""
		for i := range schema.Fields {
			id := binary.LittleEndian.Uint16(src[cursor : cursor+2])
			types := binary.LittleEndian.Uint16(src[cursor+2 : cursor+4])
			required := src[cursor+4]
			reserved := src[cursor+5]
			cursor += 6
			if int(id) >= len(spans) {
				return PageCatalogDefinition{}, nil, fmt.Errorf(
					"%w: schema field", ErrPageCatalogCorrupt,
				)
			}
			path := stringAt(id)
			if pageCatalogPointerSyntax(path, false) != nil ||
				!validPageCatalogSchemaTypes(types) ||
				canonicalPageCatalogSchemaTypes(types) != types ||
				required > 1 || reserved != 0 ||
				i != 0 && path <= previous {
				return PageCatalogDefinition{}, nil, fmt.Errorf(
					"%w: schema field", ErrPageCatalogCorrupt,
				)
			}
			schema.Fields[i] = PageCatalogSchemaField{
				Path: path, Types: types, Required: required != 0,
			}
			previous = path
			usedStrings[id] = true
		}
	}
	tin := make([]PageCatalogTinIndex, int(tinCount))
	previousTin := ""
	for i := range tin {
		nameID := binary.LittleEndian.Uint16(src[cursor : cursor+2])
		pathID := binary.LittleEndian.Uint16(src[cursor+2 : cursor+4])
		version := binary.LittleEndian.Uint16(src[cursor+4 : cursor+6])
		reserved := binary.LittleEndian.Uint16(src[cursor+6 : cursor+8])
		cursor += pageCatalogTinRecordSize
		if int(nameID) >= len(spans) || int(pathID) >= len(spans) ||
			version != pageCatalogTinEncodingVersion || reserved != 0 {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: tin index", ErrPageCatalogCorrupt,
			)
		}
		name := stringAt(nameID)
		path := stringAt(pathID)
		if name == "" ||
			pageCatalogPointerSyntax(path, true) != nil ||
			i != 0 && name <= previousTin {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: tin index", ErrPageCatalogCorrupt,
			)
		}
		tin[i] = PageCatalogTinIndex{Name: name, Path: path}
		previousTin = name
		usedStrings[nameID] = true
		usedStrings[pathID] = true
	}
	for _, entry := range tin {
		if slices.ContainsFunc(indexes, func(index PageCatalogIndex) bool {
			return index.Name == entry.Name
		}) {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: tin index shadows an exact alias", ErrPageCatalogCorrupt,
			)
		}
	}
	if cursor != len(src) {
		return PageCatalogDefinition{}, nil, fmt.Errorf(
			"%w: canonical tail", ErrPageCatalogCorrupt,
		)
	}
	for _, used := range usedStrings {
		if !used {
			return PageCatalogDefinition{}, nil, fmt.Errorf(
				"%w: unreferenced string", ErrPageCatalogCorrupt,
			)
		}
	}
	return PageCatalogDefinition{
		Indexes: indexes, TinIndexes: tin, SkipPaths: skipPaths, Schema: schema,
	}, physical, nil
}

func pageCatalogString(value string, allowEmpty bool) error {
	if !allowEmpty && value == "" {
		return errors.New("empty string")
	}
	if len(value) > PageCatalogMaxStringBytes {
		return fmt.Errorf("string has %d bytes, maximum is %d", len(value), PageCatalogMaxStringBytes)
	}
	if !utf8.ValidString(value) {
		return errors.New("string is not valid UTF-8")
	}
	return nil
}

func pageCatalogPointer(pointer string, allowRoot bool) error {
	if err := pageCatalogString(pointer, allowRoot); err != nil {
		return err
	}
	return pageCatalogPointerSyntax(pointer, allowRoot)
}

func pageCatalogPointerSyntax(pointer string, allowRoot bool) error {
	if pointer == "" {
		if allowRoot {
			return nil
		}
		return errors.New("schema field uses the root path")
	}
	if pointer[0] != '/' {
		return errors.New("pointer must be empty or start with slash")
	}
	for i := 1; i < len(pointer); i++ {
		if pointer[i] != '~' {
			continue
		}
		if i+1 >= len(pointer) {
			return errors.New("pointer has a dangling tilde escape")
		}
		if pointer[i+1] != '0' && pointer[i+1] != '1' {
			return errors.New("pointer has an unknown tilde escape")
		}
		i++
	}
	return nil
}

func validPageCatalogSchemaTypes(types uint16) bool {
	return types != 0 && types&^pageCatalogSchemaKnown == 0
}

func canonicalPageCatalogSchemaTypes(types uint16) uint16 {
	if types&PageCatalogSchemaNumber != 0 {
		types &^= PageCatalogSchemaInteger
	}
	return types
}

func pageCatalogCommonPrefix(a, b string) int {
	limit := min(len(a), len(b))
	index := 0
	for index < limit && a[index] == b[index] {
		index++
	}
	return index
}

func pageCatalogCommonPrefixBytes(a, b []byte) int {
	limit := min(len(a), len(b))
	index := 0
	for index < limit && a[index] == b[index] {
		index++
	}
	return index
}

func pageCatalogDigest(src []byte) [PageCatalogDigestSize]byte {
	full := sha256.Sum256(src)
	var digest [PageCatalogDigestSize]byte
	copy(digest[:], full[:PageCatalogDigestSize])
	return digest
}

func comparePageCatalogPhysical(a, b pageCatalogPhysicalDefinition) int {
	limit := min(len(a.paths), len(b.paths))
	for i := range limit {
		if order := strings.Compare(a.paths[i], b.paths[i]); order != 0 {
			return order
		}
	}
	return len(a.paths) - len(b.paths)
}

func pageCatalogPhysicalIndex(
	physical []pageCatalogPhysicalDefinition, paths []string,
) int {
	target := pageCatalogPhysicalDefinition{paths: paths}
	idx, found := slices.BinarySearchFunc(physical, target, comparePageCatalogPhysical)
	if !found {
		return -1
	}
	return idx
}

func clonePageCatalogIndexes(indexes []PageCatalogIndex) []PageCatalogIndex {
	out := make([]PageCatalogIndex, len(indexes))
	for i, index := range indexes {
		out[i] = PageCatalogIndex{
			Name: index.Name, Paths: slices.Clone(index.Paths), Unique: index.Unique,
		}
	}
	return out
}

func clonePageCatalogTinIndexes(tin []PageCatalogTinIndex) []PageCatalogTinIndex {
	out := make([]PageCatalogTinIndex, len(tin))
	for i, entry := range tin {
		out[i] = PageCatalogTinIndex{Name: entry.Name, Path: entry.Path}
	}
	return out
}

func clonePageCatalogPhysical(
	physical []pageCatalogPhysicalDefinition,
) []pageCatalogPhysicalDefinition {
	out := make([]pageCatalogPhysicalDefinition, len(physical))
	for i, definition := range physical {
		out[i] = pageCatalogPhysicalDefinition{paths: slices.Clone(definition.paths)}
	}
	return out
}

func clonePageCatalogSchema(schema *PageCatalogSchema) *PageCatalogSchema {
	if schema == nil {
		return nil
	}
	return &PageCatalogSchema{
		Root: schema.Root, Fields: slices.Clone(schema.Fields),
	}
}

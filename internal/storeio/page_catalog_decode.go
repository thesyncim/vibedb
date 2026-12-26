package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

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
		len(src) > PageCatalogMaxCanonicalBytes || total != uint32(len(src)) ||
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
	var physical []pageCatalogPhysicalDefinition
	if physicalCount > 0 {
		physical = make([]pageCatalogPhysicalDefinition, int(physicalCount))
	}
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

	var indexes []PageCatalogIndex
	if aliasCount > 0 {
		indexes = make([]PageCatalogIndex, int(aliasCount))
	}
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

	var skipPaths []string
	if skipCount > 0 {
		skipPaths = make([]string, int(skipCount))
	}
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
	var tin []PageCatalogTinIndex
	if tinCount > 0 {
		tin = make([]PageCatalogTinIndex, int(tinCount))
	}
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
		if _, found := slices.BinarySearchFunc(indexes, entry.Name, func(index PageCatalogIndex, name string) int {
			return strings.Compare(index.Name, name)
		}); found {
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

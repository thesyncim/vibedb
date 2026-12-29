package storeio

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibekit/bytemap"
)

func pageCatalogDefErrf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrPageCatalogDefinition}, args...)...)
}

func normalizePageCatalogDefinition(definition PageCatalogDefinition) (PageCatalogDefinition, []pageCatalogPhysicalDefinition, []PageCatalogTinIndex, error) {
	if len(definition.Indexes) > PageCatalogMaxLogicalIndexes {
		return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("catalog count exceeds format limit")
	}
	if len(definition.TinIndexes) > PageCatalogMaxTinIndexes {
		return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("%d tin indexes, maximum is %d", len(definition.TinIndexes), PageCatalogMaxTinIndexes)
	}
	indexes := make([]PageCatalogIndex, len(definition.Indexes))
	totalIndexPaths, strBytes := 0, 0
	for i, index := range definition.Indexes {
		if err := pageCatalogString(index.Name, false); err != nil {
			return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("index %d name: %v", i, err)
		}
		if len(index.Paths) == 0 || len(index.Paths) > PageCatalogMaxIndexColumns {
			return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("index %q path count", index.Name)
		}
		strBytes += len(index.Name)
		for pathIndex, path := range index.Paths {
			if err := pageCatalogPointer(path, true); err != nil {
				return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("index %q path %d: %v", index.Name, pathIndex, err)
			}
			strBytes += len(path)
		}
		totalIndexPaths += len(index.Paths)
	}
	var strArena strings.Builder
	strArena.Grow(strBytes)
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
	strCursor, pathCursor := 0, 0
	for i, index := range definition.Indexes {
		name := ownedStrings[strCursor : strCursor+len(index.Name)]
		strCursor += len(index.Name)
		start := pathCursor
		for _, path := range index.Paths {
			pathsArena[pathCursor] = ownedStrings[strCursor : strCursor+len(path)]
			strCursor += len(path)
			pathCursor++
		}
		indexes[i] = PageCatalogIndex{Name: name, Paths: pathsArena[start:pathCursor:pathCursor], Unique: index.Unique}
	}
	if err := checkSortedUnique(indexes, func(a, b PageCatalogIndex) int {
		return strings.Compare(a.Name, b.Name)
	}, func(x PageCatalogIndex) string { return x.Name }, "index alias"); err != nil {
		return PageCatalogDefinition{}, nil, nil, err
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
		return PageCatalogDefinition{}, nil, nil, pageCatalogDefErrf("%d physical indexes, maximum is %d", len(physical), PageCatalogMaxPhysicalIndexes)
	}
	schema, err := definition.Schema.normalize()
	if err != nil {
		return PageCatalogDefinition{}, nil, nil, err
	}
	tin, err := normalizePageCatalogTinIndexes(definition.TinIndexes, indexes)
	if err != nil {
		return PageCatalogDefinition{}, nil, nil, err
	}
	return PageCatalogDefinition{Indexes: indexes, TinIndexes: tin, SkipPaths: skipPaths, Schema: schema}, physical, tin, nil
}

func normalizePageCatalogTinIndexes(tin []PageCatalogTinIndex, indexes []PageCatalogIndex) ([]PageCatalogTinIndex, error) {
	if len(tin) == 0 {
		return nil, nil
	}
	out := make([]PageCatalogTinIndex, len(tin))
	for i, entry := range tin {
		if err := pageCatalogString(entry.Name, false); err != nil {
			return nil, pageCatalogDefErrf("tin index %d name: %v", i, err)
		}
		if err := pageCatalogPointer(entry.Path, true); err != nil {
			return nil, pageCatalogDefErrf("tin index %q path: %v", entry.Name, err)
		}
		out[i] = PageCatalogTinIndex{Name: strings.Clone(entry.Name), Path: strings.Clone(entry.Path)}
	}
	if err := checkSortedUnique(out, func(a, b PageCatalogTinIndex) int {
		return strings.Compare(a.Name, b.Name)
	}, func(x PageCatalogTinIndex) string { return x.Name }, "tin index"); err != nil {
		return nil, err
	}
	if name, shadowed := findTinAliasShadow(out, indexes); shadowed {
		return nil, pageCatalogDefErrf("tin index %q shadows an exact alias", name)
	}
	return out, nil
}

func checkSortedUnique[T any](items []T, cmp func(a, b T) int, key func(T) string, label string) error {
	slices.SortFunc(items, cmp)
	for i := 1; i < len(items); i++ {
		if key(items[i-1]) == key(items[i]) {
			return pageCatalogDefErrf("duplicate %s %q", label, key(items[i]))
		}
	}
	return nil
}

func findTinAliasShadow(tin []PageCatalogTinIndex, indexes []PageCatalogIndex) (string, bool) {
	for _, entry := range tin {
		if _, found := slices.BinarySearchFunc(indexes, entry.Name, func(index PageCatalogIndex, name string) int {
			return strings.Compare(index.Name, name)
		}); found {
			return entry.Name, true
		}
	}
	return "", false
}

func normalizePageCatalogSkipPaths(paths []string) ([]string, error) {
	if len(paths) > PageCatalogMaxSkipIndexes {
		return nil, pageCatalogDefErrf("%d skip paths, maximum is %d", len(paths), PageCatalogMaxSkipIndexes)
	}
	if len(paths) == 0 {
		return nil, nil
	}
	out := make([]string, len(paths))
	for i, path := range paths {
		if err := pageCatalogPointer(path, true); err != nil {
			return nil, pageCatalogDefErrf("skip path %d: %v", i, err)
		}
		out[i] = strings.Clone(path)
	}
	if err := checkSortedUnique(out, strings.Compare, func(x string) string { return x }, "skip path"); err != nil {
		return nil, err
	}
	return out, nil
}

func (schema *PageCatalogSchema) normalize() (*PageCatalogSchema, error) {
	if schema == nil {
		return nil, nil
	}
	if len(schema.Fields) > PageCatalogMaxSchemaFields {
		return nil, pageCatalogDefErrf("schema has too many fields")
	}
	root := schema.Root
	if root == 0 {
		root = PageCatalogSchemaAny
	}
	if !validPageCatalogSchemaTypes(root) {
		return nil, pageCatalogDefErrf("schema root types %#x", root)
	}
	root = canonicalPageCatalogSchemaTypes(root)
	fields := make([]PageCatalogSchemaField, len(schema.Fields))
	strBytes := 0
	for i, field := range schema.Fields {
		if err := pageCatalogPointer(field.Path, false); err != nil {
			return nil, pageCatalogDefErrf("schema field %d: %v", i, err)
		}
		if !validPageCatalogSchemaTypes(field.Types) {
			return nil, pageCatalogDefErrf("schema field %q types %#x", field.Path, field.Types)
		}
		strBytes += len(field.Path)
	}
	var strArena strings.Builder
	strArena.Grow(strBytes)
	for _, field := range schema.Fields {
		strArena.WriteString(field.Path)
	}
	ownedStrings, strCursor := strArena.String(), 0
	for i, field := range schema.Fields {
		path := ownedStrings[strCursor : strCursor+len(field.Path)]
		strCursor += len(field.Path)
		fields[i] = PageCatalogSchemaField{Path: path, Types: canonicalPageCatalogSchemaTypes(field.Types), Required: field.Required}
	}
	if err := checkSortedUnique(fields, func(a, b PageCatalogSchemaField) int {
		return strings.Compare(a.Path, b.Path)
	}, func(x PageCatalogSchemaField) string { return x.Path }, "schema path"); err != nil {
		return nil, err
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
	if len(indexes) == 0 {
		return nil
	}
	out := make([]PageCatalogIndex, len(indexes))
	for i, index := range indexes {
		out[i] = PageCatalogIndex{
			Name: index.Name, Paths: slices.Clone(index.Paths), Unique: index.Unique,
		}
	}
	return out
}

func clonePageCatalogTinIndexes(tin []PageCatalogTinIndex) []PageCatalogTinIndex {
	if len(tin) == 0 {
		return nil
	}
	out := make([]PageCatalogTinIndex, len(tin))
	for i, entry := range tin {
		out[i] = PageCatalogTinIndex{Name: entry.Name, Path: entry.Path}
	}
	return out
}

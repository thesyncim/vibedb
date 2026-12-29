package store

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// SchemaType is a set of JSON types accepted by one table constraint.
// SchemaInteger is the subset of numbers written without a fraction or
// exponent. Combine constants with | to describe a union such as a nullable
// string.
type SchemaType uint16

const (
	// SchemaNull admits the JSON null literal.
	SchemaNull SchemaType = 1 << iota
	// SchemaBool admits the JSON true and false literals.
	SchemaBool
	// SchemaNumber admits any JSON number, integer-valued or not.
	SchemaNumber
	// SchemaInteger admits only numbers written without a fraction or exponent;
	// it is a strict subset of SchemaNumber, not an independent type.
	SchemaInteger
	// SchemaString admits any JSON string.
	SchemaString
	// SchemaArray admits any JSON array.
	SchemaArray
	// SchemaObject admits any JSON object.
	SchemaObject

	schemaKnownTypes = SchemaNull | SchemaBool | SchemaNumber |
		SchemaInteger | SchemaString | SchemaArray | SchemaObject

	// SchemaAny accepts every JSON value. Integer is already a subset of
	// number, so the canonical all-types mask does not need both bits.
	SchemaAny = SchemaNull | SchemaBool | SchemaNumber |
		SchemaString | SchemaArray | SchemaObject
)

var (
	// ErrSchemaDefinition reports an invalid root type, field type, path,
	// or duplicate path while compiling a schema.
	ErrSchemaDefinition = errors.New("vibedb: invalid table schema")
	// ErrSchemaViolation reports a valid JSON document that does not
	// satisfy its table's optional compiled schema.
	ErrSchemaViolation = errors.New("vibedb: table schema violation")
)

// SchemaField constrains one RFC 6901 path. Required distinguishes an
// absent path from a present null: accept null explicitly with SchemaNull.
// Paths may address nested object members or array elements.
type SchemaField struct {
	Path     string
	Types    SchemaType
	Required bool
}

// SchemaDefinition is the declarative input to CompileSchema. Root
// zero means SchemaAny. Fields constrain named paths but deliberately allow
// unspecified JSON fields, keeping evolving document payloads compatible.
type SchemaDefinition struct {
	Root   SchemaType
	Fields []SchemaField
}

type compiledStoreSchemaField struct {
	path     string
	pointer  vibejson.CompiledPointer
	types    SchemaType
	required bool
}

// Schema is an immutable compiled schema safe for concurrent validation and
// reuse by any number of Table, Builder, or durable Table instances.
// Validation walks the document's existing structural index and allocates
// nothing on success.
type Schema struct {
	root   SchemaType
	fields []compiledStoreSchemaField
	Hash   uint64
}

// SchemaViolationError identifies one failed constraint. Path is empty for a
// root-type mismatch. Missing distinguishes an absent required path from a
// present value of the wrong type.
type SchemaViolationError struct {
	Path     string
	Expected SchemaType
	Actual   document.Kind
	Missing  bool
}

// Error renders the offending path together with the expected type set and the
// value actually found, so a rejected Put explains itself without the caller
// re-deriving the constraint. It wraps ErrSchemaViolation for errors.Is.
func (e *SchemaViolationError) Error() string {
	if e == nil {
		return ErrSchemaViolation.Error()
	}
	if e.Missing {
		return ErrSchemaViolation.Error() + ": required path " + strconv.Quote(e.Path) + " is absent"
	}
	path := e.Path
	if path == "" {
		path = "<root>"
	}
	return ErrSchemaViolation.Error() + ": path " + strconv.Quote(path) + " has type " + e.Actual.String() + ", expected " + e.Expected.String()
}

// Unwrap lets errors.Is classify every constraint failure uniformly.
func (e *SchemaViolationError) Unwrap() error {
	return ErrSchemaViolation
}

// NotNull reports a required declared path that is absent or holds null: the
// NOT NULL constraint, as opposed to a value of an undeclared type.
func (e *SchemaViolationError) NotNull() bool {
	return e != nil && e.Path != "" && (e.Missing || e.Actual == document.Null)
}

// IsNotNullViolation reports whether err is a schema violation of a NOT NULL
// declared path.
func IsNotNullViolation(err error) bool {
	var violation *SchemaViolationError
	return errors.As(err, &violation) && violation.NotNull()
}

// CompileSchema validates and canonically compiles definition. Field
// order does not affect the resulting schema identity.
func CompileSchema(
	definition SchemaDefinition,
) (*Schema, error) {
	root := definition.Root
	if root == 0 {
		root = SchemaAny
	}
	if !validSchemaTypes(root) {
		return nil, fmt.Errorf(
			"%w: invalid root types %#x",
			ErrSchemaDefinition, uint16(root),
		)
	}
	root = canonicalSchemaTypes(root)
	// Own the paths in one allocation. Each pointer borrows its path
	// for exactly the lifetime of this schema.
	var paths strings.Builder
	var size int
	for _, field := range definition.Fields {
		if len(field.Path) > int(^uint(0)>>1)-size {
			return nil, ErrSchemaDefinition
		}
		size += len(field.Path)
	}
	paths.Grow(size)
	fields := make([]compiledStoreSchemaField, len(definition.Fields))
	for i, field := range definition.Fields {
		if field.Path == "" {
			return nil, fmt.Errorf(
				"%w: field %d uses the root path; use Root",
				ErrSchemaDefinition, i,
			)
		}
		if !utf8.ValidString(field.Path) {
			return nil, fmt.Errorf(
				"%w: field %d path is not valid UTF-8",
				ErrSchemaDefinition, i,
			)
		}
		if !validSchemaTypes(field.Types) {
			return nil, fmt.Errorf(
				"%w: field %q has invalid types %#x",
				ErrSchemaDefinition, field.Path,
				uint16(field.Types),
			)
		}
		field.Types = canonicalSchemaTypes(field.Types)
		start := paths.Len()
		paths.WriteString(field.Path)
		path := paths.String()[start:]
		pointer, err := vibejson.CompilePointer(path)
		if err != nil {
			return nil, fmt.Errorf(
				"%w: field %q: %v",
				ErrSchemaDefinition, path, err,
			)
		}
		fields[i] = compiledStoreSchemaField{
			path: path, pointer: pointer,
			types: field.Types, required: field.Required,
		}
	}
	slices.SortFunc(fields, func(a, b compiledStoreSchemaField) int {
		return strings.Compare(a.path, b.path)
	})
	for i := 1; i < len(fields); i++ {
		if fields[i-1].path == fields[i].path {
			return nil, fmt.Errorf(
				"%w: duplicate path %q",
				ErrSchemaDefinition, fields[i].path,
			)
		}
	}
	schema := &Schema{root: root, fields: fields}
	schema.Hash = schema.identityHash()
	return schema, nil
}

func validSchemaTypes(types SchemaType) bool {
	return types != 0 && types&^schemaKnownTypes == 0
}

func canonicalSchemaTypes(types SchemaType) SchemaType {
	if types&SchemaNumber != 0 {
		types &^= SchemaInteger
	}
	return types
}

// Valid reports whether s is a fully compiled schema whose identity hash still
// matches its canonicalized contents. A nil, zero, or tampered schema is
// rejected, so callers can treat Valid as the precondition for trusting a
// schema recovered from disk or handed in through Options.
func (s *Schema) Valid() bool {
	if s == nil || !validSchemaTypes(s.root) ||
		s.root != canonicalSchemaTypes(s.root) ||
		s.Hash == 0 || s.Hash != s.identityHash() {
		return false
	}
	for i, field := range s.fields {
		if field.path == "" || !validSchemaTypes(field.types) ||
			field.types != canonicalSchemaTypes(field.types) ||
			i != 0 && s.fields[i-1].path >= field.path {
			return false
		}
	}
	return true
}

// FieldOrdinal resolves a path in canonical order. An ordinal is valid only
// for the same schema identity.
func (s *Schema) FieldOrdinal(path string) (int, bool) {
	if s == nil {
		return 0, false
	}
	return slices.BinarySearchFunc(s.fields, path, func(f compiledStoreSchemaField, path string) int { return strings.Compare(f.path, path) })
}

// FieldAt returns one immutable constraint without copying the entire schema.
func (s *Schema) FieldAt(i int) (SchemaField, bool) {
	if s == nil || i < 0 || i >= len(s.fields) {
		return SchemaField{}, false
	}
	f := &s.fields[i]
	return SchemaField{Path: f.path, Types: f.types, Required: f.required}, true
}

// RawField evaluates an already compiled field pointer. The result borrows doc.
func (s *Schema) RawField(i int, doc []byte) ([]byte, bool, error) {
	if s == nil || i < 0 || i >= len(s.fields) {
		return nil, false, ErrSchemaDefinition
	}
	v, ok, err := s.fields[i].pointer.GetRaw(doc)
	if err != nil || !ok {
		return nil, ok, err
	}
	return v.Bytes(), true, nil
}

// Definition returns an independent canonical declarative copy of s.
func (s *Schema) Definition() SchemaDefinition {
	if s == nil {
		return SchemaDefinition{}
	}
	definition := SchemaDefinition{
		Root:   s.root,
		Fields: make([]SchemaField, len(s.fields)),
	}
	for i, field := range s.fields {
		definition.Fields[i] = SchemaField{
			Path: field.path, Types: field.types,
			Required: field.required,
		}
	}
	return definition
}

// RootType returns the compiled root type mask (zero if s is nil).
func (s *Schema) RootType() SchemaType {
	if s == nil {
		return 0
	}
	return s.root
}

// ValidateIndex checks an already-built document index. Success is
// allocation-free; failures return a typed SchemaViolationError.
func (s *Schema) ValidateIndex(index vibejson.Index) error {
	if s == nil {
		return nil
	}
	root := index.Root()
	if !schemaAcceptsNode(s.root, root) {
		return &SchemaViolationError{
			Expected: s.root, Actual: root.Kind(),
		}
	}
	for _, field := range s.fields {
		node, found, err := index.PointerCompiled(field.pointer)
		if err != nil {
			return fmt.Errorf(
				"%w: compiled path %q: %v",
				ErrSchemaDefinition, field.path, err,
			)
		}
		if !found {
			if field.required {
				return &SchemaViolationError{
					Path: field.path, Expected: field.types,
					Missing: true,
				}
			}
			continue
		}
		if !schemaAcceptsNode(field.types, node) {
			return &SchemaViolationError{
				Path: field.path, Expected: field.types,
				Actual: node.Kind(),
			}
		}
	}
	return nil
}

func schemaAcceptsNode(types SchemaType, node vibejson.Node) bool {
	kind := node.Kind()
	if kind == document.Number {
		return types&SchemaNumber != 0 ||
			types&SchemaInteger != 0 && node.IsInteger()
	}
	return schemaAcceptsKind(types, kind)
}

var schemaKindBits = [...]SchemaType{
	document.Null:   SchemaNull,
	document.Bool:   SchemaBool,
	document.Number: SchemaNumber,
	document.String: SchemaString,
	document.Array:  SchemaArray,
	document.Object: SchemaObject,
}

func schemaAcceptsKind(types SchemaType, kind document.Kind) bool {
	if int(kind) >= len(schemaKindBits) {
		return false
	}
	return types&schemaKindBits[kind] != 0
}

func fnv1aByte(h uint64, v byte) uint64  { return (h ^ uint64(v)) * 1099511628211 }
func fnv1aU16(h uint64, v uint16) uint64 { return fnv1aByte(fnv1aByte(h, byte(v)), byte(v>>8)) }
func fnv1aU32(h uint64, v uint32) uint64 { return fnv1aU16(fnv1aU16(h, uint16(v)), uint16(v>>16)) }

func (s *Schema) identityHash() uint64 {
	hash := uint64(14695981039346656037)
	hash = fnv1aByte(hash, 0x53)
	hash = fnv1aU16(hash, uint16(s.root))
	hash = fnv1aU32(hash, uint32(len(s.fields)))
	for _, field := range s.fields {
		hash = fnv1aU32(hash, uint32(len(field.path)))
		for i := range field.path {
			hash = fnv1aByte(hash, field.path[i])
		}
		hash = fnv1aU16(hash, uint16(field.types))
		if field.required {
			hash = fnv1aByte(hash, 1)
		} else {
			hash = fnv1aByte(hash, 0)
		}
	}
	if hash == 0 {
		// Zero is reserved as the durable "no catalog" identity.
		return 1
	}
	return hash
}

var schemaTypeNames = [...]struct {
	bit  SchemaType
	name string
}{
	{SchemaNull, "null"},
	{SchemaBool, "bool"},
	{SchemaNumber, "number"},
	{SchemaInteger, "integer"},
	{SchemaString, "string"},
	{SchemaArray, "array"},
	{SchemaObject, "object"},
}

// String returns a stable human-readable union.
func (t SchemaType) String() string {
	if t == SchemaAny {
		return "any"
	}
	var builder strings.Builder
	for _, item := range schemaTypeNames {
		if t&item.bit == 0 {
			continue
		}
		if builder.Len() != 0 {
			builder.WriteByte('|')
		}
		builder.WriteString(item.name)
	}
	if builder.Len() == 0 {
		return "invalid"
	}
	return builder.String()
}

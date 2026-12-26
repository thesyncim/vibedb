// Package rowkey derives a row's primary key from its JSON document. Every
// engine keys rows the same way: the orderedkey tuple of the primary-key
// columns, in declaration order. The memory and file engines store rows
// under it, the cluster stores them under the table prefix followed by it and
// routes by hashing it, and a replica re-derives it to check a proposed key.
// This package is the one place that encoding is computed from a document.
package rowkey

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

// ErrKeyTooLarge reports a key longer than the caller's bound. It is the
// durable store's error, so every engine maps it to one SQL condition.
var ErrKeyTooLarge = durable.ErrKeyTooLarge

// Encoder encodes a table's primary key. It keeps a structural-index
// workspace, so one Encoder serves one goroutine at a time; pool it.
type Encoder struct {
	paths    []string
	pointers []vibejson.CompiledPointer
	entries  []vibejson.IndexEntry
}

// New compiles an encoder for the primary-key columns at paths, canonical
// JSON pointers in key order.
func New(paths []string) (*Encoder, error) {
	e := new(Encoder)
	if err := e.Bind(paths); err != nil {
		return nil, err
	}
	return e, nil
}

// Bind points e at the primary-key columns at paths. Binding the columns e
// already encodes costs a comparison and allocates nothing, so a pooled
// encoder rebinds per statement for free.
func (e *Encoder) Bind(paths []string) error {
	if len(paths) == 0 {
		return errors.New("vibedb: a primary key needs at least one column")
	}
	if slices.Equal(e.paths, paths) {
		return nil
	}
	e.paths, e.pointers = e.paths[:0], e.pointers[:0]
	for _, path := range paths {
		p, err := vibejson.CompilePointer(path)
		if err != nil {
			e.paths, e.pointers = e.paths[:0], e.pointers[:0]
			return err
		}
		e.paths = append(e.paths, strings.Clone(path))
		e.pointers = append(e.pointers, p)
	}
	return nil
}

// Arity reports the number of key columns.
func (e *Encoder) Arity() int { return len(e.pointers) }

// Append appends doc's key to dst. maxKeyBytes bounds the key's encoded
// size; on error dst is returned unchanged.
//
// It indexes doc once (a SIMD structural pass that also validates it) and
// resolves every key column on the index, which beats walking the document
// once per column even for a single column.
func (e *Encoder) Append(dst, doc []byte, maxKeyBytes int) ([]byte, error) {
	index, err := e.index(doc)
	if err != nil {
		return dst, err
	}
	root := index.Root()
	start := len(dst)
	for i, p := range e.pointers {
		node, found, err := root.PointerCompiled(p)
		if err != nil {
			return dst[:start], fmt.Errorf("vibedb: invalid JSON document: %w", err)
		}
		value := node.Raw()
		if err = present(found, value, e.paths[i]); err == nil {
			dst, err = appendSized(dst, value, e.paths[i], maxKeyBytes-(len(dst)-start))
		}
		if err != nil {
			return dst[:start], err
		}
	}
	return dst, nil
}

// AppendNullable is Append for a key that may hold NULLs, such as a foreign
// key. ok is false, and dst unchanged, when a column is missing or null.
func (e *Encoder) AppendNullable(dst, doc []byte) (key []byte, ok bool, err error) {
	index, err := e.index(doc)
	if err != nil {
		return dst, false, err
	}
	root := index.Root()
	start := len(dst)
	for i, p := range e.pointers {
		node, found, err := root.PointerCompiled(p)
		if err != nil {
			return dst[:start], false, fmt.Errorf("vibedb: invalid JSON document: %w", err)
		}
		if !found || node.Raw().IsNull() {
			return dst[:start], false, nil
		}
		if dst, err = appendSized(dst, node.Raw(), e.paths[i], math.MaxInt); err != nil {
			return dst[:start], false, err
		}
	}
	return dst, true, nil
}

func (e *Encoder) index(doc []byte) (vibejson.Index, error) {
	if cap(e.entries) == 0 {
		e.entries = make([]vibejson.IndexEntry, 64)
	}
	index, err := vibejson.BuildIndex(doc, e.entries[:cap(e.entries)])
	if errors.Is(err, jsondoc.ErrIndexFull) {
		needed, reqErr := vibejson.RequiredIndexEntries(doc)
		if reqErr != nil {
			return index, fmt.Errorf("vibedb: invalid JSON document: %w", reqErr)
		}
		e.entries = make([]vibejson.IndexEntry, needed)
		index, err = vibejson.BuildIndex(doc, e.entries)
	}
	if err != nil {
		return index, fmt.Errorf("vibedb: invalid JSON document: %w", err)
	}
	return index, nil
}

// AppendColumn appends one key column of doc, the value at pointer, to dst.
// On error dst is returned unchanged.
func AppendColumn(dst, doc []byte, path string, pointer vibejson.CompiledPointer, maxKeyBytes int) ([]byte, error) {
	value, err := Lookup(doc, path, pointer)
	if err != nil {
		return dst, err
	}
	return appendSized(dst, value, path, maxKeyBytes)
}

// AppendJSON appends the key column whose value is json, a scalar in its
// canonical spelling. On error dst is returned unchanged.
func AppendJSON(dst, json []byte, path string, maxKeyBytes int) ([]byte, error) {
	start, ok := len(dst), len(json) != 0
	if ok && len(json) <= maxKeyBytes-keyOverhead {
		switch json[0] {
		case '"':
			dst, ok = orderedkey.AppendJSONString(dst, json, orderedkey.Ascending)
		case 't', 'f':
			dst, ok = orderedkey.AppendBool(dst, json[0] == 't', orderedkey.Ascending)
		case 'n':
			return dst, NotNull(path, true)
		default:
			dst, ok = orderedkey.AppendNumber(dst, json, orderedkey.Ascending)
		}
		if ok {
			return dst, nil
		}
		dst = dst[:start]
	}
	value, found, err := vibejson.GetRaw(json, "")
	if err != nil {
		return dst, fmt.Errorf("vibedb: primary key path %q: %w", path, err)
	}
	if err := present(found, value, path); err != nil {
		return dst, err
	}
	return appendSized(dst, value, path, maxKeyBytes)
}

// keyOverhead bounds what encoding adds to a value's JSON text: tag,
// terminator, sign and exponent.
const keyOverhead = 32

// appendSized appends value's encoding, refusing one over maxKeyBytes
// before it is written. An encoding is never longer than the JSON text plus
// keyOverhead, so a value whose text fits is parsed once; only one near the
// bound is sized first.
func appendSized(dst []byte, value vibejson.RawValue, path string, maxKeyBytes int) ([]byte, error) {
	if len(value.Bytes()) > maxKeyBytes-keyOverhead {
		size, err := Size(value, path)
		if err != nil {
			return dst, err
		}
		if size > maxKeyBytes {
			return dst, ErrKeyTooLarge
		}
	}
	start := len(dst)
	var ok bool
	switch value.Kind() {
	case jsondoc.String:
		if dst, ok = orderedkey.AppendJSONString(dst, value.Bytes(), orderedkey.Ascending); !ok {
			return dst[:start], fmt.Errorf("vibedb: primary key path %q has an invalid JSON string", path)
		}
	case jsondoc.Bool:
		boolean, _ := value.Bool()
		dst, _ = orderedkey.AppendBool(dst, boolean, orderedkey.Ascending)
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		if dst, ok = orderedkey.AppendNumber(dst, number, orderedkey.Ascending); !ok {
			return dst[:start], fmt.Errorf("vibedb: primary key path %q is not a valid JSON number", path)
		}
	default:
		return dst, fmt.Errorf("vibedb: primary key path %q must hold a JSON string, number, or bool", path)
	}
	if len(dst)-start > maxKeyBytes {
		return dst[:start], ErrKeyTooLarge
	}
	return dst, nil
}

// Lookup returns the key column at pointer, refusing a missing or null one.
func Lookup(doc []byte, path string, pointer vibejson.CompiledPointer) (vibejson.RawValue, error) {
	value, found, err := pointer.GetRaw(doc)
	if err != nil {
		return value, fmt.Errorf("vibedb: invalid JSON document: %w", err)
	}
	return value, present(found, value, path)
}

func present(found bool, value vibejson.RawValue, path string) error {
	if !found || value.IsNull() {
		return NotNull(path, found)
	}
	return nil
}

// NotNull is the error of a key column that is missing or, when found, null.
// A key column is NOT NULL, so it is the error the schema check gives.
func NotNull(path string, found bool) error {
	return &store.SchemaViolationError{
		Path: path, Expected: store.SchemaString | store.SchemaNumber | store.SchemaBool,
		Actual: jsondoc.Null, Missing: !found,
	}
}

// Size reports the encoded size of a key column value and refuses a value
// no key can hold.
func Size(value vibejson.RawValue, path string) (int, error) {
	switch value.Kind() {
	case jsondoc.String:
		size, ok := orderedkey.JSONStringEncodedSize(value.Bytes())
		if !ok {
			return 0, fmt.Errorf("vibedb: primary key path %q has an invalid JSON string", path)
		}
		return size, nil
	case jsondoc.Bool:
		return 1, nil
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		size, ok := orderedkey.NumberEncodedSize(number)
		if !ok {
			return 0, fmt.Errorf("vibedb: primary key path %q is not a valid JSON number", path)
		}
		return size, nil
	}
	return 0, fmt.Errorf("vibedb: primary key path %q must hold a JSON string, number, or bool", path)
}

// AppendValue appends a key column value that Size accepted.
func AppendValue(dst []byte, value vibejson.RawValue) []byte {
	switch value.Kind() {
	case jsondoc.String:
		dst, _ = orderedkey.AppendJSONString(dst, value.Bytes(), orderedkey.Ascending)
	case jsondoc.Bool:
		boolean, _ := value.Bool()
		dst, _ = orderedkey.AppendBool(dst, boolean, orderedkey.Ascending)
	case jsondoc.Number:
		number, _ := value.NumberBytes()
		dst, _ = orderedkey.AppendNumber(dst, number, orderedkey.Ascending)
	}
	return dst
}

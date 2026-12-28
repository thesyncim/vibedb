package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/memlife"
	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/jsonb"
)

func (meta *tableMeta) hasJSONColumns() bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		st := meta.Schema.Fields[i].SQLType
		if st == "JSON" || st == "JSONB" {
			return true
		}
	}
	return false
}

func (meta *tableMeta) hasGeneratedJSONColumns() bool {
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.GeneratedExpr != "" && (f.SQLType == "JSON" || f.SQLType == "JSONB") {
			return true
		}
	}
	return false
}

func (meta *tableMeta) isJSONColumn(colName string) bool {
	if meta == nil || meta.Schema == nil || colName == "" {
		return false
	}
	var scratch [128]byte
	ptr := appendUpdateColumnPointer(scratch[:0], colName)
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == string(ptr) {
			st := meta.Schema.Fields[i].SQLType
			return st == "JSON" || st == "JSONB"
		}
	}
	return false
}

// jsonColumnKey is one top-level JSON or JSONB column.
type jsonColumnKey struct {
	key    string
	binary bool // JSONB
}

// coerceJSONColumns runs over the objects and arrays written into declared
// JSON and JSONB columns. A string holding an object or array becomes that
// value instead of a JSON string, and fails with 22P02 when it is malformed.
// A JSONB value is also normalized as PostgreSQL does: the last of duplicate
// keys wins and numbers take numeric's spelling. Keys are stored in bytewise
// order, where PostgreSQL puts shorter keys first. Scalars are left alone:
// this runs again on every rewrite of a row, where the text 5 and the stored
// string "5" look the same.
func coerceJSONColumns(document []byte, meta *tableMeta, maxDocumentBytes int) ([]byte, error) {
	if !meta.hasJSONColumns() {
		return document, nil
	}
	var jsonKeysBuf [8]jsonColumnKey
	jsonKeys := jsonKeysBuf[:0]
	for i := range meta.Schema.Fields {
		f := meta.Schema.Fields[i]
		if f.SQLType != "JSON" && f.SQLType != "JSONB" {
			continue
		}
		key, ok := unescapeTopLevelPointerKey(f.Path)
		if !ok {
			continue
		}
		jsonKeys = append(jsonKeys, jsonColumnKey{key: key, binary: f.SQLType == "JSONB"})
	}
	if len(jsonKeys) == 0 {
		return document, nil
	}
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return document, nil
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	iter, isObj := root.ObjectIter()
	if !isObj {
		return document, nil
	}
	var (
		keyScratch [64]byte
		keyText    = keyScratch[:0]
		patches    []jsonObjectPatch
	)
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if len(val.Src) < 2 || (val.Src[0] != '"' && val.Src[0] != '{' && val.Src[0] != '[') {
			continue
		}
		var keyBytes []byte
		if raw, clean := key.StringBytes(); clean {
			keyBytes = raw
		} else {
			var textErr error
			keyText, _, textErr = key.AppendText(keyText[:0])
			if textErr != nil {
				return nil, textErr
			}
			keyBytes = keyText
		}
		var column *jsonColumnKey
		for k := range jsonKeys {
			if string(keyBytes) == jsonKeys[k].key {
				column = &jsonKeys[k]
				break
			}
		}
		if column == nil {
			continue
		}
		if val.Src[0] != '"' {
			if !column.binary {
				continue
			}
			normal, err := column.normalizeJSONB(val.Src)
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(normal, val.Src) {
				patches = append(patches, jsonObjectPatch{column: column.key, value: normal})
			}
			continue
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			continue
		}
		trimmed := (vibejson.RawValue{Src: decoded}).TrimSpace().Src
		if len(trimmed) < 2 || (trimmed[0] != '{' && trimmed[0] != '[') {
			continue
		}
		if !vibejson.Valid(trimmed) {
			return nil, jsonColumnInputError("22P02", column)
		}
		var canonical []byte
		if column.binary {
			if canonical, err = column.normalizeJSONB(trimmed); err != nil {
				return nil, err
			}
		} else if canonical, err = vibejson.AppendCanonicalize(nil, trimmed); err != nil {
			continue
		}
		patches = append(patches, jsonObjectPatch{
			column: column.key,
			value:  canonical,
		})
	}
	if len(patches) == 0 {
		return document, nil
	}
	return patchJSONObject(document, patches, maxDocumentBytes)
}

func jsonColumnInputError(code string, column *jsonColumnKey) error {
	label := "json"
	if column.binary {
		label = "jsonb"
	}
	msg := "invalid input syntax for type " + label
	switch code {
	case "22003":
		msg = "value overflows numeric format"
	case "22P05":
		msg = "unsupported Unicode escape sequence"
	case "54001":
		msg = label + " value is nested too deeply"
	}
	return &columnInputError{code: code, msg: fmt.Sprintf("%s on column %q", msg, column.key)}
}

// jsonbNormalizer holds the buffers one jsonb normalization needs.
type jsonbNormalizer struct {
	encoder           jsonb.Encoder
	value, text, form []byte
}

var jsonbNormalizers = memlife.NewPool[jsonbNormalizer](nil, func(n *jsonbNormalizer) bool {
	n.value = memlife.ReuseBytes(n.value, maxPooledJSONB)
	n.text = memlife.ReuseBytes(n.text, maxPooledJSONB)
	n.form = memlife.ReuseBytes(n.form, maxPooledJSONB)
	return true
})

// maxPooledJSONB keeps one large document from pinning its buffers.
const maxPooledJSONB = 1 << 16

// normalizeJSONB returns the stored form of a jsonb object or array: src
// itself when it already has that form, else a new slice.
func (column *jsonColumnKey) normalizeJSONB(src []byte) ([]byte, error) {
	n := jsonbNormalizers.Get()
	if len(src) <= maxPooledJSONB {
		defer jsonbNormalizers.Put(n)
	}
	var err error
	if n.value, err = n.encoder.Encode(n.value[:0], src); err != nil {
		code := "22P02"
		switch {
		case errors.Is(err, jsonb.ErrNumericRange):
			code = "22003"
		case errors.Is(err, jsonb.ErrUnicode):
			code = "22P05"
		case errors.Is(err, jsonb.ErrDepth):
			code = "54001"
		}
		return nil, jsonColumnInputError(code, column)
	}
	n.text = jsonb.Value(n.value).AppendText(n.text[:0])
	if n.form, err = vibejson.AppendCanonicalize(n.form[:0], n.text); err != nil {
		return nil, err
	}
	if bytes.Equal(n.form, src) {
		return src, nil
	}
	return bytes.Clone(n.form), nil
}

func unescapeTopLevelPointerKey(path string) (string, bool) {
	if !strings.HasPrefix(path, "/") {
		return "", false
	}
	trimmed := path[1:]
	if trimmed == "" || strings.ContainsRune(trimmed, '/') {
		return "", false
	}
	if !strings.ContainsRune(trimmed, '~') {
		return trimmed, true
	}
	return strings.ReplaceAll(strings.ReplaceAll(trimmed, "~1", "/"), "~0", "~"), true
}

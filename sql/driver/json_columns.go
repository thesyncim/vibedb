package driver

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"

	"github.com/thesyncim/vibeexpr/jsonb"
)

func isJSONSQLType(st string) bool {
	return st == "JSON" || st == "JSONB"
}

func (meta *tableMeta) hasJSONColumns() bool {
	if meta == nil || meta.Schema == nil {
		return false
	}
	for i := range meta.Schema.Fields {
		if isJSONSQLType(meta.Schema.Fields[i].SQLType) {
			return true
		}
	}
	return false
}

func (meta *tableMeta) hasGeneratedJSONColumns() bool {
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		if f.GeneratedExpr != "" && isJSONSQLType(f.SQLType) {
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
			return isJSONSQLType(meta.Schema.Fields[i].SQLType)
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
		if !isJSONSQLType(f.SQLType) {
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
		decNorm    *jsonbNormalizer
	)
	defer func() {
		if decNorm != nil {
			jsonbNormalizers.Put(decNorm)
		}
	}()
	for {
		key, val, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if len(val.Src) < 2 || (val.Src[0] != '"' && val.Src[0] != '{' && val.Src[0] != '[') {
			continue
		}
		var keyBytes []byte
		var textErr error
		keyBytes, keyText, textErr = decodeJSONObjectKey(key, keyText)
		if textErr != nil {
			return nil, textErr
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
		if decNorm == nil {
			decNorm = jsonbNormalizers.Get()
		}
		var decErr error
		var ok bool
		var decoded []byte
		if decoded, ok, decErr = val.AppendText(decNorm.text[:0]); decErr != nil || !ok {
			continue
		}
		if cap(decoded) <= maxPooledJSONB {
			decNorm.text = decoded
		}
		trimmed := (vibejson.RawValue{Src: decoded}).TrimSpace().Src
		if len(trimmed) < 2 || (trimmed[0] != '{' && trimmed[0] != '[') {
			continue
		}
		if column.binary && isCanonicalJSONB(trimmed, 64) {
			patches = append(patches, jsonObjectPatch{
				column: column.key,
				value:  bytes.Clone(trimmed),
			})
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

// isCanonicalJSONB reports whether src is guaranteed to be unchanged by
// jsonb.Encoder + AppendText + vibejson.AppendCanonicalize: a compact,
// whitespace-free ASCII object/array whose object keys are strictly bytewise
// ascending, whose strings contain only printable unescaped ASCII (0x20..0x7E
// excluding '"' and '\\'), and whose numbers are plain canonical integers
// with at most 18 digits. Any doubt returns false for the full normalizer.
func isCanonicalJSONB(src []byte, maxDepth int) bool {
	if len(src) < 2 || (src[0] != '{' && src[0] != '[') {
		return false
	}
	pos, ok := skipCanonicalJSONBValue(src, 0, maxDepth)
	return ok && pos == len(src)
}

var jsonbCleanStringByte = func() [256]byte {
	var t [256]byte
	for i := 0x20; i <= 0x7e; i++ {
		if i != '"' && i != '\\' {
			t[i] = 1
		}
	}
	return t
}()

func skipCanonicalJSONBString(src []byte, pos int) (int, bool) {
	n := len(src)
	if pos >= n || src[pos] != '"' {
		return 0, false
	}
	p := pos + 1
	for p+4 <= n &&
		(jsonbCleanStringByte[src[p]]&jsonbCleanStringByte[src[p+1]]&
			jsonbCleanStringByte[src[p+2]]&jsonbCleanStringByte[src[p+3]]) != 0 {
		p += 4
	}
	for p < n && jsonbCleanStringByte[src[p]] != 0 {
		p++
	}
	if p >= n || src[p] != '"' {
		return 0, false
	}
	return p + 1, true
}

func skipCanonicalJSONBValue(src []byte, pos, depth int) (int, bool) {
	if pos >= len(src) {
		return 0, false
	}
	switch src[pos] {
	case '{':
		if depth <= 0 {
			return 0, false
		}
		pos++
		if pos < len(src) && src[pos] == '}' {
			return pos + 1, true
		}
		hasPrev := false
		var prevKey []byte
		for {
			kEnd, ok := skipCanonicalJSONBString(src, pos)
			if !ok {
				return 0, false
			}
			key := src[pos+1 : kEnd-1]
			if hasPrev && bytes.Compare(prevKey, key) >= 0 {
				return 0, false
			}
			prevKey, hasPrev = key, true
			if kEnd >= len(src) || src[kEnd] != ':' {
				return 0, false
			}
			vEnd, ok := skipCanonicalJSONBValue(src, kEnd+1, depth-1)
			if !ok || vEnd >= len(src) {
				return 0, false
			}
			switch src[vEnd] {
			case ',':
				pos = vEnd + 1
			case '}':
				return vEnd + 1, true
			default:
				return 0, false
			}
		}
	case '[':
		if depth <= 0 {
			return 0, false
		}
		pos++
		if pos < len(src) && src[pos] == ']' {
			return pos + 1, true
		}
		for {
			vEnd, ok := skipCanonicalJSONBValue(src, pos, depth-1)
			if !ok || vEnd >= len(src) {
				return 0, false
			}
			switch src[vEnd] {
			case ',':
				pos = vEnd + 1
			case ']':
				return vEnd + 1, true
			default:
				return 0, false
			}
		}
	case '"':
		return skipCanonicalJSONBString(src, pos)
	case 't':
		if pos+4 <= len(src) && string(src[pos:pos+4]) == "true" {
			return pos + 4, true
		}
		return 0, false
	case 'f':
		if pos+5 <= len(src) && string(src[pos:pos+5]) == "false" {
			return pos + 5, true
		}
		return 0, false
	case 'n':
		if pos+4 <= len(src) && string(src[pos:pos+4]) == "null" {
			return pos + 4, true
		}
		return 0, false
	default:
		neg := false
		if src[pos] == '-' {
			neg = true
			pos++
			if pos >= len(src) {
				return 0, false
			}
		}
		c := src[pos]
		if c == '0' {
			if neg {
				return 0, false
			}
			pos++
		} else if c >= '1' && c <= '9' {
			start := pos
			pos++
			for pos < len(src) && src[pos] >= '0' && src[pos] <= '9' {
				pos++
			}
			if pos-start > 18 {
				return 0, false
			}
		} else {
			return 0, false
		}
		if pos < len(src) && (src[pos] == '.' || src[pos] == 'e' || src[pos] == 'E') {
			return 0, false
		}
		return pos, true
	}
}

// normalizeJSONB returns the stored form of a jsonb object or array: src
// itself when it already has that form, else a new slice.
func (column *jsonColumnKey) normalizeJSONB(src []byte) ([]byte, error) {
	if isCanonicalJSONB(src, 64) {
		return src, nil
	}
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

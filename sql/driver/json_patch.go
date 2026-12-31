package driver

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
	"github.com/thesyncim/vibemem/scratchlease"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

var (
	jsonNullBytes  = []byte("null")
	jsonTrueBytes  = []byte("true")
	jsonFalseBytes = []byte("false")
)

// appendDriverJSONString quotes JSON for internal probes and catalog rows.
// Leave HTML characters and non-ASCII bytes unchanged.
func appendDriverJSONString(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x20 && b != '"' && b != '\\' {
			continue
		}
		if i > start {
			dst = append(dst, s[start:i]...)
		}
		switch b {
		case '"', '\\':
			dst = append(dst, '\\', b)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hex[b>>4], hex[b&0x0f])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

// appendJSONString appends s as a quoted, HTML-safe RFC 8259 JSON string to dst
// using vibejson's SWAR+SIMD string encoder.
func appendJSONString(dst []byte, s string) []byte {
	return vibejson.AppendStringHTML(dst, s)
}

// appendJSONStringBytes appends raw as a quoted, HTML-safe RFC 8259 JSON string
// to dst, matching encoding/json.Marshal escaping semantics.
func appendJSONStringBytes(dst, raw []byte) []byte {
	return vibejson.AppendStringHTML(dst, byteview.String(raw))
}

// jsonStringEncodedLen returns the exact byte length produced by
// appendJSONStringBytes(nil, raw).
func jsonStringEncodedLen(raw []byte) int {
	total := 2
	for cursor := 0; cursor < len(raw); {
		special := scanner.IndexHTMLStringSpecial(raw, cursor)
		total += special - cursor
		if special == len(raw) {
			break
		}
		b := raw[special]
		if b < utf8.RuneSelf {
			switch b {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				total += 2
			default:
				total += 6
			}
			cursor = special + 1
			continue
		}
		r, width := utf8.DecodeRune(raw[special:])
		switch {
		case r == '\u2028' || r == '\u2029':
			total += 6
		case r == utf8.RuneError && width == 1:
			total += 3
		default:
			total += width
		}
		cursor = special + width
	}
	return total
}

// validJSONNumber reports whether value is strictly a single RFC 8259 JSON
// number with no surrounding whitespace or trailing bytes.
func validJSONNumber(value string) bool {
	return vibejson.ValidNumber(byteview.Bytes(value))
}

// appendScalarJSON appends a SQL driver scalar value as JSON to dst without
// using encoding/json.
func appendScalarJSON(dst []byte, value any) ([]byte, error) {
	for {
		switch v := value.(type) {
		case *bool:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *int64:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *float64:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *string:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		case *query.Number:
			if v == nil {
				value = nil
			} else {
				value = *v
			}
		default:
			goto encode
		}
	}
encode:
	switch v := value.(type) {
	case nil:
		return append(dst, "null"...), nil
	case bool:
		if v {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case int:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(v), 10), nil
	case int64:
		return strconv.AppendInt(dst, v, 10), nil
	case uint:
		return strconv.AppendUint(dst, uint64(v), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(v), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(v), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(v), 10), nil
	case uint64:
		return strconv.AppendUint(dst, v, 10), nil
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return dst, errors.New("vibedb: numeric parameters must be finite")
		}
		out, ok := vibejsonsimd.AppendFloat32(dst, v)
		if !ok {
			return dst, errors.New("vibedb: numeric parameters must be finite")
		}
		return out, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return dst, errors.New("vibedb: numeric parameters must be finite")
		}
		out, ok := vibejsonsimd.AppendFloat64(dst, v)
		if !ok {
			return dst, errors.New("vibedb: numeric parameters must be finite")
		}
		return out, nil
	case query.Number:
		if !validJSONNumber(string(v)) {
			return dst, errors.New("vibedb: invalid numeric parameter")
		}
		return append(dst, v...), nil
	case vibejson.RawValue:
		number, ok := v.NumberBytes()
		if !ok {
			return dst, errors.New("vibedb: invalid numeric parameter")
		}
		return append(dst, number...), nil
	case []byte:
		if !utf8.Valid(v) {
			return dst, errors.New("vibedb: column string must be valid UTF-8")
		}
		return appendJSONStringBytes(dst, v), nil
	case string:
		if !utf8.ValidString(v) {
			return dst, errors.New("vibedb: column string must be valid UTF-8")
		}
		return appendJSONString(dst, v), nil
	default:
		return appendScalarJSONFallback(dst, value)
	}
}

//go:noinline
func appendScalarJSONFallback(dst []byte, value any) ([]byte, error) {
	encoded, err := vibejson.Marshal(&value)
	if err != nil {
		return dst, fmt.Errorf("vibedb: encode column value: %w", err)
	}
	return append(dst, encoded...), nil
}

type jsonObjectPatch struct {
	column        string
	value         []byte // valid raw JSON bytes
	lastMember    int    // -1 = missing (append), -2 = shadowed by later patch, >=0 = replace member index
	lastOldValLen int    // byte length of value at lastMember (used to compute exact output size in pass 1)
}

// patchJSONObject applies top-level key patches to a JSON object document using
// zero-copy vibejson object scanning and single-allocation streaming output.
//
// Duplicate keys in document follow last-occurrence-wins semantics: only the
// final occurrence of a matched key is replaced, preserving earlier members.
// Duplicate columns in patches also follow last-patch-wins semantics.
// Escaped keys in document (e.g. "\u0061") are unescaped before matching.
const (
	jsonIndexPoolDefaultCap = 64
	jsonIndexPoolMaxCap     = 4096
)

// Retain up to eight pointer-free tapes. Larger documents leave the
// checked-out tape untouched and use unretained storage below.
var jsonIndexPool scratchlease.Pool[[]vibejson.IndexEntry]

// Start with one static tape in the existing eight-slot pool. The pool
// grants exclusive ownership just as it does for later, concurrent users.
var firstJSONIndex = (&[jsonIndexPoolDefaultCap]vibejson.IndexEntry{})[:]

func init() {
	jsonIndexPool.Put(&firstJSONIndex)
}

// buildPooledJSONIndex validates and indexes document using a pooled entry
// buffer so steady-state callers perform zero heap allocations for indexing.
// Callers must pass the returned pool handle to releasePooledJSONIndex before
// returning, and must not retain references to the returned Index after release.
func buildPooledJSONIndex(document []byte) (vibejson.Index, *[]vibejson.IndexEntry, error) {
	bufPtr := jsonIndexPool.Get()
	if bufPtr == nil {
		buf := make([]vibejson.IndexEntry, jsonIndexPoolDefaultCap)
		bufPtr = &buf
	}
	idx, err := vibejson.BuildIndex(document, *bufPtr)
	if err == nil {
		return idx, bufPtr, nil
	}
	if !errors.Is(err, jsondoc.ErrIndexFull) {
		releasePooledJSONIndex(bufPtr)
		return vibejson.Index{}, nil, err
	}
	needed, reqErr := vibejson.RequiredIndexEntries(document)
	if reqErr != nil {
		releasePooledJSONIndex(bufPtr)
		return vibejson.Index{}, nil, reqErr
	}
	if needed <= jsonIndexPoolMaxCap {
		*bufPtr = make([]vibejson.IndexEntry, needed)
		idx, err = vibejson.BuildIndex(document, *bufPtr)
		if err != nil {
			releasePooledJSONIndex(bufPtr)
			return vibejson.Index{}, nil, err
		}
		return idx, bufPtr, nil
	}
	releasePooledJSONIndex(bufPtr)
	large := make([]vibejson.IndexEntry, needed)
	idx, err = vibejson.BuildIndex(document, large)
	if err != nil {
		return vibejson.Index{}, nil, err
	}
	return idx, nil, nil
}

func releasePooledJSONIndex(bufPtr *[]vibejson.IndexEntry) {
	if !jsonIndexPool.Put(bufPtr) && bufPtr == &firstJSONIndex {
		// If concurrent owners filled the pool, don't retain a grown tape
		// through the static header after it loses its slot.
		firstJSONIndex = nil
	}
}

func patchJSONObject(document []byte, patches []jsonObjectPatch, maxDocumentBytes int) ([]byte, error) {
	return patchJSONObjectInto(nil, document, patches, maxDocumentBytes)
}

const jsonPatchLinearLimit = 16

func fnv64JSONKey(b []byte) uint64 {
	var h uint64 = 14695981039346656037
	for _, c := range b {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func probeJSONPatchSlot(patches []jsonObjectPatch, hashSlots []int32, hashMask uint32, key []byte) (slot uint32, cur int32) {
	slot = uint32(fnv64JSONKey(key)) & hashMask
	for {
		cur = hashSlots[slot]
		if cur < 0 || string(key) == patches[cur].column {
			return slot, cur
		}
		slot = (slot + 1) & hashMask
	}
}

func dedupJSONPatches(patches []jsonObjectPatch, hashSlotsBuf *[64]int32) ([]int32, uint32) {
	if len(patches) <= jsonPatchLinearLimit {
		for i := range patches {
			patches[i].lastMember, patches[i].lastOldValLen = -1, 0
			for prev := 0; prev < i; prev++ {
				if patches[prev].lastMember != -2 && patches[prev].column == patches[i].column {
					patches[prev].lastMember = -2
				}
			}
		}
		return nil, 0
	}
	need := 1
	for need < len(patches)*2 {
		need <<= 1
	}
	var hashSlots []int32
	if need <= len(hashSlotsBuf) {
		hashSlots = hashSlotsBuf[:need]
	} else {
		hashSlots = make([]int32, need)
	}
	for i := range hashSlots {
		hashSlots[i] = -1
	}
	hashMask := uint32(need - 1)
	for i := range patches {
		patches[i].lastMember, patches[i].lastOldValLen = -1, 0
		slot, cur := probeJSONPatchSlot(patches, hashSlots, hashMask, byteview.Bytes(patches[i].column))
		if cur >= 0 {
			patches[cur].lastMember = -2
		}
		hashSlots[slot] = int32(i)
	}
	return hashSlots, hashMask
}

func scanJSONPatchTargets(root vibejson.Node, patches []jsonObjectPatch, hashSlots []int32, hashMask uint32) (int64, error) {
	iter, _ := root.ObjectIter()
	var baseBytes int64
	var keyScratch [64]byte
	keyText := keyScratch[:0]
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		valLen := len(value.Bytes())
		baseBytes += int64(len(key.Bytes()) + 1 + valLen)
		var keyBytes []byte
		var textErr error
		keyBytes, keyText, textErr = decodeJSONObjectKey(key, keyText)
		if textErr != nil {
			return 0, fmt.Errorf("vibedb: decode object key: %w", textErr)
		}
		if hashSlots == nil {
			for i := range patches {
				if patches[i].lastMember != -2 && string(keyBytes) == patches[i].column {
					patches[i].lastMember, patches[i].lastOldValLen = member, valLen
					break
				}
			}
		} else if _, cur := probeJSONPatchSlot(patches, hashSlots, hashMask, keyBytes); cur >= 0 {
			patches[cur].lastMember, patches[cur].lastOldValLen = member, valLen
		}
	}
	return baseBytes, nil
}

func lookupJSONPatchReplacement(member int, patches []jsonObjectPatch, replDense, replHashKeys, replHashVals []int32, replHashMask uint32) int {
	if replDense != nil {
		return int(replDense[member])
	}
	if replHashKeys != nil {
		slot := (uint32(member) * 2654435761) & replHashMask
		for {
			mk := replHashKeys[slot]
			if mk < 0 {
				return -1
			}
			if int(mk) == member {
				return int(replHashVals[slot])
			}
			slot = (slot + 1) & replHashMask
		}
	}
	for i := range patches {
		if patches[i].lastMember == member {
			return i
		}
	}
	return -1
}

// dst must be independent of document and every patch value.
func patchJSONObjectInto(
	dst []byte,
	document []byte,
	patches []jsonObjectPatch,
	maxDocumentBytes int,
) ([]byte, error) {
	idx, poolBuf, err := buildPooledJSONIndex(document)
	if err != nil {
		return nil, err
	}
	defer releasePooledJSONIndex(poolBuf)
	root := idx.Root()
	if _, ok := root.ObjectIter(); !ok {
		return nil, errors.New("vibedb: expected JSON object document")
	}
	if len(patches) == 0 {
		if maxDocumentBytes > 0 && len(document) > maxDocumentBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		cp := make([]byte, len(document))
		copy(cp, document)
		return cp, nil
	}

	var hashSlotsBuf [64]int32
	hashSlots, hashMask := dedupJSONPatches(patches, &hashSlotsBuf)
	baseBytes, err := scanJSONPatchTargets(root, patches, hashSlots, hashMask)
	if err != nil {
		return nil, err
	}

	memberCount, _ := root.ObjectLen()
	var replDenseBuf [64]int32
	var replDense, replHashKeys, replHashVals []int32
	var replHashMask uint32
	if len(patches) > jsonPatchLinearLimit {
		if memberCount <= 4096 {
			if memberCount <= len(replDenseBuf) {
				replDense = replDenseBuf[:memberCount]
			} else {
				replDense = make([]int32, memberCount)
			}
			for i := range replDense {
				replDense[i] = -1
			}
		} else {
			need := 1
			for need < len(patches)*2 {
				need <<= 1
			}
			replHashKeys = make([]int32, need)
			replHashVals = make([]int32, need)
			for i := range replHashKeys {
				replHashKeys[i] = -1
			}
			replHashMask = uint32(need - 1)
		}
	}
	missing := 0
	netBytes := int64(2) + baseBytes // '{' and '}'
	for i := range patches {
		switch patches[i].lastMember {
		case -2:
			continue
		case -1:
			missing++
			netBytes += int64(jsonStringEncodedLen(byteview.Bytes(patches[i].column)) + 1 + len(patches[i].value))
		default:
			netBytes += int64(len(patches[i].value) - patches[i].lastOldValLen)
			if replDense != nil {
				replDense[patches[i].lastMember] = int32(i)
			} else if replHashKeys != nil {
				m := uint32(patches[i].lastMember)
				slot := (m * 2654435761) & replHashMask
				for replHashKeys[slot] >= 0 {
					slot = (slot + 1) & replHashMask
				}
				replHashKeys[slot] = int32(m)
				replHashVals[slot] = int32(i)
			}
		}
	}
	if outputMembers := memberCount + missing; outputMembers > 1 {
		netBytes += int64(outputMembers - 1) // commas
	}
	if maxDocumentBytes > 0 && netBytes > int64(maxDocumentBytes) {
		return nil, durable.ErrDocumentTooLarge
	}

	out := dst[:0]
	if cap(out) < int(netBytes) {
		out = make([]byte, 0, int(netBytes))
	}
	out = append(out, '{')
	wrote := 0
	iter, _ := root.ObjectIter()
	for member := 0; ; member++ {
		key, value, hasNext := iter.NextRaw()
		if !hasNext {
			break
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = key.AppendJSON(out)
		out = append(out, ':')
		if patchIdx := lookupJSONPatchReplacement(member, patches, replDense, replHashKeys, replHashVals, replHashMask); patchIdx >= 0 {
			out = append(out, patches[patchIdx].value...)
		} else {
			out = value.AppendJSON(out)
		}
		wrote++
	}
	for i := range patches {
		if patches[i].lastMember != -1 {
			continue
		}
		if wrote != 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, patches[i].column)
		out = append(out, ':')
		out = append(out, patches[i].value...)
		wrote++
	}
	return append(out, '}'), nil
}

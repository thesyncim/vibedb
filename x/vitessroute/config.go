package vitessroute

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/jsoncmp"
)

// ErrUnsupportedVSchema is the sentinel every strict-subset rejection matches
// under errors.Is.
var ErrUnsupportedVSchema = errors.New("vitessroute: unsupported VSchema")

// ConfigError reports why the strict loader rejected a VSchema. It wraps
// ErrUnsupportedVSchema. The loader never silently ignores an unknown or
// unsupported field: it fails closed with a reason.
type ConfigError struct {
	Reason string
}

func (e *ConfigError) Error() string { return "vitessroute: unsupported VSchema: " + e.Reason }

func (e *ConfigError) Unwrap() error { return ErrUnsupportedVSchema }

// Upstream multicol param names, matching the pinned Vitess release exactly.
const (
	paramColumnCount  = "column_count"
	paramColumnBytes  = "column_bytes"
	paramColumnVindex = "column_vindex"

	maxVSchemaJSONBytes = 1 << 20
	maxVSchemaJSONDepth = 8
)

// Keyspace is a strictly validated subset of a Vitess VSchema for one sharded
// keyspace. It resolves each supported vindex to a distribution.Mapper and each
// table to its single primary vindex. No upstream Vitess type is part of its
// API.
type Keyspace struct {
	vindexIdx bytemap.Table[uint32]
	tableIdx  bytemap.Table[uint32] // table name -> index into mappers
	mappers   []distribution.Mapper
}

// LoadKeyspace parses and strictly validates a single sharded-keyspace VSchema.
// It accepts only the exact upstream JSON fields for the xxhash and multicol
// vindexes and rejects everything else — unknown fields, unsharded keyspaces,
// lookup/owned vindexes, sequences, reference tables, routing rules,
// auto-increment behavior, cross-keyspace plans, and any destination width
// other than the fixed 8 bytes — with a typed *ConfigError.
func LoadKeyspace(data []byte) (*Keyspace, error) {
	if len(data) > maxVSchemaJSONBytes {
		return nil, &ConfigError{Reason: fmt.Sprintf("VSchema JSON exceeds %d bytes", maxVSchemaJSONBytes)}
	}
	if !utf8.Valid(data) {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: invalid UTF-8"}
	}
	if bytes.IndexByte(data, 0) >= 0 {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: NUL byte"}
	}
	needed, err := vibejson.RequiredIndexEntries(data)
	if err != nil {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: " + err.Error()}
	}
	var entries []vibejson.IndexEntry
	if needed <= 4096 {
		bufPtr := vschemaIndexPool.Get().(*[]vibejson.IndexEntry)
		if cap(*bufPtr) < needed {
			*bufPtr = make([]vibejson.IndexEntry, needed)
		}
		entries = (*bufPtr)[:needed]
		defer func() {
			*bufPtr = (*bufPtr)[:0]
			vschemaIndexPool.Put(bufPtr)
		}()
	} else {
		entries = make([]vibejson.IndexEntry, needed)
	}
	index, err := vibejson.BuildIndexOptions(data, entries, document.IndexOptions{
		MaxDepth: maxVSchemaJSONDepth,
		HashKeys: false,
	})
	if err != nil {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: " + err.Error()}
	}
	root := index.Root()
	if err := validateVSchemaNode(root); err != nil {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: " + err.Error()}
	}
	return parseKeyspaceNode(root)
}

func parseKeyspaceNode(root vibejson.Node) (*Keyspace, error) {
	if root.Kind() == document.Null {
		return nil, &ConfigError{Reason: `keyspace must set "sharded": true`}
	}
	if root.Kind() != document.Object {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode keyspace object"}
	}

	var (
		hasSharded   bool
		sharded      bool
		vindexesNode vibejson.Node
		hasVindexes  bool
		tablesNode   vibejson.Node
		hasTables    bool
		keyBuf       [128]byte
		scratch      = keyBuf[:0]
	)
	iter, _ := root.ObjectIter()
	for key, val, ok := iter.Next(); ok; key, val, ok = iter.Next() {
		raw := key.Raw().Bytes()
		flags := key.Entry.Flags()
		switch {
		case jsoncmp.RawStringEqualString(raw, flags, "sharded"):
			if val.Kind() == document.Null {
				continue
			}
			b, ok := val.Bool()
			if !ok {
				return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode bool for sharded"}
			}
			hasSharded = true
			sharded = b
		case jsoncmp.RawStringEqualString(raw, flags, "vindexes"):
			if val.Kind() == document.Null {
				continue
			}
			if val.Kind() != document.Object {
				return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode vindexes object"}
			}
			vindexesNode = val
			hasVindexes = true
		case jsoncmp.RawStringEqualString(raw, flags, "tables"):
			if val.Kind() == document.Null {
				continue
			}
			if val.Kind() != document.Object {
				return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode tables object"}
			}
			tablesNode = val
			hasTables = true
		default:
			scratch, _ = decodeJSONTextInto(scratch[:0], key)
			return nil, &ConfigError{Reason: fmt.Sprintf("malformed VSchema JSON: unknown field %q", scratch)}
		}
	}

	if !hasSharded || !sharded {
		return nil, &ConfigError{Reason: `keyspace must set "sharded": true`}
	}

	ks := &Keyspace{}
	if hasVindexes {
		vCount, _ := vindexesNode.ObjectLen()
		if vCount > 0 {
			ks.vindexIdx.Reserve(vCount)
			ks.mappers = make([]distribution.Mapper, 0, vCount)
			vIter, _ := vindexesNode.ObjectIter()
			for nameNode, vNode, ok := vIter.Next(); ok; nameNode, vNode, ok = vIter.Next() {
				scratch, ok = decodeJSONTextInto(scratch[:0], nameNode)
				if !ok {
					return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode vindex name"}
				}
				m, err := parseVindexNode(vNode, scratch[len(scratch):])
				if err != nil {
					return nil, err
				}
				idx := uint32(len(ks.mappers))
				ks.mappers = append(ks.mappers, m)
				ks.vindexIdx.Put(scratch, idx)
			}
		}
	}

	if hasTables {
		tCount, _ := tablesNode.ObjectLen()
		if tCount > 0 {
			ks.tableIdx.Reserve(tCount)
			tIter, _ := tablesNode.ObjectIter()
			for tnameNode, tNode, ok := tIter.Next(); ok; tnameNode, tNode, ok = tIter.Next() {
				var tnameBuf [128]byte
				tname, ok := decodeJSONTextInto(tnameBuf[:0], tnameNode)
				if !ok {
					return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode table name"}
				}
				vname, ncols, err := parseTableNode(tNode, tname)
				if err != nil {
					return nil, err
				}
				idx, found := ks.vindexIdx.Get(vname)
				if !found {
					return nil, &ConfigError{Reason: fmt.Sprintf("table %q references undefined vindex %q", tname, vname)}
				}
				m := ks.mappers[idx]
				if ncols != m.Arity() {
					return nil, &ConfigError{Reason: fmt.Sprintf("table %q binds %d column(s) to vindex %q of arity %d", tname, ncols, vname, m.Arity())}
				}
				ks.tableIdx.Put(tname, idx)
			}
		}
	}

	return ks, nil
}

func decodeJSONTextInto(dst []byte, node vibejson.Node) ([]byte, bool) {
	if node.Kind() != document.String {
		return dst, false
	}
	if node.Entry.Flags()&document.TapeFlagEscaped == 0 {
		raw := node.Raw().Bytes()
		if len(raw) < 2 {
			return dst, false
		}
		return append(dst, raw[1:len(raw)-1]...), true
	}
	return node.AppendText(dst)
}

func parseVindexNode(node vibejson.Node, buf []byte) (distribution.Mapper, error) {
	if node.Kind() == document.Null {
		return nil, &ConfigError{Reason: `vindex is missing a "type"`}
	}
	if node.Kind() != document.Object {
		return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode vindex object"}
	}
	var (
		typeBuf    [32]byte
		vType      = typeBuf[:0]
		paramsNode vibejson.Node
		hasParams  bool
	)
	iter, _ := node.ObjectIter()
	for key, val, ok := iter.Next(); ok; key, val, ok = iter.Next() {
		raw := key.Raw().Bytes()
		flags := key.Entry.Flags()
		switch {
		case jsoncmp.RawStringEqualString(raw, flags, "type"):
			if val.Kind() == document.Null {
				continue
			}
			var decoded bool
			vType, decoded = decodeJSONTextInto(vType[:0], val)
			if !decoded {
				return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode vindex type"}
			}
		case jsoncmp.RawStringEqualString(raw, flags, "params"):
			if val.Kind() == document.Null {
				continue
			}
			if val.Kind() != document.Object {
				return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode vindex params"}
			}
			paramsNode = val
			hasParams = true
		default:
			buf, _ = decodeJSONTextInto(buf[:0], key)
			return nil, &ConfigError{Reason: fmt.Sprintf("malformed VSchema JSON: unknown field %q", buf)}
		}
	}
	switch string(vType) {
	case "":
		return nil, &ConfigError{Reason: `vindex is missing a "type"`}
	case "xxhash":
		if hasParams {
			if n, _ := paramsNode.ObjectLen(); n != 0 {
				return nil, &ConfigError{Reason: "xxhash vindex accepts no params"}
			}
		}
		return NewXXHashMapper(), nil
	case "multicol":
		if !hasParams {
			return nil, &ConfigError{Reason: "multicol requires the column_count param"}
		}
		return parseMultiColNode(paramsNode)
	default:
		return nil, &ConfigError{Reason: fmt.Sprintf("unsupported vindex type %q (only xxhash and multicol are supported)", vType)}
	}
}

func parseMultiColNode(paramsNode vibejson.Node) (distribution.Mapper, error) {
	var (
		hasCount  bool
		hasBytes  bool
		hasVindex bool
		countBuf  [32]byte
		bytesBuf  [64]byte
		vindexBuf [128]byte
		unkBuf    [64]byte
		countVal  = countBuf[:0]
		bytesVal  = bytesBuf[:0]
		vindexVal = vindexBuf[:0]
	)
	iter, _ := paramsNode.ObjectIter()
	for key, val, ok := iter.Next(); ok; key, val, ok = iter.Next() {
		raw := key.Raw().Bytes()
		flags := key.Entry.Flags()
		if val.Kind() != document.String && val.Kind() != document.Null {
			return nil, &ConfigError{Reason: "malformed VSchema JSON: cannot decode param string"}
		}
		switch {
		case jsoncmp.RawStringEqualString(raw, flags, paramColumnCount):
			hasCount = true
			if val.Kind() == document.String {
				countVal, _ = decodeJSONTextInto(countVal[:0], val)
			}
		case jsoncmp.RawStringEqualString(raw, flags, paramColumnBytes):
			hasBytes = true
			if val.Kind() == document.String {
				bytesVal, _ = decodeJSONTextInto(bytesVal[:0], val)
			}
		case jsoncmp.RawStringEqualString(raw, flags, paramColumnVindex):
			hasVindex = true
			if val.Kind() == document.String {
				vindexVal, _ = decodeJSONTextInto(vindexVal[:0], val)
			}
		default:
			k, _ := decodeJSONTextInto(unkBuf[:0], key)
			return nil, &ConfigError{Reason: fmt.Sprintf("multicol vindex has unsupported param %q", k)}
		}
	}

	if !hasCount {
		return nil, &ConfigError{Reason: "multicol requires the column_count param"}
	}
	count, err := strconv.Atoi(string(countVal))
	if err != nil {
		return nil, &ConfigError{Reason: "column_count is not an integer"}
	}
	if count < 1 || count > distribution.KeyspaceWidth {
		return nil, &ConfigError{Reason: "column_count must be between 1 and 8"}
	}
	if !hasVindex {
		return nil, &ConfigError{Reason: "multicol requires the column_vindex param"}
	}
	rest := string(vindexVal)
	seenVindexes := 0
	for {
		name, next, hasMore := strings.Cut(rest, ",")
		seenVindexes++
		if seenVindexes > count {
			return nil, &ConfigError{Reason: "column_vindex must list exactly column_count sub-vindexes"}
		}
		if strings.TrimSpace(name) != "xxhash" {
			return nil, &ConfigError{Reason: "multicol sub-vindexes must all be xxhash"}
		}
		if !hasMore {
			break
		}
		rest = next
	}
	if seenVindexes != count {
		return nil, &ConfigError{Reason: "column_vindex must list exactly column_count sub-vindexes"}
	}
	widths, err := resolveColumnBytes(count, string(bytesVal), hasBytes)
	if err != nil {
		return nil, err
	}
	return NewMultiColMapper(widths)
}

func parseTableNode(node vibejson.Node, tname []byte) (vname []byte, ncols int, err error) {
	if node.Kind() == document.Null {
		return nil, 0, &ConfigError{Reason: fmt.Sprintf("table %q must declare exactly one column_vindex", tname)}
	}
	if node.Kind() != document.Object {
		return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode table object"}
	}
	var (
		cvArr   vibejson.Node
		hasCV   bool
		unkBuf  [64]byte
		nameBuf [128]byte
	)
	iter, _ := node.ObjectIter()
	for key, val, ok := iter.Next(); ok; key, val, ok = iter.Next() {
		raw := key.Raw().Bytes()
		flags := key.Entry.Flags()
		if jsoncmp.RawStringEqualString(raw, flags, "column_vindexes") {
			if val.Kind() == document.Null {
				continue
			}
			if val.Kind() != document.Array {
				return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode column_vindexes array"}
			}
			cvArr = val
			hasCV = true
			continue
		}
		k, _ := decodeJSONTextInto(unkBuf[:0], key)
		return nil, 0, &ConfigError{Reason: fmt.Sprintf("malformed VSchema JSON: unknown field %q", k)}
	}
	if !hasCV {
		return nil, 0, &ConfigError{Reason: fmt.Sprintf("table %q must declare exactly one column_vindex", tname)}
	}
	arrLen, _ := cvArr.ArrayLen()
	if arrLen != 1 {
		return nil, 0, &ConfigError{Reason: fmt.Sprintf("table %q must declare exactly one column_vindex", tname)}
	}
	cvIter, _ := cvArr.ArrayIter()
	cvNode, _ := cvIter.Next()
	if cvNode.Kind() == document.Null {
		return nil, 0, &ConfigError{Reason: `column_vindex must set "column" or "columns"`}
	}
	if cvNode.Kind() != document.Object {
		return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode column_vindex object"}
	}

	var (
		hasSingle   bool
		hasMulti    bool
		multiCount  int
		vnameSlice  = nameBuf[:0]
		colBuf      [64]byte
		singleSlice = colBuf[:0]
	)
	cvFieldIter, _ := cvNode.ObjectIter()
	for key, val, ok := cvFieldIter.Next(); ok; key, val, ok = cvFieldIter.Next() {
		raw := key.Raw().Bytes()
		flags := key.Entry.Flags()
		switch {
		case jsoncmp.RawStringEqualString(raw, flags, "column"):
			if val.Kind() == document.Null {
				continue
			}
			var decoded bool
			singleSlice, decoded = decodeJSONTextInto(singleSlice[:0], val)
			if !decoded {
				return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode column string"}
			}
			if len(singleSlice) > 0 {
				hasSingle = true
			}
		case jsoncmp.RawStringEqualString(raw, flags, "columns"):
			if val.Kind() == document.Null {
				continue
			}
			if val.Kind() != document.Array {
				return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode columns array"}
			}
			hasMulti = true
			multiCount, _ = val.ArrayLen()
			cIter, _ := val.ArrayIter()
			for cNode, cok := cIter.Next(); cok; cNode, cok = cIter.Next() {
				if cNode.Kind() == document.Null {
					return nil, 0, &ConfigError{Reason: `column_vindex "columns" must not contain an empty name`}
				}
				cBytes, decoded := decodeJSONTextInto(colBuf[:0], cNode)
				if !decoded {
					return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode columns element"}
				}
				if len(cBytes) == 0 {
					return nil, 0, &ConfigError{Reason: `column_vindex "columns" must not contain an empty name`}
				}
			}
		case jsoncmp.RawStringEqualString(raw, flags, "name"):
			if val.Kind() == document.Null {
				continue
			}
			var decoded bool
			vnameSlice, decoded = decodeJSONTextInto(vnameSlice[:0], val)
			if !decoded {
				return nil, 0, &ConfigError{Reason: "malformed VSchema JSON: cannot decode column_vindex name"}
			}
		default:
			k, _ := decodeJSONTextInto(unkBuf[:0], key)
			return nil, 0, &ConfigError{Reason: fmt.Sprintf("malformed VSchema JSON: unknown field %q", k)}
		}
	}

	switch {
	case hasSingle && hasMulti:
		return nil, 0, &ConfigError{Reason: `column_vindex must set either "column" or "columns", not both`}
	case hasSingle:
		ncols = 1
	case hasMulti:
		if multiCount == 0 {
			return nil, 0, &ConfigError{Reason: `column_vindex "columns" must be non-empty`}
		}
		ncols = multiCount
	default:
		return nil, 0, &ConfigError{Reason: `column_vindex must set "column" or "columns"`}
	}
	return vnameSlice, ncols, nil
}

// validateVSchemaJSON performs the canonical checks that a typed decoder does
// not own: duplicate-member rejection and NUL-free decoded strings. The index
// is byte-backed and bounded; decoded-key hashes are computed directly from
// string tokens, so identities are never materialized as Go strings.
// Nested module (x/vitessroute/go.mod) cannot import root internal/memlife; retention is bounded to needed <= 4096.
var vschemaIndexPool = sync.Pool{
	New: func() any {
		buf := make([]vibejson.IndexEntry, 0, 64)
		return &buf
	},
}

type vschemaSeenEntry struct {
	hash uint32
	node vibejson.Node
}

type vschemaOpenSeenEntry struct {
	hash uint32
	used bool
	node vibejson.Node
}

func validateVSchemaNode(node vibejson.Node) error {
	switch node.Kind() {
	case document.String:
		if jsonStringContainsNUL(node) {
			return errors.New("NUL in decoded string")
		}
	case document.Array:
		iter, _ := node.ArrayIter()
		for value, ok := iter.Next(); ok; value, ok = iter.Next() {
			if err := validateVSchemaNode(value); err != nil {
				return err
			}
		}
	case document.Object:
		count, _ := node.ObjectLen()
		iter, _ := node.ObjectIter()
		if count <= 16 {
			var seenBuf [16]vschemaSeenEntry
			seenLen := 0
			for key, value, ok := iter.Next(); ok; key, value, ok = iter.Next() {
				if jsonStringContainsNUL(key) {
					return errors.New("NUL in decoded object member")
				}
				hash := hashDecodedJSONString(key)
				found := false
				for i := range seenLen {
					if seenBuf[i].hash == hash {
						found = true
						if duplicateVSchemaKey(node, key, seenBuf[i].node) {
							return fmt.Errorf("duplicate object member %s", key.Raw().Bytes())
						}
						break
					}
				}
				if !found {
					seenBuf[seenLen] = vschemaSeenEntry{hash: hash, node: key}
					seenLen++
				}
				if err := validateVSchemaNode(value); err != nil {
					return err
				}
			}
			return nil
		}
		size := 32
		for size < count*2 {
			size <<= 1
		}
		mask := uint32(size - 1)
		seen := make([]vschemaOpenSeenEntry, size)
		for key, value, ok := iter.Next(); ok; key, value, ok = iter.Next() {
			if jsonStringContainsNUL(key) {
				return errors.New("NUL in decoded object member")
			}
			hash := hashDecodedJSONString(key)
			slot := hash & mask
			for {
				entry := &seen[slot]
				if !entry.used {
					entry.used = true
					entry.hash = hash
					entry.node = key
					break
				}
				if entry.hash == hash {
					if duplicateVSchemaKey(node, key, entry.node) {
						return fmt.Errorf("duplicate object member %s", key.Raw().Bytes())
					}
					break
				}
				slot = (slot + 1) & mask
			}
			if err := validateVSchemaNode(value); err != nil {
				return err
			}
		}
	}
	return nil
}

func duplicateVSchemaKey(object, current, first vibejson.Node) bool {
	currentRaw := current.Raw().Bytes()
	if jsoncmp.RawStringEqual(currentRaw, current.Entry.Flags(), first.Raw().Bytes(), first.Entry.Flags()) {
		return true
	}
	// A hash collision is rare, but all earlier keys in the same object must be
	// checked so a later duplicate of either colliding spelling is still closed.
	iter, _ := object.ObjectIter()
	for key, _, ok := iter.Next(); ok && key.Entry != current.Entry; key, _, ok = iter.Next() {
		if hashDecodedJSONString(key) == hashDecodedJSONString(current) &&
			jsoncmp.RawStringEqual(currentRaw, current.Entry.Flags(), key.Raw().Bytes(), key.Entry.Flags()) {
			return true
		}
	}
	return false
}

func hashDecodedJSONString(node vibejson.Node) uint32 {
	const (
		offset32 = uint32(2166136261)
		prime32  = uint32(16777619)
	)
	raw := node.Raw().Bytes()
	hash := offset32
	if node.Entry.Flags()&document.TapeFlagEscaped == 0 {
		for _, b := range raw[1 : len(raw)-1] {
			hash = (hash ^ uint32(b)) * prime32
		}
		return hash
	}
	iter := jsoncmp.StringByteIter{Raw: raw[1 : len(raw)-1]}
	for b, ok := iter.Next(); ok; b, ok = iter.Next() {
		hash = (hash ^ uint32(b)) * prime32
	}
	return hash
}

func jsonStringContainsNUL(node vibejson.Node) bool {
	raw := node.Raw().Bytes()
	if node.Entry.Flags()&document.TapeFlagEscaped == 0 {
		return bytes.IndexByte(raw[1:len(raw)-1], 0) >= 0
	}
	iter := jsoncmp.StringByteIter{Raw: raw[1 : len(raw)-1]}
	for b, ok := iter.Next(); ok; b, ok = iter.Next() {
		if b == 0 {
			return true
		}
	}
	return false
}

// Mapper returns the distribution.Mapper bound to table, or a typed *ConfigError
// if the table is not defined in the keyspace.
func (k *Keyspace) Mapper(table string) (distribution.Mapper, error) {
	idx, ok := k.tableIdx.GetString(table)
	if !ok {
		return nil, &ConfigError{Reason: fmt.Sprintf("table %q is not defined in the keyspace", table)}
	}
	return k.mappers[idx], nil
}

// Vindex returns the distribution.Mapper for a named vindex, or a typed
// *ConfigError if it is not defined in the keyspace.
func (k *Keyspace) Vindex(name string) (distribution.Mapper, error) {
	idx, ok := k.vindexIdx.GetString(name)
	if !ok {
		return nil, &ConfigError{Reason: fmt.Sprintf("vindex %q is not defined in the keyspace", name)}
	}
	return k.mappers[idx], nil
}

// Tables returns the names of the tables bound in the keyspace, sorted.
func (k *Keyspace) Tables() []string {
	names := make([]string, 0, k.tableIdx.Len())
	k.tableIdx.Iterate(func(key []byte, _ uint32) bool {
		names = append(names, string(key))
		return true
	})
	slices.Sort(names)
	return names
}

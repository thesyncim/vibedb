//go:build !norepl

package main

import (
	"encoding/json"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibekit/bytemap"
)

// devManifestFieldMap stores manifest JSON object fields in a lazy
// bytemap.Table[uint32] paired with a contiguous json.RawMessage value slice.
type devManifestFieldMap struct {
	index  bytemap.Table[uint32]
	values []json.RawMessage
}

func (m *devManifestFieldMap) len() int {
	return m.index.Len()
}

func (m *devManifestFieldMap) has(key string) bool {
	return m.index.HasString(key)
}

func (m *devManifestFieldMap) hasBytes(key []byte) bool {
	return m.index.Has(key)
}

func (m *devManifestFieldMap) get(key string) (json.RawMessage, bool) {
	idx, ok := m.index.GetString(key)
	if !ok {
		return nil, false
	}
	return m.values[idx], true
}

func (m *devManifestFieldMap) value(key string) json.RawMessage {
	v, _ := m.get(key)
	return v
}

func (m *devManifestFieldMap) set(key string, val json.RawMessage) {
	if idx, ok := m.index.GetString(key); ok {
		m.values[idx] = val
		return
	}
	idx := uint32(len(m.values))
	m.values = append(m.values, val)
	m.index.PutString(key, idx)
}

func (m *devManifestFieldMap) setBytes(key []byte, val json.RawMessage) {
	if idx, ok := m.index.Get(key); ok {
		m.values[idx] = val
		return
	}
	idx := uint32(len(m.values))
	m.values = append(m.values, val)
	m.index.Put(key, idx)
}

func (m *devManifestFieldMap) delete(key string) {
	if idx, deleted := m.index.DeleteString(key); deleted {
		m.values[idx] = nil
	}
}

func (m *devManifestFieldMap) iterate(fn func(key []byte, val json.RawMessage) bool) {
	m.index.Iterate(func(key []byte, idx uint32) bool {
		return fn(key, m.values[idx])
	})
}

func (m *devManifestFieldMap) reserve(n int) {
	if n <= 0 {
		return
	}
	m.index.Reserve(n)
	if cap(m.values) < n {
		vals := make([]json.RawMessage, len(m.values), n)
		copy(vals, m.values)
		m.values = vals
	}
}

// devManifestFields borrows values from immutable file bytes. Only the
// index is temporary. Keep the original spelling for retained-file checks.
func devManifestFields(raw []byte, groups *[]json.RawMessage) (devManifestFieldMap, error) {
	var fields devManifestFieldMap
	var scratch [512]vibejson.IndexEntry
	index, err := vibejson.BuildIndex(raw, scratch[:])
	if err == document.ErrIndexFull {
		n, e := vibejson.RequiredIndexEntries(raw)
		if e != nil {
			return fields, e
		}
		index, err = vibejson.BuildIndex(raw, make([]vibejson.IndexEntry, n))
	}
	if err != nil {
		return fields, err
	}
	root := index.Root()
	it, ok := root.ObjectIter()
	if !ok {
		return fields, errDevCluster
	}
	count, _ := root.ObjectLen()
	fields.reserve(min(count, 16))
	for {
		key, value, ok := it.Next()
		if !ok {
			break
		}
		nameBytes, plain := key.StringBytes()
		var isGroups bool
		if plain {
			if fields.hasBytes(nameBytes) {
				return devManifestFieldMap{}, errDevCluster
			}
			fields.setBytes(nameBytes, value.Raw().Bytes())
			isGroups = groups != nil && string(nameBytes) == "groups"
		} else {
			var escaped string
			if err := json.Unmarshal(key.Raw().Bytes(), &escaped); err != nil {
				return devManifestFieldMap{}, err
			}
			if fields.has(escaped) {
				return devManifestFieldMap{}, errDevCluster
			}
			fields.set(escaped, value.Raw().Bytes())
			isGroups = groups != nil && escaped == "groups"
		}
		if isGroups {
			n, ok := value.ArrayLen()
			if !ok || n == 0 || n > devPhysicalMaxGroups {
				return devManifestFieldMap{}, errDevCluster
			}
			items, _ := value.ArrayIter()
			values := make([]json.RawMessage, 0, n+1)
			for range n {
				item, _ := items.Next()
				values = append(values, item.Raw().Bytes())
			}
			*groups = values
		}
	}
	if groups != nil && fields.value("groups") == nil {
		return devManifestFieldMap{}, errDevCluster
	}
	return fields, nil
}

func (source *devManifestFieldMap) groupBundle(split *devManifestFieldMap) ([]byte, error) {
	var fields devManifestFieldMap
	fields.reserve(5)
	fields.set("child_registry", split.value("child_registry"))
	for _, key := range [...]string{"wal", "sql", "route", "members"} {
		fields.set(key, source.value(key))
		source.delete(key)
	}
	return orderedDevManifestObject(fields, []string{"wal", "sql", "route", "child_registry", "members"})
}

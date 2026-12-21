package main

import (
	"encoding/json"

	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/document"
)

// devManifestFields borrows values from immutable file bytes. Only the
// index is temporary. Keep the original spelling for retained-file checks.
func devManifestFields(raw []byte, groups *[]json.RawMessage) (map[string]json.RawMessage, error) {
	var scratch [512]vibejson.IndexEntry
	index, err := vibejson.BuildIndex(raw, scratch[:])
	if err == document.ErrIndexFull {
		n, e := vibejson.RequiredIndexEntries(raw)
		if e != nil {
			return nil, e
		}
		index, err = vibejson.BuildIndex(raw, make([]vibejson.IndexEntry, n))
	}
	if err != nil {
		return nil, err
	}
	root := index.Root()
	it, ok := root.ObjectIter()
	if !ok {
		return nil, errDevCluster
	}
	count, _ := root.ObjectLen()
	fields := make(map[string]json.RawMessage, min(count, 16))
	for {
		key, value, ok := it.Next()
		if !ok {
			break
		}
		nameBytes, plain := key.StringBytes()
		name := string(nameBytes)
		if !plain {
			var escaped string
			if err := json.Unmarshal(key.Raw().Bytes(), &escaped); err != nil {
				return nil, err
			}
			name = escaped
		}
		if _, dup := fields[name]; dup {
			return nil, errDevCluster
		}
		fields[name] = value.Raw().Bytes()
		if groups != nil && name == "groups" {
			n, ok := value.ArrayLen()
			if !ok || n == 0 || n > devPhysicalMaxGroups {
				return nil, errDevCluster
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
	if groups != nil && fields["groups"] == nil {
		return nil, errDevCluster
	}
	return fields, nil
}

func devGroupBundle(source, split map[string]json.RawMessage) ([]byte, error) {
	fields := map[string]json.RawMessage{"child_registry": split["child_registry"]}
	for _, key := range []string{"wal", "sql", "route", "members"} {
		fields[key] = source[key]
		delete(source, key)
	}
	return orderedDevManifestObject(fields, []string{"wal", "sql", "route", "child_registry", "members"})
}

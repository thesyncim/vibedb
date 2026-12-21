package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestDevManifestFields(t *testing.T) {
	for _, count := range []int{1, 1024} {
		group := `{"value": [` + strings.Repeat("0,", count) + `1e+2], "path":"a\u002fb"}`
		raw := []byte(`{"gr\u006fups":[` + group + `],"read_authority":null}`)
		var groups []json.RawMessage
		fields, err := devManifestFields(raw, &groups)
		if err != nil {
			t.Fatal(err)
		}
		if len(groups) != 1 || string(groups[0]) != group || &groups[0][0] != &raw[bytes.Index(raw, []byte(group))] {
			t.Fatal("group bytes copied or changed")
		}
		if validateDevReadAuthorityFields(fields, nil) == nil {
			t.Fatal("accepted explicit null")
		}
		got, err := orderedDevManifestObject(fields, []string{"read_authority", "groups"})
		if err != nil || string(got) != `{"read_authority":null,"groups":[`+group+`]}` || cap(got) != len(got) {
			t.Fatalf("manifest length %d capacity %d error %v", len(got), cap(got), err)
		}
	}
	for _, raw := range []string{`null`, `{}`, `{"groups":[]}`, `{"groups":[{}]}x`, `{"groups":[{}],"gr\u006fups":[{}]}`, `{"groups":[` + strings.Repeat("{},", devPhysicalMaxGroups) + `{}]}`} {
		var groups []json.RawMessage
		if _, err := devManifestFields([]byte(raw), &groups); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

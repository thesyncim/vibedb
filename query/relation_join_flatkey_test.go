package query

import (
	"bytes"
	"strings"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestFindFlatObjectKeyLastWinsNestedContainers(t *testing.T) {
	cases := []struct {
		name      string
		raw       string
		key       string
		wantOK    bool
		wantFound bool
		wantVal   string
	}{
		{
			name:      "skip nested object",
			raw:       `{"meta":{"id":"inner","a":{"b":1}},"id":"outer"}`,
			key:       "id",
			wantOK:    true,
			wantFound: true,
			wantVal:   `"outer"`,
		},
		{
			name:      "skip nested array and escaped quotes",
			raw:       `{"tags":["a\"b}","{c}","]d"],"nested":{"x":"} ] \\\" ok"},"role":"admin"}`,
			key:       "role",
			wantOK:    true,
			wantFound: true,
			wantVal:   `"admin"`,
		},
		{
			name:      "last wins across nested sibling",
			raw:       `{"status":"old","payload":{"status":"inner","arr":[1,2,3]},"status":"new"}`,
			key:       "status",
			wantOK:    true,
			wantFound: true,
			wantVal:   `"new"`,
		},
		{
			name:      "absent after nested containers",
			raw:       `{"a":{"b":[1,{"c":"d"}]},"e":[]}`,
			key:       "missing",
			wantOK:    true,
			wantFound: false,
		},
		{
			name:   "deep nesting >64 falls back",
			raw:    `{"d":` + strings.Repeat("[", 65) + "1" + strings.Repeat("]", 65) + `,"id":9}`,
			key:    "id",
			wantOK: false,
		},
		{
			name:   "mismatched closer falls back",
			raw:    `{"a":{"b":1],"id":2}`,
			key:    "id",
			wantOK: false,
		},
		{
			name:   "unterminated nested string falls back",
			raw:    `{"a":{"b":"unterminated}`,
			key:    "id",
			wantOK: false,
		},
		{
			name:   "escaped key still falls back",
			raw:    `{"i\u0064":1}`,
			key:    "id",
			wantOK: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			got, found, ok := findFlatObjectKeyLastWins(raw, tc.key)
			if ok != tc.wantOK {
				t.Fatalf("ok=%v, want %v (got=%q found=%v)", ok, tc.wantOK, got, found)
			}
			if !ok {
				return
			}
			if found != tc.wantFound {
				t.Fatalf("found=%v, want %v (got=%q)", found, tc.wantFound, got)
			}
			if found && string(got) != tc.wantVal {
				t.Fatalf("val=%q, want %q", got, tc.wantVal)
			}
			cp, err := vibejson.CompilePointer("/" + tc.key)
			if err != nil {
				t.Fatal(err)
			}
			ref, refFound, refErr := cp.GetRawTrusted(raw)
			if refErr != nil || refFound != found || (found && !bytes.Equal(ref.Bytes(), got)) {
				t.Fatalf("oracle mismatch: got=(%q,%v) oracle=(%q,%v,%v)", got, found, ref.Bytes(), refFound, refErr)
			}
		})
	}
}

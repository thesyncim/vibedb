package main

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestDevNestedManifestWireCompatibility(t *testing.T) {
	group := devPrepareManifest{Root: "/tmp/č<&>", MemberID: ^uint64(0), Table: "a\nb", Members: []devPrepareMember{}}
	for _, groups := range [][]devPrepareManifest{nil, {}, {{}, group}} {
		plan := devPrepareNodeManifest{Root: "tmp", Groups: groups}
		want, err := vibejson.Marshal(&plan)
		if err != nil {
			t.Fatal(err)
		}
		got, err := encodeDevNodePlan(&plan)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("nested node plan changed canonical bytes: %v", err)
		}
	}
}

package main

import (
	"bytes"
	"os"
	"testing"
)

func TestGeneratedManifestCodecCurrent(t *testing.T) {
	t.Chdir("../..")
	actual, err := os.ReadFile("cluster_dev_wire_generated.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(actual, generate()) {
		t.Fatal("manifest fields changed, regenerate cmd/vibedb")
	}
}

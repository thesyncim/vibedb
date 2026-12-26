package main

import (
	"bytes"
	"os"
	"testing"
)

func TestGeneratedManifestCodecCurrent(t *testing.T) {
	t.Chdir("../../..")
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			t.Chdir(target.dir)
			actual, err := os.ReadFile(target.output)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(actual, generate(target)) {
				t.Fatalf("manifest fields changed, regenerate %s", target.dir)
			}
		})
	}
}

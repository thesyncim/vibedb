//go:build !norepl

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestVoterCorruptSeed(t *testing.T) {
	src, c := voterFixture(t)
	var stream bytes.Buffer
	if e := writeVoterFiles(&stream, src, c, 1); e != nil {
		t.Fatal(e)
	}
	b := stream.Bytes()
	// The fixture uses each file's name as its content, so the final
	// occurrence is the payload, not the tar header.
	at := bytes.LastIndex(b, []byte("node-2/group-1/member.vdb"))
	if at < 0 {
		t.Fatal("missing member")
	}
	if e := readVoterFiles(bytes.NewReader(b[:len(b)-1]), t.TempDir(), 2); e == nil {
		t.Fatal("accepted truncated trailer")
	}
	b[at] ^= 1
	if e := readVoterFiles(bytes.NewReader(b), t.TempDir(), 2); e == nil || !strings.Contains(e.Error(), "checksum mismatch") {
		t.Fatalf("damaged seed: %v", e)
	}
}

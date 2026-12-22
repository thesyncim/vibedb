package main

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftservice"
)

func TestClusterDevForwardsDivergence(t *testing.T) {
	report := raftservice.ReplicaDivergenceReport + " group=01 undecided\n"
	var shown bytes.Buffer
	forwardDivergence(&shown, []byte("RF3 ready\n"+report+"other output\n"))
	if shown.String() != report {
		t.Fatalf("shown = %q", shown.String())
	}
}

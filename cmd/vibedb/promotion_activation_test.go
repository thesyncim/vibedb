//go:build !norepl

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

func activationPair(t testing.TB) ([2]*remoteVoter, dbimage.Job) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, dbimage.Directory), 0700); err != nil {
		t.Fatal(err)
	}
	job := dbimage.Job{ID: strings.Repeat("a", 64), Root: root, RaftTail: true, Online: "base", Phase: "active", Schemas: []string{"items"}, Completed: 3}
	var pair [2]*remoteVoter
	for i := range pair {
		pair[i] = &remoteVoter{root: root, child: &devChild{done: make(chan struct{})}, activation: make(chan []byte, 1), installed: make(chan error, 1)}
	}
	return pair, job
}

func TestVoterDecisionDispatch(t *testing.T) {
	pair, job := activationPair(t)
	job.Pending = "next"
	if err := savePromotion(job); err != nil {
		t.Fatal(err)
	}
	if activateRemoteVoters(pair) == nil || len(pair[0].activation)+len(pair[1].activation) != 0 {
		t.Fatal("dispatched an incomplete cut")
	}
	job.Pending = ""
	if err := savePromotion(job); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- activateRemoteVoters(pair) }()
	// Neither worker can acknowledge until both records are available.
	a, b := <-pair[0].activation, <-pair[1].activation
	if &a[0] != &b[0] {
		t.Fatal("workers received separate snapshots")
	}
	pair[0].installed <- nil
	select {
	case <-done:
		t.Fatal("one reply opened the gate")
	default:
	}
	pair[1].installed <- nil
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func BenchmarkVoterDecisionDispatch(b *testing.B) {
	pair, job := activationPair(b)
	if err := savePromotion(job); err != nil {
		b.Fatal(err)
	}
	for _, v := range pair {
		go func() {
			for range v.activation {
				v.installed <- nil
			}
		}()
		defer close(v.activation)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := activateRemoteVoters(pair); err != nil {
			b.Fatal(err)
		}
	}
}

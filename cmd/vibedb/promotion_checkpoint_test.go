package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

func TestPromotionRaftCheckpointReplay(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, dbimage.Directory), 0700); err != nil {
		t.Fatal(err)
	}
	base := snapshot.Position{Base: strings.Repeat("a", 64)}
	first := snapshot.Position{Base: base.Base, End: 100, Digest: [32]byte{1}}
	next := snapshot.Position{Base: base.Base, End: 200, Digest: [32]byte{2}}
	job := dbimage.Job{Root: root, RaftTail: true, ID: strings.Repeat("b", 64), Phase: "prepared", Schemas: []string{"orders"}, Online: base.String(), Completed: 3}
	current := func() dbimage.Job {
		j, err := dbimage.ReadJob(root)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	calls := 0
	tail := promotionTail{job: &job, replicate: func(snapshot.Position) error {
		calls++
		if pending := current(); pending.Pending == "" || pending.Pending != job.Pending || pending.CaughtUp != job.CaughtUp {
			t.Fatalf("missing durable replay intent %+v", pending)
		}
		return nil
	}}
	if err := tail.advance(base, first); err != nil {
		t.Fatal(err)
	}
	// The supervisor exits after the Raft acknowledgement and before
	// another checkpoint. Replay must cover exactly the previous cut.
	job = current()
	if err := tail.advance(base, next); err == nil {
		t.Fatal("overwrote a pending cut")
	}
	if err := tail.advance(base, first); err != nil {
		t.Fatal(err)
	}
	if err := tail.advance(first, next); err != nil {
		t.Fatal(err)
	}
	if rec := current(); rec.CaughtUp != first.String() || rec.Pending != next.String() || calls != 3 {
		t.Fatal(rec, calls)
	}
	job.Phase = "active"
	if err := savePromotion(job); err != nil {
		t.Fatal(err)
	}
	if err := dbimage.RequireActive(root); err != nil || current().CaughtUp != next.String() {
		t.Fatal(current(), err)
	}
}

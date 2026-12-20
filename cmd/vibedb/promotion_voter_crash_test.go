package main

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

func TestVoterReceiverCrash(t *testing.T) {
	const env = "VIBEDB_TEST_CRASH_RECEIVER"
	if root := os.Getenv(env); root != "" {
		if err := receivePromotionVoter(root, "", 2); err != nil {
			t.Fatal(err)
		}
		return
	}
	src, c := voterFixture(t)
	root := filepath.Join(t.TempDir(), "rf3-crash")
	job := dbimage.Job{ID: strings.Repeat("a", 64), Root: root, RaftTail: true, Online: "base", Phase: "prepared", Schemas: []string{"items"}, Completed: 3}
	raw, err := job.Encode()
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("node-2/serve-rf3.vibejson"))
	stage := voterStage(root, job.ID, 2, sum)
	foreign := voterStage(root, job.ID, 3, sum)
	if err := os.WriteFile(foreign, []byte("other voter"), 0600); err != nil {
		t.Fatal(err)
	}
	// Kill once while the receiver is writing a file, then again after
	// publication but before admission. Only the first crash needs a seed.
	for attempt, greeting := range []byte{'S', 'S', 'R'} {
		func() {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestVoterReceiverCrash$")
			cmd.Env = append(os.Environ(), env+"="+root)
			cmd.Stderr = os.Stderr
			in, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err = cmd.Start(); err != nil {
				t.Fatal(err)
			}
			timer := time.AfterFunc(30*time.Second, func() { cmd.Process.Kill() })
			defer timer.Stop()
			defer func() { cmd.Process.Kill(); cmd.Wait() }()
			if _, err = in.Write(sum[:]); err != nil {
				t.Fatal(err)
			}
			if err = binary.Write(in, binary.BigEndian, uint32(len(raw))); err != nil {
				t.Fatal(err)
			}
			if _, err = in.Write(raw); err != nil {
				t.Fatal(err)
			}
			expect := func(want byte) {
				t.Helper()
				if got, e := voterByte(out); e != nil || got != want {
					t.Fatalf("attempt %d: wanted %q, got %q (%v)", attempt, want, got, e)
				}
			}
			expect(greeting)
			partial := filepath.Join(stage, "node-2/group-1/member.vdb")
			if attempt == 0 {
				if err = os.Truncate(filepath.Join(src, "node-2/group-1/member.vdb"), 2<<20); err != nil {
					t.Fatal(err)
				}
				r, w := io.Pipe()
				done := make(chan error, 1)
				go func() { e := writeVoterFiles(w, src, c, 1); w.CloseWithError(e); done <- e }()
				_, err = io.CopyN(in, r, 1<<20)
				r.Close()
				<-done
				if err != nil {
					t.Fatal(err)
				}
				if f, e := os.Stat(partial); e != nil || f.Size() == 0 {
					t.Fatal("missing partial file", e)
				}
				return
			}
			if _, e := os.Lstat(partial); !errors.Is(e, os.ErrNotExist) {
				t.Fatal("stale partial file", e)
			}
			if attempt == 1 {
				if err = writeVoterFiles(in, src, c, 1); err != nil {
					t.Fatal(err)
				}
			}
			expect('I')
			if _, e := dbimage.ReadJob(root); e != nil {
				t.Fatal(e)
			}
			if e := dbimage.RequireActive(root); e == nil {
				t.Fatal("unadmitted seed can serve")
			}
		}()
	}
	if b, e := os.ReadFile(foreign); e != nil || string(b) != "other voter" {
		t.Fatal("unrelated voter changed", e)
	}
}

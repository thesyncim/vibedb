//go:build !norepl

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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
		if err := receivePromotionVoter(root, "", 2, voterRecovery{serve: true}); err != nil {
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
	// Kill during a file, before the next retry reaches that file, and
	// after publication but before admission.
	for attempt, greeting := range []byte{'S', 'C', 'C', 'R'} {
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
				return
			} // Die again before receiving the first member.
			if attempt == 2 {
				var sent int64
				if err = streamVoterFiles(countSeedBytes{in, &sent}, src, c, 1, out); err != nil {
					t.Fatal(err)
				}
				if sent >= 1600<<10 {
					t.Fatalf("resume sent %d bytes for 2 MiB seed", sent)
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

type countSeedBytes struct {
	io.Writer
	total *int64
}

func (c countSeedBytes) Write(b []byte) (int, error) {
	n, e := c.Writer.Write(b)
	*c.total += int64(n)
	return n, e
}

func TestVoterResumeIntegrity(t *testing.T) {
	src, c := voterFixture(t)
	const name = "node-2/group-1/member.vdb"
	if err := os.Truncate(filepath.Join(src, name), 1<<20); err != nil {
		t.Fatal(err)
	}
	var offset [8]byte
	binary.BigEndian.PutUint64(offset[:], 1<<20+1)
	if err := streamVoterFiles(io.Discard, src, c, 1, bytes.NewReader(offset[:])); err == nil {
		t.Fatal("oversized resume offset")
	}
	binary.BigEndian.PutUint64(offset[:], 1<<20)
	var wire bytes.Buffer
	if err := streamVoterFiles(&wire, src, c, 1, bytes.NewReader(offset[:])); err != nil {
		t.Fatal(err)
	}
	if wire.Len() >= 64<<10 {
		t.Fatal("retained member was transmitted")
	}
	previous := t.TempDir()
	if err := os.MkdirAll(filepath.Dir(filepath.Join(previous, name)), 0700); err != nil {
		t.Fatal(err)
	}
	retained, err := os.OpenRoot(previous)
	if err != nil {
		t.Fatal(err)
	}
	defer retained.Close()
	data, err := os.ReadFile(filepath.Join(src, name))
	if err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range []bool{false, true} {
		if corrupt {
			data[0] ^= 1
		}
		if err := os.WriteFile(filepath.Join(previous, name), data, 0600); err != nil {
			t.Fatal(err)
		}
		var offers bytes.Buffer
		r := &voterPrefix{wire: bytes.NewReader(wire.Bytes()), previous: retained, offsets: &offers}
		before, e := os.Stat(filepath.Join(previous, name))
		if e != nil {
			t.Fatal(e)
		}
		stage := t.TempDir()
		err = readVoterFiles(r, stage, 2)
		if err == nil && privateVoterFile(before) {
			after, e := os.Stat(filepath.Join(stage, name))
			if e != nil || !os.SameFile(before, after) {
				t.Fatal("rewrote retained file", e)
			}
		}
		if !bytes.Equal(offers.Bytes(), offset[:]) {
			t.Fatal("wrong offset")
		}
		if corrupt {
			if err == nil || err.Error() != "promotion voter seed checksum mismatch" {
				t.Fatal("corrupt prefix", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

func BenchmarkVoterResumeSender(b *testing.B) {
	src, c := voterFixture(b)
	if err := os.Truncate(filepath.Join(src, "node-2/group-1/member.vdb"), 1<<20); err != nil {
		b.Fatal(err)
	}
	for _, n := range []int{0, 1 << 19, 1 << 20} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			var offset [8]byte
			binary.BigEndian.PutUint64(offset[:], uint64(n))
			var sent int64
			sink := countSeedBytes{io.Discard, &sent}
			var r bytes.Reader
			b.ReportAllocs()
			for b.Loop() {
				sent = 0
				var offsets io.Reader
				if n > 0 {
					r.Reset(offset[:])
					offsets = &r
				}
				if err := streamVoterFiles(sink, src, c, 1, offsets); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(sent), "wire-B/op")
		})
	}
}

func TestVoterResumeSharedPrefix(t *testing.T) {
	src, c := voterFixture(t)
	const name = "node-2/group-1/member.vdb"
	if err := os.Truncate(filepath.Join(src, name), 1<<20); err != nil {
		t.Fatal(err)
	}
	prior := t.TempDir()
	path := filepath.Join(prior, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(src, name))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data[:1<<19], 0600); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "shared")
	if err = os.Link(path, other); err != nil {
		t.Skip(err)
	}
	old, err := os.OpenRoot(prior)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	var wire bytes.Buffer
	var offset [8]byte
	binary.BigEndian.PutUint64(offset[:], 1<<19)
	if err = streamVoterFiles(&wire, src, c, 1, bytes.NewReader(offset[:])); err != nil {
		t.Fatal(err)
	}
	if err = readVoterFiles(&voterPrefix{wire: &wire, previous: old, offsets: io.Discard}, t.TempDir(), 2); err != nil {
		t.Fatal(err)
	}
	if info, e := os.Stat(other); e != nil || info.Size() != 1<<19 {
		t.Fatal("modified shared prefix", e)
	}
}

func BenchmarkVoterResumeReceiver(b *testing.B) {
	src, c := voterFixture(b)
	const name = "node-2/group-1/member.vdb"
	const size = 8 << 20
	if err := os.Truncate(filepath.Join(src, name), size); err != nil {
		b.Fatal(err)
	}
	var offset [8]byte
	binary.BigEndian.PutUint64(offset[:], size)
	var wire bytes.Buffer
	if err := streamVoterFiles(&wire, src, c, 1, bytes.NewReader(offset[:])); err != nil {
		b.Fatal(err)
	}
	for _, mode := range []string{"shared", "private"} {
		b.Run(mode, func(b *testing.B) {
			prior := b.TempDir()
			stage := filepath.Join(b.TempDir(), "stage")
			path := filepath.Join(prior, name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				b.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join(src, name))
			if err != nil {
				b.Fatal(err)
			}
			if err = os.WriteFile(path, data, 0600); err != nil {
				b.Fatal(err)
			}
			old, err := os.OpenRoot(prior)
			if err != nil {
				b.Fatal(err)
			}
			defer old.Close()
			link := filepath.Join(prior, "shared")
			b.ReportAllocs()
			b.SetBytes(size)
			for b.Loop() {
				b.StopTimer()
				if mode == "shared" {
					if err = os.Link(path, link); err != nil {
						b.Fatal(err)
					}
				}
				r := &voterPrefix{wire: bytes.NewReader(wire.Bytes()), previous: old, offsets: io.Discard}
				b.StartTimer()
				if err = readVoterFiles(r, stage, 2); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				if mode == "shared" {
					if err = os.Remove(link); err != nil {
						b.Fatal(err)
					}
				}
				if err = os.Rename(filepath.Join(stage, name), path); err != nil {
					b.Fatal(err)
				}
				if err = os.RemoveAll(stage); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

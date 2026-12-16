//go:build darwin || linux

package raftstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

const crashPhaseEnv = "VIBEDB_TEST_RAFT_WAL_PHASE"

func crashBatch(incarnation, id, index uint64, payload string) raftmodel.PersistBatch {
	return raftmodel.PersistBatch{NodeIncarnation: incarnation, ReadyID: id, HardState: hard(index, index), Entries: []*pb.Entry{entry(index, index, payload)}, MustSync: true}
}

// The child writes only in the temporary working directory chosen by the
// parent. Pause inside Persist so SIGKILL cannot run Close or cleanup hooks.
func TestWALCrashWriter(t *testing.T) {
	phase := os.Getenv(crashPhaseEnv)
	if phase == "" {
		t.Skip("requires parent crash test")
	}
	cut := func() {
		if _, err := io.WriteString(os.Stdout, "!"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		t.Fatal("parent did not kill writer")
	}
	opts := testOptions()
	if phase == "restart-fence" || phase == "restart-write" {
		store, err := Open("crash.wal", testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), opts)
		if err != nil {
			t.Fatal(err)
		}
		inc, err := store.BeginIncarnation()
		if err != nil {
			t.Fatal(err)
		}
		if phase == "restart-fence" {
			if inc != 2 {
				t.Fatalf("restart incarnation %d", inc)
			}
			cut()
		}
		if inc != 3 {
			t.Fatalf("second restart incarnation %d", inc)
		}
		if err := store.Persist(crashBatch(inc, 1, 3, "replacement")); err != nil {
			t.Fatal(err)
		}
		cut()
	}
	store, err := Create("crash.wal", testIdentity(), testKey(), testBootstrap(), opts)
	if err != nil {
		t.Fatal(err)
	}
	inc, err := store.BeginIncarnation()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Persist(crashBatch(inc, 1, 2, "acknowledged")); err != nil {
		t.Fatal(err)
	}
	write := store.options.ops.writeAt
	store.options.ops.writeAt = func(f *os.File, data []byte, off int64) (int, error) {
		if (phase == "torn" || phase == "large-torn") && off >= HeaderBytes {
			if n, err := write(f, data[:len(data)/2], off); err != nil || n != len(data)/2 {
				t.Fatalf("partial append %d %v", n, err)
			}
			cut()
		}
		return write(f, data, off)
	}
	barrier := testRecordBarrier(store)
	store.options.ops.recordBarrier = func(f *os.File) error {
		if phase == "before-sync" {
			cut()
		}
		if err := barrier(f); err != nil {
			return err
		}
		if phase == "after-sync" {
			cut()
		}
		return nil
	}
	value := "second"
	if phase == "large-torn" {
		value = strings.Repeat("x", 160<<10)
	}
	if err := store.Persist(crashBatch(inc, 2, 3, value)); err != nil {
		t.Fatal(err)
	}
	if phase == "ack" {
		cut()
	}
	t.Fatal("missed crash point", phase)
}

func killWALWriter(t *testing.T, dir, phase string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestWALCrashWriter$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), crashPhaseEnv+"="+phase)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var mark [1]byte
	_, readErr := io.ReadFull(out, mark[:])
	if mark[0] != '!' {
		diagnostic, _ := io.ReadAll(io.LimitReader(out, 4096))
		_ = cmd.Process.Kill()
		t.Fatalf("%s child missed crash point: %s%s (%v)", phase, mark, diagnostic, cmd.Wait())
	}
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	var exit *exec.ExitError
	if readErr != nil || mark[0] != '!' || killErr != nil || !errors.As(waitErr, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("crash handshake %q read=%v kill=%v wait=%v", mark, readErr, killErr, waitErr)
	}

}

func TestWALProcessCrash(t *testing.T) {
	t.Run("repeated-restart", func(t *testing.T) {
		dir := t.TempDir()
		// Kill after a torn append, after fencing the prior writer without
		// appending, and after committing a replacement at the torn index.
		for _, phase := range []string{"large-torn", "restart-fence", "restart-write"} {
			killWALWriter(t, dir, phase)
		}
		store, err := Open(filepath.Join(dir, "crash.wal"), testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), testOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		inc, err := store.BeginIncarnation()
		if err != nil || inc != 4 {
			t.Fatalf("incarnation %d: %v", inc, err)
		}
		for stale := uint64(1); stale < inc; stale++ {
			if err := store.Persist(crashBatch(stale, 2, 4, "stale")); !errors.Is(err, ErrInvalid) {
				t.Fatalf("stale writer %d: %v", stale, err)
			}
		}
		entries, err := store.Entries(2, 4, ^uint64(0))
		state, _, stateErr := store.InitialState()
		if err != nil || len(entries) != 2 || string(entries[0].Data) != "acknowledged" || string(entries[1].Data) != "replacement" || stateErr != nil || state.GetCommit() != 3 {
			t.Fatalf("replayed entries=%v state=%v errors=%v/%v", entries, state, err, stateErr)
		}
	})

	for _, phase := range []string{"torn", "before-sync", "after-sync", "ack"} {
		t.Run(phase, func(t *testing.T) {
			dir := t.TempDir()
			killWALWriter(t, dir, phase)
			path := filepath.Join(dir, "crash.wal")
			reopen := func() *Store {
				s, err := Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), testOptions())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return s
			}
			s := reopen()
			last, err := s.LastIndex()
			if err != nil || last < 2 || last > 3 || phase == "torn" && last != 2 || (phase == "after-sync" || phase == "ack") && last != 3 {
				t.Fatalf("last=%d err=%v", last, err)
			}
			state, _, err := s.InitialState()
			if err != nil || state.GetCommit() != last || state.GetTerm() != last {
				t.Fatalf("last=%d state=%v err=%v", last, state, err)
			}
			inc, err := s.BeginIncarnation()
			if err != nil || inc != 2 {
				t.Fatalf("incarnation=%d err=%v", inc, err)
			}
			if err := s.Persist(crashBatch(inc-1, 2, 3, "second")); !errors.Is(err, ErrInvalid) {
				t.Fatalf("old incarnation accepted: %v", err)
			}
			if err := s.Persist(crashBatch(inc, 1, last+1, "after-restart")); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			entries, err := reopen().Entries(2, last+2, ^uint64(0))
			if err != nil || len(entries) != int(last) || string(entries[0].Data) != "acknowledged" || last == 3 && string(entries[1].Data) != "second" || string(entries[len(entries)-1].Data) != "after-restart" {
				t.Fatalf("reopened entries=%v err=%v", entries, err)
			}
		})
	}
}

// Begin a second incarnation so the final reopen scans both anchored and
// tail records. Alternate sizes to exercise growth and reuse in each scan.
func TestWALRecoveryOwnsEntryBytes(t *testing.T) {
	path, s, opts := createTestStore(t)
	var want []string
	for round := 0; round < 2; round++ {
		inc, err := s.BeginIncarnation()
		if err != nil {
			t.Fatal(err)
		}
		for i, size := range []int{32, 8192, 128, 128} {
			value := strings.Repeat(string(rune('a'+len(want))), size)
			if err := s.Persist(crashBatch(inc, uint64(i+1), uint64(len(want)+2), value)); err != nil {
				t.Fatal(err)
			}
			want = append(want, value)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s, err = Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), opts)
		if err != nil {
			t.Fatal(err)
		}
		opened := s
		t.Cleanup(func() { _ = opened.Close() })
	}
	entries, err := s.Entries(2, 2+uint64(len(want)), ^uint64(0))
	if err != nil || len(entries) != len(want) {
		t.Fatalf("entries=%d err=%v", len(entries), err)
	}
	for i, e := range entries {
		if string(e.Data) != want[i] {
			t.Fatalf("entry %d changed during replay", i+2)
		}
	}
}

// Benchmark the authenticated replay path separately from generating the WAL.
func BenchmarkWALRecover(b *testing.B) {
	for _, count := range []int{1, 128} {
		b.Run(fmt.Sprintf("%d-records", count), func(b *testing.B) {
			path, s, opts := createTestStore(b)
			inc, err := s.BeginIncarnation()
			if err != nil {
				b.Fatal(err)
			}
			for i := 1; i <= count; i++ {
				if err := s.Persist(crashBatch(inc, uint64(i), uint64(i+1), "committed")); err != nil {
					b.Fatal(err)
				}
			}
			if err := s.Close(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				recovered, err := Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), opts)
				if err != nil {
					b.Fatal(err)
				}
				last, err := recovered.LastIndex()
				closeErr := recovered.Close()
				if err != nil || closeErr != nil || last != uint64(count+1) {
					b.Fatal(last, err, closeErr)
				}
			}
		})
	}
}

func TestWALStaleTailFencing(t *testing.T) {
	for _, mode := range []string{"complete", "torn", "damaged-current"} {
		t.Run(mode, func(t *testing.T) {
			path, s, opts := createTestStore(t)
			inc, err := s.BeginIncarnation()
			if err != nil {
				t.Fatal(err)
			}
			pos := s.current.walEnd
			if err := s.Persist(crashBatch(inc, 1, 2, "old")); err != nil {
				t.Fatal(err)
			}
			data := make([]byte, s.current.walEnd-pos)
			if _, err := s.file.ReadAt(data, pos); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			open := func() (*Store, error) {
				return Open(path, testIdentity(), testBootstrap().TopologyRecoveryEpoch, testKey(), opts)
			}
			install := func(b []byte) {
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				if _, err := f.WriteAt(b, pos); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "damaged-current" {
				data[recordPrefixBytes+32] ^= 1
			} else {
				// Recreate an older writer's stale tail at the exact next
				// sequence, with the original authenticated predecessor.
				install(make([]byte, len(data)))
				reopened, err := open()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := reopened.BeginIncarnation(); err != nil {
					t.Fatal(err)
				}
				if err := reopened.Close(); err != nil {
					t.Fatal(err)
				}
				if mode == "torn" {
					data = data[:len(data)/2]
				}
			}
			install(data)
			reopened, err := open()
			if reopened != nil {
				defer reopened.Close()
			}
			if mode != "torn" {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("expected corruption, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if last, err := reopened.LastIndex(); err != nil || last != 1 {
				t.Fatal(last, err)
			}
			if next, err := reopened.BeginIncarnation(); err != nil || next != 3 {
				t.Fatal(next, err)
			}
		})
	}
}

package snapshot

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestPublisherResumeProcessLoss(t *testing.T) {
	dir := os.Getenv("VIBEDB_PUBLISHER_LOSS_TEST")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeProcessLoss$")
		cmd.Env = append(os.Environ(), "VIBEDB_PUBLISHER_LOSS_TEST="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatal(err, string(out))
		}
	}
	if !child && os.Getenv("VIBEDB_REPEAT_OPEN") != "" {
		for i := range 2 {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeProcessLoss$")
			cmd.Env = append(os.Environ(), "VIBEDB_PUBLISHER_LOSS_TEST="+dir, "VIBEDB_OPEN_ONLY="+string(rune('1'+i)))
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(err, string(out))
			}
		}
	}
	torn := !child && os.Getenv("VIBEDB_PUBLISHER_TORN_HINT") != ""
	if torn {
		hint := filepath.Join(dir, "db.tables", ".publisher-retention-v1")
		raw, err := os.ReadFile(hint)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 1
		if err = os.WriteFile(hint, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if child && os.Getenv("VIBEDB_OPEN_ONLY") != "" {
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			first := 16
			if os.Getenv("VIBEDB_OPEN_ONLY") == "1" {
				execSQL(t, db, "UPDATE items SET kind='b' WHERE id=5")
				execSQL(t, db, "DELETE FROM items WHERE id=6")
			} else {
				first = 24
				execSQL(t, db, "UPDATE items SET kind='a' WHERE id=5")
				execSQL(t, db, "INSERT INTO items (id,kind) VALUES (6,'a')")
			}
			for i := first; i < first+8; i++ {
				if _, err := db.Exec(t.Context(), "INSERT INTO items (id,kind) VALUES (?,'a')", i); err != nil {
					t.Fatal(err)
				}
			}
		}
		os.Exit(0)
	}
	if child {
		if os.Getenv("VIBEDB_PUBLISHER_COLUMNAR") != "" {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (1,'a')")
		} else {
			seed(t, db)
		}
	}
	src := Source{Name: "publisher", DB: db}
	root := filepath.Join(dir, "repo")
	early := !child && os.Getenv("VIBEDB_PUBLISHER_EARLY") != ""
	if early {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (7,'a')")
		if os.Getenv("VIBEDB_PUBLISHER_OVERWRITE") != "" {
			for i := 8; i <= 15; i++ {
				if _, err := db.Exec(t.Context(), "INSERT INTO items (id,kind) VALUES (?,'a')", i); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	p, err := src.OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if child {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (2,'a')")
		pos := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if os.Getenv("VIBEDB_PUBLISHER_SUFFIX") != "" {
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (4,'a')")
			pos = step(t, p)
			if os.Getenv("VIBEDB_PUBLISHER_RECHECKPOINT") != "" {
				path := filepath.Join(dir, "db.tables", ".publisher-retention-v1")
				before, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if err = p.Checkpoint(t.Context()); err != nil {
					t.Fatal(err)
				}
				after, err := os.Stat(path)
				if err != nil || !os.SameFile(before, after) {
					t.Fatal("rewrote unchanged source index", err)
				}
			}
		}
		if os.Getenv("VIBEDB_PUBLISHER_PENDING") != "" {
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (5,'a')")
			execSQL(t, db, "INSERT INTO items (id,kind) VALUES (6,'a')")
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(pos.String()), 0600); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil {
		t.Fatal(err)
	}
	if torn {
		if p.Position().String() == string(raw) {
			t.Fatal("unverified hint used")
		}
		checkRows(t, root, p.Position().String(), 14)
		return
	}
	if p.Position().String() != string(raw) {
		t.Fatal("reseeded after crash", string(raw), p.Position())
	}
	if os.Getenv("VIBEDB_PUBLISHER_PENDING") != "" {
		base := p.Position()
		checkRows(t, root, base.String(), 3)
		next := step(t, p)
		if next.Base != base.Base || next.End <= base.End {
			t.Fatal("lost recovered suffix", base, next)
		}
		count := 5
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			count += 16
		}
		if early {
			count++
			if os.Getenv("VIBEDB_PUBLISHER_OVERWRITE") != "" {
				count += 8
			}
		}
		// The original journal stays live. Publish exactly one frame for
		// each standalone commit, including writes across source restarts.
		checkRows(t, root, next.String(), 4)
		frames := count - 3
		if os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
			frames += 4
		}
		for frame := 2; frame <= frames; frame++ {
			prev := next
			next = step(t, p)
			if next.Base != base.Base || next.End <= prev.End {
				t.Fatal("lost journal continuity", prev, next)
			}
			if frame == 4 && os.Getenv("VIBEDB_REPEAT_WRITES") != "" {
				checkRows(t, root, next.String(), 3)
			}
		}
		checkRows(t, root, next.String(), count)
		if ok, err := p.Next(t.Context()); ok || err != nil {
			t.Fatal("duplicate append", ok, err)
		}
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
		last := step(t, p)
		if last.Base != base.Base || last.End <= next.End {
			t.Fatal("lost post-recovery write", last)
		}
		checkRows(t, root, last.String(), count+1)
		return
	}
	if !early {
		execSQL(t, db, "INSERT INTO items (id,kind) VALUES (3,'a')")
	}
	base := p.Position()
	next := step(t, p)
	if next.Base != base.Base || next.End <= base.End {
		t.Fatal("append lost the recovered cursor", base, next)
	}
	want := 3
	if os.Getenv("VIBEDB_PUBLISHER_SUFFIX") != "" {
		want++
	}
	checkRows(t, root, next.String(), want)
}

func TestPublisherResumeProcessLossAfterCheckpoint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_SUFFIX", "1")
	TestPublisherResumeProcessLoss(t)
}

func TestPublisherResumeProcessLossPending(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_SUFFIX", "1")
	t.Setenv("VIBEDB_PUBLISHER_PENDING", "1")
	TestPublisherResumeProcessLoss(t)
}

func TestPublisherResumeProcessLossPendingColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossPending(t)
}

func TestPublisherResumeProcessLossEarlyWrite(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_EARLY", "1")
	TestPublisherResumeProcessLossPending(t)
}

func TestPublisherResumeProcessLossEarlyWriteCaughtUp(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_EARLY", "1")
	TestPublisherResumeProcessLossAfterCheckpoint(t)
}

func TestPublisherResumeProcessLossEarlyWriteColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossEarlyWrite(t)
}

func TestPublisherResumeProcessLossOverwriteUnread(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_OVERWRITE", "1")
	TestPublisherResumeProcessLossEarlyWrite(t)
}

func TestPublisherResumeProcessLossOverwriteUnreadColumnar(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_COLUMNAR", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
}

func TestPublisherResumeProcessLossTornHint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_TORN_HINT", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
}

func TestPublisherResumeProcessLossRepeatedCheckpoint(t *testing.T) {
	t.Setenv("VIBEDB_PUBLISHER_RECHECKPOINT", "1")
	TestPublisherResumeProcessLossOverwriteUnread(t)
}

func TestPublisherResumeRepeatedCrash(t *testing.T) {
	t.Setenv("VIBEDB_REPEAT_OPEN", "1")
	t.Run("row", TestPublisherResumeProcessLossOverwriteUnread)
	t.Run("columnar", TestPublisherResumeProcessLossOverwriteUnreadColumnar)
}

func TestPublisherResumeRepeatedCrashWithWrites(t *testing.T) {
	t.Setenv("VIBEDB_REPEAT_WRITES", "1")
	TestPublisherResumeRepeatedCrash(t)
}

// Lose both publisher and source, then lose the source again after a
// new transaction. No graceful close may fold the prepare windows.
func TestPublisherResumeTransactionCrashes(t *testing.T) {
	dir := os.Getenv("VIBEDB_PAIR_CRASH_DIR")
	phase := os.Getenv("VIBEDB_PAIR_CRASH_PHASE")
	if dir == "" {
		dir = t.TempDir()
		for _, stage := range []string{"seed", "write"} {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeTransactionCrashes$")
			cmd.Env = append(os.Environ(), "VIBEDB_PAIR_CRASH_DIR="+dir, "VIBEDB_PAIR_CRASH_PHASE="+stage)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(stage, err, string(out))
			}
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if phase == "seed" {
		seed(t, db)
		execSQL(t, db, "CREATE TABLE other (id BIGINT PRIMARY KEY)")
		execSQL(t, db, "INSERT INTO other (id) VALUES (1)")
		txPair(t, db, 2)
	}
	if phase == "write" {
		txPair(t, db, 5)
		os.Exit(0)
	}
	root := filepath.Join(dir, "repo")
	p, err := (Source{Name: "pair", DB: db}).OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if phase == "seed" {
		txPair(t, db, 3)
		cut := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(cut.String()), 0600); err != nil {
			t.Fatal(err)
		}
		txPair(t, db, 4)
		os.Exit(0)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil || p.Position().String() != string(saved) {
		t.Fatal("lost published group", err, string(saved), p.Position())
	}
	base := p.Position().Base
	// Both outstanding decisions changed both tables. Next publishes
	// the pending group as one atomic cut.
	checkPairCut(t, root, p.Position(), 1, 1, 4)
	for i := 5; i <= 6; i++ {
		if i == 6 {
			txPair(t, db, i)
		}
		cut := step(t, p)
		if cut.Base != base {
			t.Fatal("reseeded", i)
		}
		checkPairCut(t, root, cut, 1, 1, int64(i+1))
	}
	if ok, err := p.Next(t.Context()); ok || err != nil {
		t.Fatal("duplicate group", ok, err)
	}
}

const restartBacklog = 26624

func TestPublisherResumeCrashAcrossColumnarSplit(t *testing.T) {
	if os.Getenv("VIBEDB_CRASH_SPLIT_DIR") != "" {
		resumeAcrossColumnarSplit(t, 0, false)
		return
	}
	t.Run("immediate", func(t *testing.T) { resumeAcrossColumnarSplit(t, 0, false) })
	t.Run("writers-first", func(t *testing.T) { resumeAcrossColumnarSplit(t, 7808, false) })
	// Random padding keeps its size in the packed journal, so the backlog
	// spills the archive, and passes storeio.MaxImageDelta when it is wide.
	t.Run("second-crash", func(t *testing.T) {
		t.Setenv("VIBEDB_SPLIT_PAD", "64")
		resumeAcrossColumnarSplit(t, restartBacklog, true)
	})
	t.Run("large-archive", func(t *testing.T) {
		t.Setenv("VIBEDB_SPLIT_PAD", "1408")
		resumeAcrossColumnarSplit(t, restartBacklog, true)
	})
}

func resumeAcrossColumnarSplit(t *testing.T, ahead int, twice bool) {
	dir := os.Getenv("VIBEDB_CRASH_SPLIT_DIR")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		for phase := 0; phase <= 1; phase++ {
			if phase == 1 && !twice {
				break
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPublisherResumeCrashAcrossColumnarSplit$")
			cmd.Env = append(os.Environ(), "VIBEDB_CRASH_SPLIT_DIR="+dir)
			if phase == 1 {
				cmd.Env = append(cmd.Env, "VIBEDB_SPLIT_WRITER=1")
			}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(err, string(out))
			}
		}
	}
	db, err := vibedb.Open(filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	writer := os.Getenv("VIBEDB_SPLIT_WRITER") == "1"
	if writer {
		ahead = restartBacklog
	}
	pad, _ := strconv.Atoi(os.Getenv("VIBEDB_SPLIT_PAD"))
	if child && !writer {
		if pad != 0 {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL, pad TEXT) USING columnar")
		} else {
			execSQL(t, db, "CREATE TABLE items (id BIGINT PRIMARY KEY, kind TEXT NOT NULL) USING columnar")
		}
	}

	// Let ordinary writers reuse the previous window before reattachment.
	if writer || (!child && !twice) {
		for i := 0; i < ahead; i += 512 {
			if pad != 0 {
				execSQL(t, db, randomPadInsert(4097+i, pad))
			} else {
				execSQL(t, db, columnarValues(4097+i, min(512, ahead-i)))
			}
		}
	}
	if writer {
		os.Exit(0)
	}
	root := filepath.Join(dir, "repo")
	p, err := (Source{Name: "split", DB: db}).OpenCursor(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if child {
		execSQL(t, db, columnarValues(0, 3584))
		saved := step(t, p)
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "pos"), []byte(saved.String()), 0600); err != nil {
			t.Fatal(err)
		}
		execSQL(t, db, columnarValues(3584, 512))
		execSQL(t, db, columnarValues(4096, 1))
		os.Exit(0)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "pos"))
	if err != nil || p.Position().String() != string(saved) {
		t.Fatal("lost split checkpoint", err, string(saved), p.Position())
	}
	before := p.Position()
	after := step(t, p)
	if after.Base != before.Base {
		t.Fatal("new seed")
	}
	checkRows(t, root, after.String(), 4097+ahead)
	if ok, err := p.Next(t.Context()); ok || err != nil {
		t.Fatal("duplicate", ok, err)
	}
	execSQL(t, db, columnarValues(4097+ahead, 1))
	last := step(t, p)
	if last.Base != before.Base {
		t.Fatal("lost continuity")
	}
	if twice {
		files, err := filepath.Glob(filepath.Join(dir, "db.tables", "*.vjc.vsplit"))
		if err != nil || len(files) != 1 {
			t.Fatal("missing recovery file", files, err)
		}
		if info, err := os.Stat(files[0]); err != nil || info.Size() <= storeio.SplitArchiveLimit || pad == 1408 && info.Size() <= int64(storeio.MaxImageDelta) {
			t.Fatal("expected spilled restart", info, err)
		}
		if err = p.Checkpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(files[0]); !os.IsNotExist(err) {
			t.Fatal("recovery file still present", err)
		}
	}
	checkRows(t, root, last.String(), 4098+ahead)
}

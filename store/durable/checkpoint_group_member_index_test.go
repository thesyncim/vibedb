package durable

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/store"
)

// memberIndexWorkload drives replicated-style applies into a WAL-backed
// group's user member and tracks the expected rows per /group value.
type memberIndexWorkload struct {
	t       *testing.T
	group   *CheckpointGroup
	sys     *Table
	user    *Table
	members []NamedTable
	applied uint64
	rows    map[string]string // key -> group value
	// history records each applied entry's rows, so the expected rows of a
	// crash image follow from the applied index it reopens at.
	history []memberIndexEntry
}

type memberIndexEntry struct {
	applied uint64
	rows    map[string]string
}

// rowsAt returns the rows as of applied index upto.
func (w *memberIndexWorkload) rowsAt(upto uint64) map[string]string {
	rows := make(map[string]string)
	for _, entry := range w.history {
		if entry.applied > upto {
			break
		}
		for k, g := range entry.rows {
			rows[k] = g
		}
	}
	return rows
}

func newMemberIndexWorkload(t *testing.T, sys, user *Table, group *CheckpointGroup) *memberIndexWorkload {
	return &memberIndexWorkload{
		t: t, group: group, sys: sys, user: user,
		members: []NamedTable{{Name: "system", Table: sys}, {Name: "user", Table: user}},
		applied: group.AppliedIndex(),
		rows:    make(map[string]string),
	}
}

// apply writes one replicated entry of n rows starting at row first.
func (w *memberIndexWorkload) apply(first, n int, value func(row int) string) error {
	next := w.applied + 1
	staged := make(map[string]string, n)
	err := w.group.UpdateConsecutive(next, next, w.members,
		TxnLimits{MaxTables: 4, MaxDocuments: 4096, MaxBytes: 8 << 20},
		func(db *DatabaseBatch) error {
			sb, _ := db.TableHandle(w.sys)
			ub, _ := db.TableHandle(w.user)
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], next)
			if err := sb.Put([]byte("applied"), buf[:]); err != nil {
				return err
			}
			for row := first; row < first+n; row++ {
				key := fmt.Sprintf("k%06d", row)
				g := value(row)
				if err := ub.Put([]byte(key), fmt.Appendf(nil, `{"id":%d,"group":%q}`, row, g)); err != nil {
					return err
				}
				staged[key] = g
			}
			return nil
		})
	if err != nil {
		return err
	}
	w.applied = next
	for k, g := range staged {
		w.rows[k] = g
	}
	w.history = append(w.history, memberIndexEntry{applied: next, rows: staged})
	return nil
}

func (w *memberIndexWorkload) verify(c *Table, index string) {
	w.t.Helper()
	// A member snapshot past the certified cut asks the group to advance.
	if err := w.group.Checkpoint(); err != nil {
		w.t.Fatal(err)
	}
	want := make(map[string]int)
	for _, g := range w.rows {
		want[g]++
	}
	for g, n := range want {
		needle := primaryExactTestNeedle(w.t, fmt.Sprintf("%q", g))
		if got := len(primaryExactTestKeys(w.t, c, index, needle)); got != n {
			w.t.Fatalf("index %s group %s: %d rows, want %d", index, g, got, n)
		}
	}
}

// A member index builds while replicated apply keeps committing into the same
// member. The publication is device-silent; a group checkpoint makes it
// durable and the reopened member serves it. Replaying the DDL is a no-op.
func TestCheckpointGroupCreateMemberIndexUnderConcurrentApply(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	w := newMemberIndexWorkload(t, sys, user, group)
	const rows = 12_000
	for first := 0; first < rows; first += 400 {
		if err := w.apply(first, 400, func(row int) string { return fmt.Sprintf("g%02d", row%31) }); err != nil {
			t.Fatal(err)
		}
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var applyErr error
	var maxApply time.Duration
	var applies int
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; !stop.Load(); round++ {
			first := (round * 37) % rows
			start := time.Now()
			if err := w.apply(first, 16, func(row int) string { return fmt.Sprintf("r%02d", (row+round)%7) }); err != nil {
				applyErr = err
				return
			}
			maxApply = max(maxApply, time.Since(start))
			applies++
		}
	}()
	definition := store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}}
	_, err := group.CreateMemberIndex(context.Background(), "user", definition)
	stop.Store(true)
	wg.Wait()
	if err != nil {
		t.Fatalf("CreateMemberIndex: %v", err)
	}
	if applyErr != nil {
		t.Fatalf("concurrent apply: %v", applyErr)
	}
	t.Logf("concurrent applies=%d max=%v", applies, maxApply)
	w.verify(user, "by_group")

	// Replay of the same DDL succeeds; a conflicting definition does not.
	if _, err := group.CreateMemberIndex(context.Background(), "user", definition); err != nil {
		t.Fatalf("replayed CreateMemberIndex: %v", err)
	}
	if _, err := group.CreateMemberIndex(context.Background(), "user", store.IndexDefinition{
		Name: "by_group", Paths: []string{"/id"},
	}); !errors.Is(err, store.ErrIndexExists) {
		t.Fatalf("conflicting CreateMemberIndex = %v, want ErrIndexExists", err)
	}
	// Plain table DDL on a member still refuses.
	if _, err := user.CreateIndex(store.IndexDefinition{Name: "x", Paths: []string{"/id"}}); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("member CreateIndex = %v, want ErrCheckpointGroupOwned", err)
	}

	if err := w.apply(0, 10, func(int) string { return "late" }); err != nil {
		t.Fatal(err)
	}
	w.verify(user, "by_group")
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	cleanup()

	_, reopened, _, group2, cleanup2 := reopenWALBackedTestGroup(t, dir, 1<<20)
	defer cleanup2()
	if group2.AppliedIndex() != w.applied {
		t.Fatalf("reopened applied %d, want %d", group2.AppliedIndex(), w.applied)
	}
	w.group = group2
	w.verify(reopened, "by_group")
	if _, err := group2.CreateMemberIndex(context.Background(), "user", definition); err != nil {
		t.Fatalf("CreateMemberIndex after reopen: %v", err)
	}
}

// Crash images of a member build. (a) Mid-build, after the scan partitioned
// the member's stripes and the resident base was prepared: the index is
// absent and every row is intact. (b) After the device-silent publication,
// with enough applies afterwards that extents freed since the last durable
// root are reused and pressure checkpoints may move the durable cut: the
// image reopens at some applied index A, its rows are exactly the rows at A,
// and the index is either absent (no checkpoint after the publication) or
// present and exact at A. Either way the replayed DDL succeeds.
func TestCheckpointGroupCreateMemberIndexCrashSweep(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	w := newMemberIndexWorkload(t, sys, user, group)
	const rows = 6_000
	for first := 0; first < rows; first += 400 {
		if err := w.apply(first, 400, func(row int) string { return fmt.Sprintf("g%02d", row%31) }); err != nil {
			t.Fatal(err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	definition := store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}}
	crashMid := t.TempDir()
	setOnlineIndexHooks(t, func() { copyDirFiles(t, dir, crashMid) }, nil)
	if _, err := group.CreateMemberIndex(context.Background(), "user", definition); err != nil {
		t.Fatal(err)
	}
	setOnlineIndexHooks(t, nil, nil)
	published := w.applied
	for round := 0; round < 40; round++ {
		if err := w.apply((round*151)%rows, 64, func(row int) string { return fmt.Sprintf("x%d", row%5) }); err != nil {
			t.Fatal(err)
		}
	}
	crashAfter := t.TempDir()
	copyDirFiles(t, dir, crashAfter)
	// (c) After a checkpoint that made the publication durable, with more
	// applies on top: the index is present and exact at the image's cut.
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 40; round++ {
		if err := w.apply((round*211)%rows, 64, func(row int) string { return fmt.Sprintf("y%d", row%3) }); err != nil {
			t.Fatal(err)
		}
	}
	crashCheckpointed := t.TempDir()
	copyDirFiles(t, dir, crashCheckpointed)
	cleanup()

	for _, image := range []struct {
		name                string
		dir                 string
		mayIndex, mustIndex bool
	}{
		{"mid-build", crashMid, false, false},
		{"after-publish", crashAfter, true, false},
		{"after-checkpoint", crashCheckpointed, true, true},
	} {
		_, reopened, _, reopenedGroup, cleanupImage := reopenWALBackedTestGroup(t, image.dir, 1<<20)
		applied := reopenedGroup.AppliedIndex()
		check := newMemberIndexWorkload(t, nil, reopened, reopenedGroup)
		check.rows = w.rowsAt(applied)
		count := 0
		if err := reopened.RangeRawCurrent(func(key, value []byte) error { count++; return nil }); err != nil {
			t.Fatal(err)
		}
		if count != len(check.rows) {
			t.Fatalf("%s image at applied %d: %d rows, want %d", image.name, applied, count, len(check.rows))
		}
		_, present := reopened.declaredIndexInfo(definition)
		t.Logf("%s image: applied %d (published at %d), index present %v", image.name, applied, published, present)
		if present && (!image.mayIndex || applied < published) {
			t.Fatalf("%s image at applied %d has the index", image.name, applied)
		}
		if !present && image.mustIndex {
			t.Fatalf("%s image at applied %d lost the checkpointed index", image.name, applied)
		}
		if present {
			check.verify(reopened, "by_group")
		}
		if _, err := reopenedGroup.CreateMemberIndex(context.Background(), "user", definition); err != nil {
			t.Fatalf("%s: replayed CreateMemberIndex: %v", image.name, err)
		}
		check.verify(reopened, "by_group")
		cleanupImage()
	}
}

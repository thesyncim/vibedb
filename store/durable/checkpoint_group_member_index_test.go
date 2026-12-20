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

// A crash after the device-silent publication but before a group checkpoint
// reopens the member at the previous catalog: the index is absent, every row
// is intact, and the replayed DDL builds it again. Applies after the
// publication reuse extents the crash image must not depend on.
func TestCheckpointGroupCreateMemberIndexCrashBeforeCheckpoint(t *testing.T) {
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
	durableRows := make(map[string]string, len(w.rows))
	for k, v := range w.rows {
		durableRows[k] = v
	}
	durableApplied := w.applied
	definition := store.IndexDefinition{Name: "by_group", Paths: []string{"/group"}}
	// Crash image (a): mid-build, after the scan partitioned the member's
	// stripes and the resident base was prepared, before the close.
	crashMid := t.TempDir()
	setOnlineIndexHooks(t, func() { copyDirFiles(t, dir, crashMid) }, nil)
	if _, err := group.CreateMemberIndex(context.Background(), "user", definition); err != nil {
		t.Fatal(err)
	}
	setOnlineIndexHooks(t, nil, nil)
	// A few applies after the publication; each reuses extents freed since
	// the last durable root, which the crash image must not depend on.
	for round := 0; round < 4; round++ {
		if err := w.apply((round*151)%rows, 16, func(row int) string { return fmt.Sprintf("x%d", row%5) }); err != nil {
			t.Fatal(err)
		}
	}
	crash := t.TempDir()
	copyDirFiles(t, dir, crash)
	cleanup()

	_, reopened, _, group2, cleanup2 := reopenWALBackedTestGroup(t, crash, 1<<20)
	defer cleanup2()
	if got := group2.AppliedIndex(); got != durableApplied {
		t.Fatalf("crash image applied %d, want %d", got, durableApplied)
	}
	if _, present := reopened.declaredIndexInfo(definition); present {
		t.Fatal("index published after the last checkpoint survived the crash")
	}
	w2 := newMemberIndexWorkload(t, nil, reopened, group2)
	w2.rows = durableRows
	count := 0
	if err := reopened.RangeRawCurrent(func(key, value []byte) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != len(durableRows) {
		t.Fatalf("crash image rows %d, want %d", count, len(durableRows))
	}
	if _, err := group2.CreateMemberIndex(context.Background(), "user", definition); err != nil {
		t.Fatalf("rebuild after crash: %v", err)
	}
	w2.verify(reopened, "by_group")

	for _, image := range []string{crashMid} {
		_, mid, _, groupMid, cleanupMid := reopenWALBackedTestGroup(t, image, 1<<20)
		if _, present := mid.declaredIndexInfo(definition); present {
			t.Fatal("mid-build crash image has the index")
		}
		wm := newMemberIndexWorkload(t, nil, mid, groupMid)
		wm.rows = durableRows
		if _, err := groupMid.CreateMemberIndex(context.Background(), "user", definition); err != nil {
			t.Fatalf("rebuild after mid-build crash: %v", err)
		}
		wm.verify(mid, "by_group")
		cleanupMid()
	}
}

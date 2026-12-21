package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func resizeTestOptions(name string) Options {
	return Options{
		Durability:        DurabilityBufferedVisible,
		OpaqueValues:      name != "user",
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
}

func resizeTestMemberName(i int) string { return fmt.Sprintf("m%03d", i) }

// resizeGroup is a WAL-backed group whose membership the test grows and
// shrinks through replicated-style indexes.
type resizeGroup struct {
	t      *testing.T
	dir    string
	group  *CheckpointGroup
	log    *TxnLog
	tables map[string]*Table
	files  []*os.File
	// rows is the expected row per member as of the current applied index.
	rows map[string]map[string]string
}

func (r *resizeGroup) path(name string) string { return filepath.Join(r.dir, name+".vjc") }

func (r *resizeGroup) applied() uint64 { return r.group.AppliedIndex() }

// add joins name at the next index and applies that index, writing one row
// into the new member.
func (r *resizeGroup) add(name string) {
	r.t.Helper()
	next := r.applied() + 1
	file, c, err := r.group.AddMemberAt(next, name, r.path(name), resizeTestOptions(name))
	if err != nil {
		r.t.Fatalf("add %s at %d: %v", name, next, err)
	}
	// A retry before the index's update returns the same member.
	if _, again, err := r.group.AddMemberAt(next, name, r.path(name), resizeTestOptions(name)); err != nil || again != c {
		r.t.Fatalf("retried add %s: %v", name, err)
	}
	r.tables[name] = c
	r.files = append(r.files, file)
	r.apply(next, map[string]string{name: "row-" + name})
}

// remove leaves name at the next index and applies that index.
func (r *resizeGroup) remove(name string) {
	r.t.Helper()
	next := r.applied() + 1
	if err := r.group.RemoveMemberAt(next, name); err != nil {
		r.t.Fatalf("remove %s at %d: %v", name, next, err)
	}
	if err := r.group.RemoveMemberAt(next, name); err != nil {
		r.t.Fatalf("retried remove %s: %v", name, err)
	}
	delete(r.tables, name)
	delete(r.rows, name)
	r.apply(next, nil)
}

func (r *resizeGroup) apply(next uint64, writes map[string]string) {
	r.t.Helper()
	members := []NamedTable{{Name: "system", Table: r.tables["system"]}}
	for name := range writes {
		members = append(members, NamedTable{Name: name, Table: r.tables[name]})
	}
	err := r.group.UpdateConsecutive(next, next, members,
		TxnLimits{MaxTables: len(members), MaxDocuments: 64, MaxBytes: 1 << 20},
		func(db *DatabaseBatch) error {
			sb, _ := db.TableHandle(r.tables["system"])
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], next)
			if err := sb.Put([]byte("applied"), buf[:]); err != nil {
				return err
			}
			for name, value := range writes {
				b, _ := db.TableHandle(r.tables[name])
				if err := b.Put(fmt.Appendf(nil, "k%d", next), []byte(value)); err != nil {
					return err
				}
			}
			return nil
		})
	if err != nil {
		r.t.Fatalf("apply %d: %v", next, err)
	}
	for name, value := range writes {
		if r.rows[name] == nil {
			r.rows[name] = make(map[string]string)
		}
		r.rows[name][fmt.Sprintf("k%d", next)] = value
	}
}

func (r *resizeGroup) verify() {
	r.t.Helper()
	if err := r.group.Checkpoint(); err != nil {
		r.t.Fatal(err)
	}
	for name, rows := range r.rows {
		c := r.tables[name]
		if c == nil {
			r.t.Fatalf("member %s missing", name)
		}
		got := make(map[string]string)
		if err := c.RangeRawCurrent(func(key, value []byte) error {
			got[string(key)] = string(value)
			return nil
		}); err != nil {
			r.t.Fatalf("member %s: %v", name, err)
		}
		if len(got) != len(rows) {
			r.t.Fatalf("member %s: %d rows, want %d", name, len(got), len(rows))
		}
		for key, value := range rows {
			if got[key] != value {
				r.t.Fatalf("member %s key %s = %q, want %q", name, key, got[key], value)
			}
		}
	}
}

func (r *resizeGroup) close() {
	_ = r.group.Close()
	_ = r.log.Close()
	for _, c := range r.tables {
		_ = c.Close()
	}
	for _, f := range r.files {
		_ = f.Close()
	}
}

// openResizeGroup opens the group with every candidate the root vector names,
// as a recovering replica opens the members its replicated state names.
func openResizeGroup(t *testing.T, dir string, candidates []string, rows map[string]map[string]string) *resizeGroup {
	t.Helper()
	vector, err := ReadExactRootVector(filepath.Join(dir, ExactRootVectorFilename))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	var requests []TransactionTableOpen
	r := &resizeGroup{t: t, dir: dir, tables: make(map[string]*Table), rows: make(map[string]map[string]string)}
	for _, name := range candidates {
		digest := sha256.Sum256([]byte(name))
		if !slices.ContainsFunc(vector.Members, func(m RootVectorMember) bool { return m.NameDigest == digest }) {
			continue
		}
		f, err := os.OpenFile(r.path(name), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		r.files = append(r.files, f)
		names = append(names, name)
		requests = append(requests, TransactionTableOpen{File: f, Options: resizeTestOptions(name)})
	}
	tables, log, group, err := OpenTablesWithWALBackedCheckpointGroup(dir, TxnLogOptions{}, requests, names,
		CheckpointGroupOptions{CheckpointEvery: 1 << 20, CheckpointBytes: testWALBackedCheckpointBytes})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	r.group, r.log = group, log
	for i, name := range names {
		r.tables[name] = tables[i]
		if rows[name] != nil {
			r.rows[name] = rows[name]
		}
	}
	return r
}

func newResizeGroup(t *testing.T, dir string) *resizeGroup {
	sys, user, log, group, _ := createWALBackedTestGroup(t, dir, 1<<20)
	return &resizeGroup{
		t: t, dir: dir, group: group, log: log,
		tables: map[string]*Table{"system": sys, "user": user},
		rows:   make(map[string]map[string]string),
	}
}

func resizeCandidates(n int) []string {
	names := []string{"system", "user"}
	for i := range n {
		names = append(names, resizeTestMemberName(i))
	}
	return names
}

func cloneResizeRows(rows map[string]map[string]string) map[string]map[string]string {
	out := make(map[string]map[string]string, len(rows))
	for name, m := range rows {
		out[name] = make(map[string]string, len(m))
		for k, v := range m {
			out[name][k] = v
		}
	}
	return out
}

// A WAL-backed group grows one empty member per replicated index well past
// the old 60-member bank, reopens with every member, shrinks, and reopens
// again with the departed members' files gone. Neither change checkpoints.
func TestCheckpointGroupGrowPastSixtyMembersAndShrink(t *testing.T) {
	t.Run("explicit-checkpoints", func(t *testing.T) { testGrowPastSixtyAndShrink(t, false) })
	// A tiny byte budget makes the checkpoints inside updates publish and
	// settle every join and leave.
	t.Run("budget-checkpoints", func(t *testing.T) {
		saved := testWALBackedCheckpointBytes
		testWALBackedCheckpointBytes = 1
		defer func() { testWALBackedCheckpointBytes = saved }()
		testGrowPastSixtyAndShrink(t, true)
	})
}

func testGrowPastSixtyAndShrink(t *testing.T, budget bool) {
	dir := t.TempDir()
	r := newResizeGroup(t, dir)
	const members = 70
	before := r.group.Stats().Checkpoints
	for i := range members {
		r.add(resizeTestMemberName(i))
	}
	if got := r.group.Stats().Checkpoints; !budget && got != before {
		t.Fatalf("growing checkpointed %d times", got-before)
	} else if budget && r.group.Stats().BudgetCheckpoints == 0 {
		t.Fatal("tiny budget took no budget checkpoint")
	}
	r.verify()
	rows := cloneResizeRows(r.rows)
	r.close()

	r = openResizeGroup(t, dir, resizeCandidates(members), rows)
	if len(r.tables) != members+2 {
		t.Fatalf("reopened %d members, want %d", len(r.tables), members+2)
	}
	r.verify()
	r.apply(r.applied()+1, map[string]string{resizeTestMemberName(members - 1): "after-reopen"})
	for i := range 10 {
		r.remove(resizeTestMemberName(i))
	}
	if budget {
		// The next update's budget checkpoint publishes past every leave.
		r.apply(r.applied()+1, nil)
		for i := range 10 {
			if _, err := os.Stat(r.path(resizeTestMemberName(i))); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("budget checkpoints left departed member %d: %v", i, err)
			}
		}
	} else {
		for i := range 10 {
			if _, err := os.Stat(r.path(resizeTestMemberName(i))); err != nil {
				t.Fatalf("departing member file gone before its checkpoint: %v", err)
			}
		}
	}
	r.verify()
	for i := range 10 {
		if _, err := os.Stat(r.path(resizeTestMemberName(i))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("departed member %d file: %v", i, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointMemberIntentFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("settled member intents left behind: %v", err)
	}
	rows = cloneResizeRows(r.rows)
	r.close()

	r = openResizeGroup(t, dir, resizeCandidates(members), rows)
	defer r.close()
	if len(r.tables) != members-10+2 {
		t.Fatalf("reopened %d members, want %d", len(r.tables), members-8)
	}
	r.verify()
	// The name of a departed member is free again.
	r.add(resizeTestMemberName(0))
	r.verify()
}

// Crash images across a grow and a shrink each reopen at their recovery cut
// with exactly the members that cut names, and re-applying the indexes above
// the cut converges on the same membership and rows.
func TestCheckpointGroupMemberResizeCrashImages(t *testing.T) {
	dir := t.TempDir()
	r := newResizeGroup(t, dir)
	r.add(resizeTestMemberName(0))
	r.verify()

	type image struct {
		name string
		dir  string
	}
	var images []image
	snap := func(name string) {
		d := t.TempDir()
		copyDirFiles(t, dir, d)
		images = append(images, image{name, d})
	}
	// Grow: after the join is recorded (before its index's update), after the
	// update, and after the checkpoint that names the member.
	growAt := r.applied() + 1
	if _, c, err := r.group.AddMemberAt(growAt, resizeTestMemberName(1), r.path(resizeTestMemberName(1)), resizeTestOptions("m")); err != nil {
		t.Fatal(err)
	} else {
		r.tables[resizeTestMemberName(1)] = c
		r.files = append(r.files, c.file)
	}
	snap("grow-recorded")
	r.apply(growAt, map[string]string{resizeTestMemberName(1): "grown"})
	snap("grow-applied")
	r.verify()
	snap("grow-checkpointed")

	// Shrink m000: after the leave is applied, and between the vector that
	// drops it and the unlink.
	shrinkAt := r.applied() + 1
	if err := r.group.RemoveMemberAt(shrinkAt, resizeTestMemberName(0)); err != nil {
		t.Fatal(err)
	}
	delete(r.tables, resizeTestMemberName(0))
	delete(r.rows, resizeTestMemberName(0))
	r.apply(shrinkAt, nil)
	snap("shrink-applied")
	memberDepartureTestHook = func() { snap("shrink-published") }
	r.verify()
	memberDepartureTestHook = nil
	final := cloneResizeRows(r.rows)
	finalApplied := r.applied()
	r.close()
	if len(images) != 5 {
		t.Fatalf("took %d images, want 5", len(images))
	}

	for _, img := range images {
		re := openResizeGroup(t, img.dir, resizeCandidates(2), nil)
		a := re.applied()
		has := func(name string) bool { return re.tables[name] != nil }
		t.Logf("%s: applied %d, m000 %v, m001 %v", img.name, a, has("m000"), has("m001"))
		if has("m001") != (a >= growAt) {
			t.Fatalf("%s at %d: m001 present %v (joins at %d)", img.name, a, has("m001"), growAt)
		}
		if has("m000") != (a < shrinkAt) {
			t.Fatalf("%s at %d: m000 present %v (leaves at %d)", img.name, a, has("m000"), shrinkAt)
		}
		// Re-apply every index above the cut exactly as the log would.
		for next := a + 1; next <= finalApplied; next++ {
			switch next {
			case growAt:
				file, c, err := re.group.AddMemberAt(next, "m001", re.path("m001"), resizeTestOptions("m"))
				if err != nil {
					t.Fatalf("%s: replay grow: %v", img.name, err)
				}
				re.tables["m001"], re.files = c, append(re.files, file)
				re.apply(next, map[string]string{"m001": "grown"})
			case shrinkAt:
				if err := re.group.RemoveMemberAt(next, "m000"); err != nil {
					t.Fatalf("%s: replay shrink: %v", img.name, err)
				}
				delete(re.tables, "m000")
				re.apply(next, nil)
			default:
				t.Fatalf("%s: unexpected index %d above the cut", img.name, next)
			}
		}
		re.rows = cloneResizeRows(final)
		re.verify()
		if _, err := os.Stat(re.path("m000")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s: departed m000 file survives: %v", img.name, err)
		}
		re.close()
	}
}

// Failed and conflicting adds leave nothing behind, and a name and path can
// rejoin at the index after they left, without any checkpoint in between.
func TestCheckpointGroupMemberResizeEdgeCases(t *testing.T) {
	dir := t.TempDir()
	r := newResizeGroup(t, dir)
	r.add("m000")
	before := r.group.Stats().Checkpoints

	// A member the lane cannot hold is refused before anything is linked;
	// the same index then admits a valid one.
	next := r.applied() + 1
	bad := resizeTestOptions("m001")
	bad.Durability = DurabilitySync
	if _, _, err := r.group.AddMemberAt(next, "m001", r.path("m001"), bad); err == nil {
		t.Fatal("sync member admitted into the WAL-backed lane")
	}
	if _, err := os.Stat(r.path("m001")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused add left its file: %v", err)
	}
	// An add at the wrong index is refused deterministically.
	if _, _, err := r.group.AddMemberAt(next+1, "m001", r.path("m001"), resizeTestOptions("m001")); !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("add ahead of the index = %v", err)
	}
	r.add("m001")

	// Leave and rejoin the same name and path at consecutive indexes.
	r.remove("m000")
	r.add("m000")
	// Leaving and joining at one index is refused.
	next = r.applied() + 1
	if err := r.group.RemoveMemberAt(next, "m001"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.group.AddMemberAt(next, "m001", r.path("m001"), resizeTestOptions("m001")); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("rejoin at the leaving index = %v", err)
	}
	delete(r.tables, "m001")
	delete(r.rows, "m001")
	r.apply(next, nil)
	t.Logf("checkpoints taken by rejoin: %d", r.group.Stats().Checkpoints-before)
	r.verify()
	rows := cloneResizeRows(r.rows)
	r.close()

	r = openResizeGroup(t, dir, []string{"system", "user", "m000", "m001"}, rows)
	defer r.close()
	if r.tables["m001"] != nil || r.tables["m000"] == nil {
		t.Fatalf("reopened members %v", len(r.tables))
	}
	r.verify()
	if len(r.rows["m000"]) != 1 {
		t.Fatalf("rejoined m000 kept %d rows of its previous incarnation", len(r.rows["m000"]))
	}
}

// The replicated driver opens its WAL-backed groups in adopt-existing mode,
// whose members are created journal-backed and adopted on join.
func TestCheckpointGroupMemberResizeAdoptExisting(t *testing.T) {
	dir := t.TempDir()
	syncOpts := Options{Durability: DurabilitySync, OpaqueValues: true}
	sysFile, err := os.OpenFile(filepath.Join(dir, "system.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	sys, err := Create(sysFile, syncOpts)
	if err != nil {
		t.Fatal(err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	group, err := NewCheckpointGroup(log, []NamedTable{{Name: "system", Table: sys}},
		CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true})
	if err != nil {
		t.Fatal(err)
	}
	r := &resizeGroup{t: t, dir: dir, group: group, log: log,
		tables: map[string]*Table{"system": sys}, files: []*os.File{sysFile},
		rows: make(map[string]map[string]string)}
	addSync := func(name string) {
		next := r.applied() + 1
		file, c, err := r.group.AddMemberAt(next, name, r.path(name), syncOpts)
		if err != nil {
			t.Fatalf("adopt add %s: %v", name, err)
		}
		r.tables[name], r.files = c, append(r.files, file)
		r.apply(next, map[string]string{name: "row-" + name})
	}
	for i := range 3 {
		addSync(resizeTestMemberName(i))
	}
	r.remove(resizeTestMemberName(1))
	r.verify()
	rows := cloneResizeRows(r.rows)
	r.close()

	var files []*os.File
	var requests []TransactionTableOpen
	names := []string{"system", "m000", "m002"}
	for _, name := range names {
		f, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, f)
		requests = append(requests, TransactionTableOpen{File: f, Options: syncOpts})
	}
	tables, log2, group2, err := OpenTablesWithCheckpointGroup(dir, TxnLogOptions{}, requests, names, CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true})
	if err != nil {
		t.Fatalf("adopt reopen: %v", err)
	}
	r = &resizeGroup{t: t, dir: dir, group: group2, log: log2, tables: map[string]*Table{}, files: files, rows: rows}
	for i, name := range names {
		r.tables[name] = tables[i]
	}
	defer r.close()
	if _, err := os.Stat(r.path("m001")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("departed adopt member file: %v", err)
	}
	r.verify()
	addSync("m003")
	r.verify()
}

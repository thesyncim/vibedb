package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func dirTotalBytesAndFiles(t *testing.T, dir string) (int64, []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var total int64
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Stat(%s): %v", entry.Name(), err)
		}
		total += info.Size()
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return total, names
}

func copyDirFiles(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", src, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		in, err := os.Open(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatalf("open %s: %v", entry.Name(), err)
		}
		out, err := os.OpenFile(filepath.Join(dst, entry.Name()), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			_ = in.Close()
			t.Fatalf("create %s: %v", entry.Name(), err)
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = in.Close()
			_ = out.Close()
			t.Fatalf("copy %s: %v", entry.Name(), err)
		}
		_ = in.Close()
		_ = out.Close()
	}
}

// testWALBackedCheckpointBytes is the CheckpointBytes the WAL-backed test
// group helpers pass; zero selects the default budget.
var testWALBackedCheckpointBytes uint64

// walBackedTestOverlaySlots mirrors the SQL/RF3 OverlaySlotGeometry profile.
var walBackedTestOverlaySlots bool

func createWALBackedTestGroup(
	t *testing.T,
	dir string,
	checkpointEvery uint64,
) (*Table, *Table, *TxnLog, *CheckpointGroup, func()) {
	t.Helper()
	return createWALBackedTestGroupQueue(t, dir, checkpointEvery, 0)
}

func createWALBackedTestGroupQueue(t *testing.T, dir string, checkpointEvery uint64, slots int) (*Table, *Table, *TxnLog, *CheckpointGroup, func()) {
	t.Helper()
	return createWALBackedTestGroupWith(t, dir, checkpointEvery, func(o *Options) { o.QueueSlots = slots })
}

// createWALBackedTestGroupWith is createWALBackedTestGroup with the user
// member's Options adjusted by userOptions.
func createWALBackedTestGroupWith(
	t *testing.T, dir string, checkpointEvery uint64, userOptions func(*Options),
) (*Table, *Table, *TxnLog, *CheckpointGroup, func()) {
	t.Helper()
	sysPath := filepath.Join(dir, "system.vjc")
	userPath := filepath.Join(dir, "user.vjc")
	sysFile, err := os.OpenFile(sysPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create system.vjc: %v", err)
	}
	userFile, err := os.OpenFile(userPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = sysFile.Close()
		t.Fatalf("create user.vjc: %v", err)
	}
	sysOpts := Options{
		Durability:        DurabilityBufferedVisible,
		OpaqueValues:      true,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	userOpts := Options{
		Durability:        DurabilityBufferedVisible,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	if userOptions != nil {
		userOptions(&userOpts)
	}
	sysColl, err := Create(sysFile, sysOpts)
	if err != nil {
		_ = sysFile.Close()
		_ = userFile.Close()
		t.Fatalf("Create(system): %v", err)
	}
	userColl, err := Create(userFile, userOpts)
	if err != nil {
		_ = sysColl.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
		t.Fatalf("Create(user): %v", err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		_ = sysColl.Close()
		_ = userColl.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
		t.Fatalf("OpenTxnLog: %v", err)
	}
	members := []NamedTable{
		{Name: "system", Table: sysColl},
		{Name: "user", Table: userColl},
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery:     checkpointEvery,
		CheckpointBytes:     testWALBackedCheckpointBytes,
		WALBacked:           true,
		OverlaySlotGeometry: walBackedTestOverlaySlots,
	})
	if err != nil {
		_ = log.Close()
		_ = sysColl.Close()
		_ = userColl.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
		t.Fatalf("NewCheckpointGroup(WALBacked): %v", err)
	}
	cleanup := func() {
		_ = group.Close()
		_ = log.Close()
		_ = sysColl.Close()
		_ = userColl.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
	}
	return sysColl, userColl, log, group, cleanup
}

func reopenWALBackedTestGroup(
	t *testing.T,
	dir string,
	checkpointEvery uint64,
) (*Table, *Table, *TxnLog, *CheckpointGroup, func()) {
	t.Helper()
	sysPath := filepath.Join(dir, "system.vjc")
	userPath := filepath.Join(dir, "user.vjc")
	sysFile, err := os.OpenFile(sysPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open system.vjc: %v", err)
	}
	userFile, err := os.OpenFile(userPath, os.O_RDWR, 0)
	if err != nil {
		_ = sysFile.Close()
		t.Fatalf("open user.vjc: %v", err)
	}
	sysOpts := Options{
		Durability:        DurabilityBufferedVisible,
		OpaqueValues:      true,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	userOpts := Options{
		Durability:        DurabilityBufferedVisible,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	colls, log, group, err := OpenTablesWithWALBackedCheckpointGroup(
		dir,
		TxnLogOptions{},
		[]TransactionTableOpen{
			{File: sysFile, Options: sysOpts},
			{File: userFile, Options: userOpts},
		},
		[]string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: checkpointEvery, CheckpointBytes: testWALBackedCheckpointBytes},
	)
	if err != nil {
		_ = sysFile.Close()
		_ = userFile.Close()
		t.Fatalf("OpenTablesWithWALBackedCheckpointGroup: %v", err)
	}
	cleanup := func() {
		_ = group.Close()
		_ = log.Close()
		_ = colls[0].Close()
		_ = colls[1].Close()
		_ = sysFile.Close()
		_ = userFile.Close()
	}
	return colls[0], colls[1], log, group, cleanup
}

func TestCheckpointGroupWALBackedDiskFootprint(t *testing.T) {
	// 1. Legacy journal-backed replicated group (16 MiB user + 16 MiB system + 2 MiB capture + 1 MiB txn.vtm).
	legacyDir := t.TempDir()
	openLegacy := func(name string, opaque bool, journalBytes uint64) (*Table, *os.File) {
		f, err := os.OpenFile(filepath.Join(legacyDir, name+".vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		c, err := Create(f, Options{
			Durability:                 DurabilitySync,
			OpaqueValues:               opaque,
			MaxKeyBytes:                256,
			MaxDocumentBytes:           64 << 10,
			MaxBatchDocuments:          512,
			MaxBatchBytes:              1 << 20,
			SealedRecoveryJournalBytes: journalBytes,
			PortableSealedCapacity:     true,
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("Create(%s): %v", name, err)
		}
		return c, f
	}
	legSys, legSysF := openLegacy("system", true, 16<<20)
	legUser, legUserF := openLegacy("user", false, 16<<20)
	legCap, legCapF := openLegacy("capture", true, 2<<20)
	legLog, err := NewTxnLog(legacyDir, TxnLogOptions{
		Capacity: 1 << 20, SealedCapacity: true, PortableCapacity: true,
	})
	if err != nil {
		t.Fatalf("OpenTxnLog(legacy): %v", err)
	}
	legGroup, err := NewCheckpointGroup(legLog, []NamedTable{
		{Name: "system", Table: legSys},
		{Name: "user", Table: legUser},
		{Name: "capture", Table: legCap},
	}, CheckpointGroupOptions{CheckpointEvery: 128, BufferedJournalWrites: true})
	if err != nil {
		t.Fatalf("NewCheckpointGroup(legacy): %v", err)
	}
	legacyBytes, legacyFiles := dirTotalBytesAndFiles(t, legacyDir)
	_ = legGroup.Close()
	_ = legLog.Close()
	_ = legSys.Close()
	_ = legUser.Close()
	_ = legCap.Close()
	_ = legSysF.Close()
	_ = legUserF.Close()
	_ = legCapF.Close()

	// 2. WAL-backed exact-root-vector replicated group (zero .rjournal, zero txn.vtm).
	walDir := t.TempDir()
	openWAL := func(name string, opaque bool) (*Table, *os.File) {
		f, err := os.OpenFile(filepath.Join(walDir, name+".vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		c, err := Create(f, Options{
			Durability:        DurabilityBufferedVisible,
			OpaqueValues:      opaque,
			MaxKeyBytes:       256,
			MaxDocumentBytes:  64 << 10,
			MaxBatchDocuments: 512,
			MaxBatchBytes:     1 << 20,
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("Create(%s): %v", name, err)
		}
		return c, f
	}
	walSys, walSysF := openWAL("system", true)
	walUser, walUserF := openWAL("user", false)
	walCap, walCapF := openWAL("capture", true)
	walLog, err := NewTxnLog(walDir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("OpenTxnLog(wal): %v", err)
	}
	walGroup, err := NewCheckpointGroup(walLog, []NamedTable{
		{Name: "system", Table: walSys},
		{Name: "user", Table: walUser},
		{Name: "capture", Table: walCap},
	}, CheckpointGroupOptions{WALBacked: true})
	if err != nil {
		t.Fatalf("NewCheckpointGroup(wal): %v", err)
	}
	if !walGroup.IsWALBacked() {
		t.Fatalf("expected IsWALBacked() == true")
	}
	walBytes, walFiles := dirTotalBytesAndFiles(t, walDir)
	_ = walGroup.Close()
	_ = walLog.Close()
	_ = walSys.Close()
	_ = walUser.Close()
	_ = walCap.Close()
	_ = walSysF.Close()
	_ = walUserF.Close()
	_ = walCapF.Close()

	for _, name := range walFiles {
		if strings.HasSuffix(name, ".rjournal") {
			t.Fatalf("unexpected .rjournal sidecar in WAL-backed dir: %s", name)
		}
		if name == "txn.vtm" || name == "checkpoint.vgc" {
			t.Fatalf("unexpected legacy sidecar in WAL-backed dir: %s", name)
		}
	}
	if !slices.Contains(walFiles, ExactRootVectorFilename) {
		t.Fatalf("missing %s in WAL-backed dir: %v", ExactRootVectorFilename, walFiles)
	}

	savings := legacyBytes - walBytes
	t.Logf("Disk footprint per 3-member group: legacy=%d bytes (%.2f MiB, files=%v) vs wal-backed=%d bytes (%.2f MiB, files=%v), savings=%d bytes (%.2f MiB)",
		legacyBytes, float64(legacyBytes)/(1<<20), legacyFiles,
		walBytes, float64(walBytes)/(1<<20), walFiles,
		savings, float64(savings)/(1<<20),
	)
	if savings < 30<<20 {
		t.Fatalf("expected >= 30 MiB savings per group, got %d bytes (%.2f MiB)", savings, float64(savings)/(1<<20))
	}
}

func TestCheckpointGroupWALBackedCrashAndReplayBoundaries(t *testing.T) {
	dir := t.TempDir()
	sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
	defer cleanup()

	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	members := []NamedTable{
		{Name: "system", Table: sysColl},
		{Name: "user", Table: userColl},
	}

	applyIndex := func(g *CheckpointGroup, sc, uc *Table, idx uint64) {
		t.Helper()
		m := []NamedTable{
			{Name: "system", Table: sc},
			{Name: "user", Table: uc},
		}
		if err := g.UpdateConsecutive(idx, idx, m, limits, func(db *DatabaseBatch) error {
			sb, err := db.TableHandle(sc)
			if err != nil {
				return err
			}
			ub, err := db.TableHandle(uc)
			if err != nil {
				return err
			}
			var stateVal [8]byte
			binary.LittleEndian.PutUint64(stateVal[:], idx)
			if err := sb.Put([]byte("state"), stateVal[:]); err != nil {
				return err
			}
			key := fmt.Sprintf("k-%04d", idx%64)
			val := fmt.Sprintf(`{"pad":"%s","v":%d}`, strings.Repeat("x", 64), idx)
			return ub.Put([]byte(key), []byte(val))
		}); err != nil {
			t.Fatalf("UpdateConsecutive(%d): %v", idx, err)
		}
	}

	// Phase 1: Apply 1..20 without checkpointing; snapshot directory to simulate crash before first checkpoint.
	for i := uint64(1); i <= 20; i++ {
		applyIndex(group, sysColl, userColl, i)
	}
	if got := group.AppliedIndex(); got != 20 {
		t.Fatalf("AppliedIndex = %d, want 20", got)
	}
	if got := group.CheckpointAppliedIndex(); got != 0 {
		t.Fatalf("CheckpointAppliedIndex = %d, want 0", got)
	}
	crashPreCheckpoint := t.TempDir()
	copyDirFiles(t, dir, crashPreCheckpoint)

	// Reopen crashed copy at Applied=0, replay 1..20, and verify exact equivalence.
	{
		rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, crashPreCheckpoint, 4096)
		if rg.CheckpointAppliedIndex() != 0 || rg.AppliedIndex() != 0 {
			rclean()
			t.Fatalf("pre-checkpoint reopen: cert=%d applied=%d, want 0/0",
				rg.CheckpointAppliedIndex(), rg.AppliedIndex())
		}
		if rs.Len() != 0 || ru.Len() != 0 {
			rclean()
			t.Fatalf("pre-checkpoint reopen expected empty tables, got sys=%d user=%d", rs.Len(), ru.Len())
		}
		for i := uint64(1); i <= 20; i++ {
			applyIndex(rg, rs, ru, i)
		}
		if err := rg.Checkpoint(); err != nil {
			rclean()
			t.Fatalf("replayed Checkpoint: %v", err)
		}
		for i := uint64(1); i <= 20; i++ {
			key := fmt.Sprintf("k-%04d", i%64)
			want := fmt.Sprintf(`{"pad":"%s","v":%d}`, strings.Repeat("x", 64), i)
			got, ok, err := ru.AppendRaw(nil, []byte(key))
			if err != nil || !ok || !bytes.Equal(got, []byte(want)) {
				rclean()
				t.Fatalf("key %s: got (%q, %v, %v), want %q", key, got, ok, err, want)
			}
		}
		rclean()
		for _, name := range []string{"system.vjc", "user.vjc"} {
			f, err := os.Open(filepath.Join(crashPreCheckpoint, name))
			if err != nil {
				t.Fatalf("open %s for Verify: %v", name, err)
			}
			if _, err := Verify(f); err != nil {
				_ = f.Close()
				t.Fatalf("Verify(%s) after pre-checkpoint replay: %v", name, err)
			}
			_ = f.Close()
		}
	}

	// Phase 2: Checkpoint at 20, apply 21..50 in RAM, snapshot directory to simulate mid-window crash.
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(20): %v", err)
	}
	if group.CheckpointAppliedIndex() != 20 {
		t.Fatalf("CheckpointAppliedIndex = %d, want 20", group.CheckpointAppliedIndex())
	}
	for i := uint64(21); i <= 50; i++ {
		applyIndex(group, sysColl, userColl, i)
	}
	crashMidWindow := t.TempDir()
	copyDirFiles(t, dir, crashMidWindow)

	// Reopen mid-window crash copy -> must land cleanly at 20, then replay 21..50.
	{
		rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, crashMidWindow, 4096)
		if rg.CheckpointAppliedIndex() != 20 || rg.AppliedIndex() != 20 {
			rclean()
			t.Fatalf("mid-window reopen: cert=%d applied=%d, want 20/20",
				rg.CheckpointAppliedIndex(), rg.AppliedIndex())
		}
		gotState, ok, err := rs.AppendRaw(nil, []byte("state"))
		if err != nil || !ok || binary.LittleEndian.Uint64(gotState) != 20 {
			rclean()
			t.Fatalf("mid-window system state = (%x, %v, %v), want 20", gotState, ok, err)
		}
		for i := uint64(21); i <= 50; i++ {
			applyIndex(rg, rs, ru, i)
		}
		if err := rg.Checkpoint(); err != nil {
			rclean()
			t.Fatalf("mid-window replay Checkpoint: %v", err)
		}
		gotState, ok, err = rs.AppendRaw(nil, []byte("state"))
		if err != nil || !ok || binary.LittleEndian.Uint64(gotState) != 50 {
			rclean()
			t.Fatalf("post-replay system state = (%x, %v, %v), want 50", gotState, ok, err)
		}
		rclean()
		for _, name := range []string{"system.vjc", "user.vjc"} {
			f, err := os.Open(filepath.Join(crashMidWindow, name))
			if err != nil {
				t.Fatalf("open %s for Verify: %v", name, err)
			}
			if _, err := Verify(f); err != nil {
				_ = f.Close()
				t.Fatalf("Verify(%s) after mid-window replay: %v", name, err)
			}
			_ = f.Close()
		}
	}

	// Phase 3: Drive structural leaf splits (many distinct keys) to exercise pressure checkpoints.
	for batchIdx := uint64(51); batchIdx <= 90; batchIdx++ {
		if err := group.UpdateConsecutive(batchIdx, batchIdx, members, limits, func(db *DatabaseBatch) error {
			sb, err := db.TableHandle(sysColl)
			if err != nil {
				return err
			}
			ub, err := db.TableHandle(userColl)
			if err != nil {
				return err
			}
			var stateVal [8]byte
			binary.LittleEndian.PutUint64(stateVal[:], batchIdx)
			if err := sb.Put([]byte("state"), stateVal[:]); err != nil {
				return err
			}
			for k := 0; k < 25; k++ {
				key := fmt.Sprintf("split-%04d-%04d", batchIdx, k)
				val := fmt.Sprintf(`{"batch":%d,"k":%d,"payload":"%s"}`, batchIdx, k, strings.Repeat("z", 256))
				if err := ub.Put([]byte(key), []byte(val)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("UpdateConsecutive(split %d): %v", batchIdx, err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(90): %v", err)
	}

	// Verify standalone durable.Open refuses to open a member beside checkpoint.roots.
	{
		rawF, err := os.OpenFile(filepath.Join(dir, "user.vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open raw user.vjc: %v", err)
		}
		_, openErr := Open(rawF, Options{Durability: DurabilityBufferedVisible})
		_ = rawF.Close()
		if !errors.Is(openErr, ErrCheckpointGroupRecoveryRequired) {
			t.Fatalf("standalone Open beside checkpoint.roots = %v, want %v", openErr, ErrCheckpointGroupRecoveryRequired)
		}
	}

	// Phase 4: Torn bank in checkpoint.roots -> reopen must cleanly recover from intact bank.
	tornDir := t.TempDir()
	copyDirFiles(t, dir, tornDir)
	rvPath := filepath.Join(tornDir, ExactRootVectorFilename)
	rvBytes, err := os.ReadFile(rvPath)
	if err != nil {
		t.Fatalf("read checkpoint.roots: %v", err)
	}
	bankBytes, err := storeio.RootVectorBankBytes(2)
	if err != nil {
		t.Fatalf("RootVectorBankBytes: %v", err)
	}
	// Corrupt bank 1 while leaving bank 0 intact.
	rvBytes[bankBytes+storeio.RootVectorBankHeaderBytes] ^= 0xFF
	if err := os.WriteFile(rvPath, rvBytes, 0o600); err != nil {
		t.Fatalf("write torn checkpoint.roots: %v", err)
	}
	{
		rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, tornDir, 4096)
		if rg.CheckpointAppliedIndex() != 90 || rg.AppliedIndex() != 90 {
			rclean()
			t.Fatalf("torn-bank reopen: cert=%d applied=%d, want 90/90",
				rg.CheckpointAppliedIndex(), rg.AppliedIndex())
		}
		if ru.Len() < 1000 {
			rclean()
			t.Fatalf("torn-bank user.Len() = %d, want >= 1000", ru.Len())
		}
		_ = rs
		rclean()
		for _, name := range []string{"system.vjc", "user.vjc"} {
			f, err := os.Open(filepath.Join(tornDir, name))
			if err != nil {
				t.Fatalf("open %s for Verify: %v", name, err)
			}
			if _, err := Verify(f); err != nil {
				_ = f.Close()
				t.Fatalf("Verify(%s) after torn bank: %v", name, err)
			}
			_ = f.Close()
		}
	}
}

func BenchmarkCheckpointGroupUpdateConsecutive_JournalVsWALBacked(b *testing.B) {
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	const numKeys = 256
	keys := make([][]byte, numKeys)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("user-key-%06d", i))
	}
	payload := []byte(`{"id":1,"counter":42,"name":"benchmark-row","status":"active"}`)

	runBench := func(b *testing.B, walBacked bool) {
		dir := b.TempDir()
		sysFile, err := os.OpenFile(filepath.Join(dir, "system.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			b.Fatalf("create system.vjc: %v", err)
		}
		defer sysFile.Close()
		userFile, err := os.OpenFile(filepath.Join(dir, "user.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			b.Fatalf("create user.vjc: %v", err)
		}
		defer userFile.Close()

		var sysOpts, userOpts Options
		if walBacked {
			sysOpts = Options{
				Durability: DurabilityBufferedVisible, OpaqueValues: true,
				MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 512, MaxBatchBytes: 1 << 20,
			}
			userOpts = Options{
				Durability:  DurabilityBufferedVisible,
				MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 512, MaxBatchBytes: 1 << 20,
			}
		} else {
			sysOpts = Options{
				Durability: DurabilitySync, OpaqueValues: true,
				MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 512, MaxBatchBytes: 1 << 20,
				SealedRecoveryJournalBytes: 16 << 20, PortableSealedCapacity: true,
			}
			userOpts = Options{
				Durability:  DurabilitySync,
				MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 512, MaxBatchBytes: 1 << 20,
				SealedRecoveryJournalBytes: 16 << 20, PortableSealedCapacity: true,
			}
		}
		sysColl, err := Create(sysFile, sysOpts)
		if err != nil {
			b.Fatalf("Create(sys): %v", err)
		}
		defer sysColl.Close()
		userColl, err := Create(userFile, userOpts)
		if err != nil {
			b.Fatalf("Create(user): %v", err)
		}
		defer userColl.Close()
		logOpts := TxnLogOptions{}
		if !walBacked {
			logOpts = TxnLogOptions{Capacity: 1 << 20, SealedCapacity: true, PortableCapacity: true}
		}
		log, err := NewTxnLog(dir, logOpts)
		if err != nil {
			b.Fatalf("OpenTxnLog: %v", err)
		}
		defer log.Close()
		members := []NamedTable{
			{Name: "system", Table: sysColl},
			{Name: "user", Table: userColl},
		}
		groupOpts := CheckpointGroupOptions{
			WALBacked:             walBacked,
			BufferedJournalWrites: !walBacked,
			OverlaySlotGeometry:   true,
		}
		if !walBacked {
			groupOpts.CheckpointEvery = 128
		}
		group, err := NewCheckpointGroup(log, members, groupOpts)
		if err != nil {
			b.Fatalf("NewCheckpointGroup: %v", err)
		}
		defer group.Close()

		// Seed initial keys so benchmark measures update_existing hot path.
		var applied uint64 = 1
		if err := group.UpdateConsecutive(applied, applied, members, limits, func(db *DatabaseBatch) error {
			sb, _ := db.TableHandle(sysColl)
			ub, _ := db.TableHandle(userColl)
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], applied)
			if err := sb.Put([]byte("state"), buf[:]); err != nil {
				return err
			}
			for _, k := range keys {
				if err := ub.Put(k, payload); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatalf("seed: %v", err)
		}
		if err := group.Checkpoint(); err != nil {
			b.Fatalf("seed Checkpoint: %v", err)
		}

		latencies := make([]time.Duration, 0, b.N)
		var stateBuf [8]byte
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			applied++
			start := time.Now()
			if err := group.UpdateConsecutive(applied, applied, members, limits, func(db *DatabaseBatch) error {
				sb, _ := db.TableHandle(sysColl)
				ub, _ := db.TableHandle(userColl)
				binary.LittleEndian.PutUint64(stateBuf[:], applied)
				if err := sb.Put([]byte("state"), stateBuf[:]); err != nil {
					return err
				}
				return ub.Put(keys[i%numKeys], payload)
			}); err != nil {
				b.Fatalf("UpdateConsecutive(%d): %v", applied, err)
			}
			latencies = append(latencies, time.Since(start))
		}
		b.StopTimer()
		if len(latencies) > 0 {
			slices.Sort(latencies)
			p50 := latencies[len(latencies)/2]
			p99 := latencies[(len(latencies)*99)/100]
			b.ReportMetric(float64(p50.Nanoseconds())/1e3, "p50_us")
			b.ReportMetric(float64(p99.Nanoseconds())/1e3, "p99_us")
		}
	}

	b.Run("JournalBacked", func(b *testing.B) { runBench(b, false) })
	b.Run("WALBacked", func(b *testing.B) { runBench(b, true) })
}

func TestCheckpointGroupWALBackedCrashMidCheckpointMemberFlush(t *testing.T) {
	dir := t.TempDir()
	sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
	defer cleanup()

	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	applyIndex := func(g *CheckpointGroup, sc, uc *Table, idx uint64) {
		t.Helper()
		m := []NamedTable{
			{Name: "system", Table: sc},
			{Name: "user", Table: uc},
		}
		if err := g.UpdateConsecutive(idx, idx, m, limits, func(db *DatabaseBatch) error {
			sb, err := db.TableHandle(sc)
			if err != nil {
				return err
			}
			ub, err := db.TableHandle(uc)
			if err != nil {
				return err
			}
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], idx)
			if err := sb.Put([]byte("applied"), buf[:]); err != nil {
				return err
			}
			key := fmt.Sprintf("k-%04d", idx)
			val := fmt.Sprintf(`{"idx":%d,"pad":"%s"}`, idx, strings.Repeat("m", 128))
			return ub.Put([]byte(key), []byte(val))
		}); err != nil {
			t.Fatalf("UpdateConsecutive(%d): %v", idx, err)
		}
	}

	// Commit 1..20 and publish checkpoint.roots at Applied=20.
	for i := uint64(1); i <= 20; i++ {
		applyIndex(group, sysColl, userColl, i)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(20): %v", err)
	}
	sysGenAt20 := sysColl.DurableGeneration()
	userGenAt20 := userColl.DurableGeneration()

	// Apply 21..40 in RAM only.
	for i := uint64(21); i <= 40; i++ {
		applyIndex(group, sysColl, userColl, i)
	}

	// Inject a mid-checkpoint crash after the first member ("system") has flushed
	// its newer generation to system.vjc, BEFORE "user" flushes and BEFORE
	// checkpoint.roots is updated.
	crashDir := t.TempDir()
	var flushedSysGen uint64
	sentinelErr := errors.New("injected mid-checkpoint crash")
	walBackedCheckpointAfterMemberFlushHook = func(memberName string) error {
		if memberName == "system" {
			flushedSysGen = sysColl.DurableGeneration()
			copyDirFiles(t, dir, crashDir)
			return sentinelErr
		}
		return nil
	}
	defer func() { walBackedCheckpointAfterMemberFlushHook = nil }()

	err := group.Checkpoint()
	if !errors.Is(err, sentinelErr) {
		t.Fatalf("Checkpoint() with injected fault = %v, want %v", err, sentinelErr)
	}
	if flushedSysGen <= sysGenAt20 {
		t.Fatalf("expected system.vjc to flush past gen %d before crash, got %d", sysGenAt20, flushedSysGen)
	}
	if userColl.DurableGeneration() != userGenAt20 {
		t.Fatalf("expected user.vjc to remain at gen %d before crash, got %d", userGenAt20, userColl.DurableGeneration())
	}

	// Reopen the torn-checkpoint directory: system.vjc MUST roll back to genAt20
	// via exactRoot, and Raft replay 21..40 MUST converge cleanly.
	rSys, rUser, _, rGroup, rCleanup := reopenWALBackedTestGroup(t, crashDir, 4096)
	defer rCleanup()

	if got := rGroup.CheckpointAppliedIndex(); got != 20 {
		t.Fatalf("reopened CheckpointAppliedIndex = %d, want 20", got)
	}
	if got := rSys.DurableGeneration(); got != sysGenAt20 {
		t.Fatalf("reopened system DurableGeneration = %d, want %d", got, sysGenAt20)
	}
	if rUser.Len() != 20 {
		t.Fatalf("reopened user Len = %d, want 20", rUser.Len())
	}
	val, found, err := rSys.AppendRaw(nil, []byte("applied"))
	if err != nil || !found || binary.LittleEndian.Uint64(val) != 20 {
		t.Fatalf("reopened system applied = (%x, %v, %v), want 20", val, found, err)
	}

	// Replay 21..40 and checkpoint cleanly.
	walBackedCheckpointAfterMemberFlushHook = nil
	for i := uint64(21); i <= 40; i++ {
		applyIndex(rGroup, rSys, rUser, i)
	}
	if err := rGroup.Checkpoint(); err != nil {
		t.Fatalf("replayed Checkpoint(40): %v", err)
	}
	if rUser.Len() != 40 {
		t.Fatalf("replayed user Len = %d, want 40", rUser.Len())
	}
	for _, name := range []string{"system.vjc", "user.vjc"} {
		vf, err := os.Open(filepath.Join(crashDir, name))
		if err != nil {
			t.Fatalf("open %s for Verify: %v", name, err)
		}
		if _, err := Verify(vf); err != nil {
			_ = vf.Close()
			t.Fatalf("Verify(%s): %v", name, err)
		}
		_ = vf.Close()
	}
}

func TestCheckpointGroupWALBackedSameCutAndZeroCutUpdates(t *testing.T) {
	dir := t.TempDir()
	sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	members := []NamedTable{
		{Name: "system", Table: sysColl},
		{Name: "user", Table: userColl},
	}

	// Update at applied == 0 (e.g. bootstrap metadata before first Raft entry).
	if err := group.Update(0, members, limits, func(db *DatabaseBatch) error {
		sb, err := db.TableHandle(sysColl)
		if err != nil {
			return err
		}
		return sb.Put([]byte("meta"), []byte("v0"))
	}); err != nil {
		t.Fatalf("Update(0): %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(0): %v", err)
	}
	cleanup()

	// Reopen at applied == 0 and verify metadata survived.
	sysColl, userColl, _, group, cleanup = reopenWALBackedTestGroup(t, dir, 4096)
	if got := group.CheckpointAppliedIndex(); got != 0 {
		t.Fatalf("reopened CheckpointAppliedIndex = %d, want 0", got)
	}
	val, found, err := sysColl.AppendRaw(nil, []byte("meta"))
	if err != nil || !found || string(val) != "v0" {
		t.Fatalf("meta after zero-cut reopen = (%q, %v, %v), want v0", val, found, err)
	}

	// Update at applied == 1, checkpoint, then second Update at same applied == 1, checkpoint.
	members = []NamedTable{
		{Name: "system", Table: sysColl},
		{Name: "user", Table: userColl},
	}
	if err := group.Update(1, members, limits, func(db *DatabaseBatch) error {
		sb, _ := db.TableHandle(sysColl)
		return sb.Put([]byte("meta"), []byte("v1-a"))
	}); err != nil {
		t.Fatalf("Update(1-a): %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1-a): %v", err)
	}
	if err := group.Update(1, members, limits, func(db *DatabaseBatch) error {
		sb, _ := db.TableHandle(sysColl)
		return sb.Put([]byte("meta"), []byte("v1-b"))
	}); err != nil {
		t.Fatalf("Update(1-b): %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1-b): %v", err)
	}
	cleanup()

	// Reopen and verify the same-cut physical refresh persisted v1-b.
	sysColl, _, _, group, cleanup = reopenWALBackedTestGroup(t, dir, 4096)
	defer cleanup()
	if got := group.CheckpointAppliedIndex(); got != 1 {
		t.Fatalf("reopened CheckpointAppliedIndex = %d, want 1", got)
	}
	val, found, err = sysColl.AppendRaw(nil, []byte("meta"))
	if err != nil || !found || string(val) != "v1-b" {
		t.Fatalf("meta after same-cut reopen = (%q, %v, %v), want v1-b", val, found, err)
	}
}

func TestCheckpointGroupWALBackedSecondaryAndUniqueIndexes(t *testing.T) {
	dir := t.TempDir()
	sysFile, err := os.OpenFile(filepath.Join(dir, "system.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create system.vjc: %v", err)
	}
	userFile, err := os.OpenFile(filepath.Join(dir, "user.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = sysFile.Close()
		t.Fatalf("create user.vjc: %v", err)
	}
	sysOpts := Options{
		Durability:        DurabilityBufferedVisible,
		OpaqueValues:      true,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	userOpts := Options{
		Durability:        DurabilityBufferedVisible,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
		Indexes: []store.IndexDefinition{
			{Name: "email", Paths: []string{"/email"}, Unique: true},
			{Name: "dept", Paths: []string{"/dept"}},
		},
	}
	sysColl, err := Create(sysFile, sysOpts)
	if err != nil {
		t.Fatalf("Create(system): %v", err)
	}
	userColl, err := Create(userFile, userOpts)
	if err != nil {
		t.Fatalf("Create(user): %v", err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	members := []NamedTable{
		{Name: "system", Table: sysColl},
		{Name: "user", Table: userColl},
	}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: 4096,
		WALBacked:       true,
	})
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	defer func() {
		_ = group.Close()
		_ = log.Close()
		_ = sysColl.Close()
		_ = userColl.Close()
		_ = sysFile.Close()
		_ = userFile.Close()
	}()

	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 4 << 20}
	// Insert 10 rows with unique email and non-unique dept.
	for i := uint64(1); i <= 10; i++ {
		if err := group.UpdateConsecutive(i, i, members, limits, func(db *DatabaseBatch) error {
			sb, _ := db.TableHandle(sysColl)
			ub, _ := db.TableHandle(userColl)
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], i)
			if err := sb.Put([]byte("applied"), buf[:]); err != nil {
				return err
			}
			key := fmt.Sprintf("u-%02d", i)
			doc := fmt.Sprintf(`{"email":"u%d@example.com","dept":"d%d"}`, i, i%3)
			return ub.Put([]byte(key), []byte(doc))
		}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	// Unique index conflict MUST be rejected cleanly without advancing applied.
	if err := group.UpdateConsecutive(11, 11, members, limits, func(db *DatabaseBatch) error {
		sb, _ := db.TableHandle(sysColl)
		ub, _ := db.TableHandle(userColl)
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], 11)
		if err := sb.Put([]byte("applied"), buf[:]); err != nil {
			return err
		}
		return ub.Put([]byte("u-conflict"), []byte(`{"email":"u1@example.com","dept":"d0"}`))
	}); !errors.Is(err, store.ErrUniqueIndexViolation) {
		t.Fatalf("duplicate unique email = %v, want ErrUniqueIndexViolation", err)
	}
	if got := group.AppliedIndex(); got != 10 {
		t.Fatalf("AppliedIndex after rejected unique conflict = %d, want 10", got)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(10): %v", err)
	}

	// Update + delete in uncheckpointed window 11..12, then crash and replay.
	apply11 := func(g *CheckpointGroup, sc, uc *Table) {
		t.Helper()
		m := []NamedTable{{Name: "system", Table: sc}, {Name: "user", Table: uc}}
		if err := g.UpdateConsecutive(11, 11, m, limits, func(db *DatabaseBatch) error {
			sb, _ := db.TableHandle(sc)
			ub, _ := db.TableHandle(uc)
			var buf [8]byte
			binary.LittleEndian.PutUint64(buf[:], 11)
			if err := sb.Put([]byte("applied"), buf[:]); err != nil {
				return err
			}
			if err := ub.Put([]byte("u-01"), []byte(`{"email":"u1-new@example.com","dept":"d9"}`)); err != nil {
				return err
			}
			return ub.Delete([]byte("u-02"))
		}); err != nil {
			t.Fatalf("apply11: %v", err)
		}
	}
	apply11(group, sysColl, userColl)

	crashDir := t.TempDir()
	copyDirFiles(t, dir, crashDir)

	rSysF, err := os.OpenFile(filepath.Join(crashDir, "system.vjc"), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open system.vjc: %v", err)
	}
	defer rSysF.Close()
	rUserF, err := os.OpenFile(filepath.Join(crashDir, "user.vjc"), os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open user.vjc: %v", err)
	}
	defer rUserF.Close()
	colls, rLog, rGroup, err := OpenTablesWithWALBackedCheckpointGroup(
		crashDir, TxnLogOptions{},
		[]TransactionTableOpen{
			{File: rSysF, Options: sysOpts},
			{File: rUserF, Options: userOpts},
		},
		[]string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: 4096},
	)
	if err != nil {
		t.Fatalf("reopen indexed WAL-backed group: %v", err)
	}
	defer func() {
		_ = rGroup.Close()
		_ = rLog.Close()
		_ = colls[0].Close()
		_ = colls[1].Close()
	}()
	if got := rGroup.CheckpointAppliedIndex(); got != 10 {
		t.Fatalf("reopened CheckpointAppliedIndex = %d, want 10", got)
	}
	apply11(rGroup, colls[0], colls[1])
	if err := rGroup.Checkpoint(); err != nil {
		t.Fatalf("replayed Checkpoint(11): %v", err)
	}
	if colls[1].Len() != 9 {
		t.Fatalf("replayed indexed user Len = %d, want 9", colls[1].Len())
	}
	for _, name := range []string{"system.vjc", "user.vjc"} {
		vf, err := os.Open(filepath.Join(crashDir, name))
		if err != nil {
			t.Fatalf("open %s: %v", name, err)
		}
		if _, err := Verify(vf); err != nil {
			_ = vf.Close()
			t.Fatalf("Verify(%s): %v", name, err)
		}
		_ = vf.Close()
	}
}

func TestCheckpointGroupWALBackedUnsupportedOpsAndOpenValidation(t *testing.T) {
	dir := t.TempDir()
	groupID := [32]byte{1, 2, 3, 4}
	lineage := [32]byte{5, 6, 7, 8}

	sysFile, err := os.OpenFile(filepath.Join(dir, "system.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create system.vjc: %v", err)
	}
	sysOpts := Options{Durability: DurabilityBufferedVisible, OpaqueValues: true}
	sysColl, err := Create(sysFile, sysOpts)
	if err != nil {
		t.Fatalf("Create(system): %v", err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	members := []NamedTable{{Name: "system", Table: sysColl}}
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		WALBacked:        true,
		WALBackedGroupID: groupID,
		WALBackedLineage: lineage,
	})
	if err != nil {
		t.Fatalf("NewCheckpointGroup: %v", err)
	}

	// Unsupported legacy / certificate operations must return typed errors, never panic.
	auth := [32]byte{9}
	witness := CheckpointMembershipWitness{Sequence: 1, Source: [32]byte{1}, Target: [32]byte{2}}
	if _, err := group.PrepareMembershipTransition(members, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("PrepareMembershipTransition = %v, want ErrCheckpointMembershipTransition", err)
	}
	if err := group.ObserveMembershipTransition(witness, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("ObserveMembershipTransition = %v, want ErrCheckpointMembershipTransition", err)
	}
	if err := group.FinalizeMembershipTransition(witness, auth, 1, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("FinalizeMembershipTransition = %v, want ErrCheckpointMembershipTransition", err)
	}
	if err := group.FinalizeMembershipTransitionAfterEmptySuffix(witness, auth, 1, 3, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("FinalizeMembershipTransitionAfterEmptySuffix = %v, want ErrCheckpointMembershipTransition", err)
	}
	if err := group.ObserveCommittedSourceMembershipTransition(witness, auth, 1, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("ObserveCommittedSourceMembershipTransition = %v, want ErrCheckpointMembershipTransition", err)
	}
	if err := group.ObserveCommittedSourceMembershipTransitionAfterEmptySuffix(witness, auth, 1, 3, auth); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("ObserveCommittedSourceMembershipTransitionAfterEmptySuffix = %v, want ErrCheckpointMembershipTransition", err)
	}
	if _, err := group.CaptureExactRootVectorResult(filepath.Join(dir, "other.roots"), RootVectorCut{}); !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("CaptureExactRootVectorResult = %v, want ErrCheckpointGroupSequence", err)
	}
	if _, err := group.SealRetentionFloor(1); !errors.Is(err, ErrCheckpointRetentionWitness) {
		t.Fatalf("SealRetentionFloor = %v, want ErrCheckpointRetentionWitness", err)
	}
	if err := group.ValidateRetentionWitness(CheckpointRetentionWitness{}); !errors.Is(err, ErrCheckpointRetentionWitness) {
		t.Fatalf("ValidateRetentionWitness = %v, want ErrCheckpointRetentionWitness", err)
	}

	// Idempotent Close().
	if err := group.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	_ = log.Close()
	_ = sysColl.Close()
	_ = sysFile.Close()

	// 1. Mismatched GroupID / Lineage on reopen must be rejected.
	reopenWith := func(targetDir string, reqOpts Options, cgOpts CheckpointGroupOptions) error {
		f, err := os.OpenFile(filepath.Join(targetDir, "system.vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("open system.vjc: %v", err)
		}
		defer f.Close()
		colls, l, g, openErr := OpenTablesWithWALBackedCheckpointGroup(
			targetDir, TxnLogOptions{},
			[]TransactionTableOpen{{File: f, Options: reqOpts}},
			[]string{"system"},
			cgOpts,
		)
		if openErr == nil {
			_ = g.Close()
			_ = l.Close()
			for _, c := range colls {
				_ = c.Close()
			}
		}
		return openErr
	}
	if err := reopenWith(dir, sysOpts, CheckpointGroupOptions{WALBackedGroupID: [32]byte{99}}); !errors.Is(err, storeio.ErrRootVectorIdentity) {
		t.Fatalf("mismatched GroupID = %v, want ErrRootVectorIdentity", err)
	}
	if err := reopenWith(dir, sysOpts, CheckpointGroupOptions{WALBackedLineage: [32]byte{99}}); !errors.Is(err, storeio.ErrRootVectorIdentity) {
		t.Fatalf("mismatched Lineage = %v, want ErrRootVectorIdentity", err)
	}
	// Matching GroupID + Lineage succeeds.
	if err := reopenWith(dir, sysOpts, CheckpointGroupOptions{WALBackedGroupID: groupID, WALBackedLineage: lineage}); err != nil {
		t.Fatalf("matching GroupID+Lineage = %v, want nil", err)
	}

	// 2. Invalid member durability options must fail BEFORE creating any .rjournal sidecar.
	badOptsDir := t.TempDir()
	copyDirFiles(t, dir, badOptsDir)
	if err := reopenWith(badOptsDir, Options{Durability: DurabilitySync, OpaqueValues: true}, CheckpointGroupOptions{}); !errors.Is(err, ErrDatabaseTransactionUnsupportedLane) {
		t.Fatalf("DurabilitySync reopen = %v, want ErrDatabaseTransactionUnsupportedLane", err)
	}
	if _, statErr := os.Stat(filepath.Join(badOptsDir, "system.vjc.rjournal")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("rejected reopen created system.vjc.rjournal: %v", statErr)
	}

	// 3. Conflicting legacy checkpoint.vgc or txn.vtm beside checkpoint.roots must be rejected.
	for _, legacyFile := range []string{checkpointGroupFilename, txnMarkerFilename} {
		mixedDir := t.TempDir()
		copyDirFiles(t, dir, mixedDir)
		if err := os.WriteFile(filepath.Join(mixedDir, legacyFile), []byte("stub"), 0o600); err != nil {
			t.Fatalf("write %s: %v", legacyFile, err)
		}
		if err := reopenWith(mixedDir, sysOpts, CheckpointGroupOptions{}); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("mixed %s reopen = %v, want ErrCheckpointGroupCorrupt", legacyFile, err)
		}
	}
}

func TestCheckpointGroupWALBackedAdoptActivationCrashSeam(t *testing.T) {
	dir := t.TempDir()
	syncOpts := Options{Durability: DurabilitySync, OpaqueValues: true}
	sysPath := filepath.Join(dir, "system.vjc")
	sysFile, err := os.OpenFile(sysPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("create system.vjc: %v", err)
	}
	sysColl, err := Create(sysFile, syncOpts)
	if err != nil {
		_ = sysFile.Close()
		t.Fatalf("Create(system): %v", err)
	}
	journalPath := RecoveryJournalPath(sysPath)
	beforeInfo, err := os.Stat(journalPath)
	if err != nil || beforeInfo.Size() == 0 {
		t.Fatalf("expected non-empty .rjournal before adoption, got info=%v err=%v", beforeInfo, err)
	}
	savedJournalBytes, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatalf("read initial .rjournal: %v", err)
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	group, err := NewCheckpointGroup(log, []NamedTable{
		{Name: "system", Table: sysColl},
	}, CheckpointGroupOptions{
		WALBacked:              true,
		WALBackedAdoptExisting: true,
	})
	if err != nil {
		t.Fatalf("NewCheckpointGroup(WALBackedAdoptExisting): %v", err)
	}
	afterInfo, err := os.Stat(journalPath)
	if err != nil || afterInfo.Size() != 0 {
		t.Fatalf("expected truncated 0-byte .rjournal after adoption, got info=%v err=%v", afterInfo, err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, txnMarkerFilename)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected unused txn.vtm removed after adoption, got %v", statErr)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}
	_ = log.Close()
	_ = sysColl.Close()
	_ = sysFile.Close()

	// Simulate crash right after checkpoint.roots Publish and before .rjournal
	// truncation and unused txn.vtm removal.
	if err := os.WriteFile(journalPath, savedJournalBytes, 0o600); err != nil {
		t.Fatalf("restore .rjournal: %v", err)
	}
	emptyMarker, err := storeio.CreateTxnMarker(filepath.Join(dir, txnMarkerFilename), storeio.TxnMarkerOptions{})
	if err != nil {
		t.Fatalf("create empty txn.vtm: %v", err)
	}
	if err := emptyMarker.Close(); err != nil {
		t.Fatalf("close empty txn.vtm: %v", err)
	}

	reopenFile, err := os.OpenFile(sysPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("reopen system.vjc: %v", err)
	}
	colls, reopenedLog, reopenedGroup, err := OpenTablesWithCheckpointGroup(
		dir, TxnLogOptions{},
		[]TransactionTableOpen{{File: reopenFile, Options: syncOpts}},
		[]string{"system"},
		CheckpointGroupOptions{},
	)
	if err != nil {
		_ = reopenFile.Close()
		t.Fatalf("OpenTablesWithCheckpointGroup after post-Publish crash seam: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, txnMarkerFilename)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("reopen did not remove leftover empty txn.vtm: %v", statErr)
	}
	reclaimedInfo, err := os.Stat(journalPath)
	if err != nil || reclaimedInfo.Size() != 0 {
		t.Fatalf("reopen did not truncate leftover .rjournal: info=%v err=%v", reclaimedInfo, err)
	}
	_ = reopenedGroup.Close()
	_ = reopenedLog.Close()
	for _, c := range colls {
		_ = c.Close()
	}
	_ = reopenFile.Close()
}

func TestCheckpointGroupWALBackedBulkSeedAndUpdate(t *testing.T) {
	for _, batchSize := range []int{64, 128, 256} {
		for _, adopt := range []bool{false, true} {
			name := fmt.Sprintf("batch_%d_adopt_%v", batchSize, adopt)
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				sysPath := filepath.Join(dir, "system.vjc")
				userPath := filepath.Join(dir, "user.vjc")
				sysFile, err := os.OpenFile(sysPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
				if err != nil {
					t.Fatalf("create system.vjc: %v", err)
				}
				userFile, err := os.OpenFile(userPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
				if err != nil {
					_ = sysFile.Close()
					t.Fatalf("create user.vjc: %v", err)
				}
				durability := DurabilityBufferedVisible
				if adopt {
					durability = DurabilitySync
				}
				sysOpts := Options{
					Durability:        durability,
					OpaqueValues:      true,
					MaxKeyBytes:       256,
					MaxDocumentBytes:  64 << 10,
					MaxBatchDocuments: 512,
					MaxBatchBytes:     1 << 20,
				}
				userOpts := Options{
					Durability:        durability,
					MaxKeyBytes:       256,
					MaxDocumentBytes:  64 << 10,
					MaxBatchDocuments: 512,
					MaxBatchBytes:     1 << 20,
				}
				sysColl, err := Create(sysFile, sysOpts)
				if err != nil {
					_ = sysFile.Close()
					_ = userFile.Close()
					t.Fatalf("Create(system): %v", err)
				}
				userColl, err := Create(userFile, userOpts)
				if err != nil {
					_ = sysColl.Close()
					_ = sysFile.Close()
					_ = userFile.Close()
					t.Fatalf("Create(user): %v", err)
				}
				log, err := NewTxnLog(dir, TxnLogOptions{})
				if err != nil {
					_ = sysColl.Close()
					_ = userColl.Close()
					_ = sysFile.Close()
					_ = userFile.Close()
					t.Fatalf("NewTxnLog: %v", err)
				}
				members := []NamedTable{
					{Name: "system", Table: sysColl},
					{Name: "user", Table: userColl},
				}
				group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
					WALBacked:              true,
					WALBackedAdoptExisting: adopt,
					OverlaySlotGeometry:    true,
				})
				if err != nil {
					_ = log.Close()
					_ = sysColl.Close()
					_ = userColl.Close()
					_ = sysFile.Close()
					_ = userFile.Close()
					t.Fatalf("NewCheckpointGroup: %v", err)
				}
				closedInitial := false
				defer func() {
					if !closedInitial {
						_ = group.Close()
						_ = log.Close()
						_ = sysColl.Close()
						_ = userColl.Close()
						_ = sysFile.Close()
						_ = userFile.Close()
					}
				}()

				limits := TxnLimits{
					MaxTables:    4,
					MaxDocuments: 512,
					MaxBytes:     1 << 20,
				}
				const totalRows = 8192
				const totalUpdates = 2000
				var applied uint64
				for start := 0; start < totalRows; start += batchSize {
					end := min(start+batchSize, totalRows)
					applied++
					if err := group.UpdateConsecutive(applied, applied, members, limits, func(b *DatabaseBatch) error {
						sb, err := b.Table("system")
						if err != nil {
							return err
						}
						var appliedBuf [8]byte
						binary.BigEndian.PutUint64(appliedBuf[:], applied)
						if err := sb.Put([]byte("applied"), appliedBuf[:]); err != nil {
							return err
						}
						ub, err := b.Table("user")
						if err != nil {
							return err
						}
						for id := start; id < end; id++ {
							key := fmt.Sprintf("row/%08d", id)
							val := fmt.Sprintf(`{"id":%d,"k":%d,"v":0,"payload":"%s"}`, id, id%97, strings.Repeat("x", 96))
							if err := ub.Put([]byte(key), []byte(val)); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatalf("seed UpdateConsecutive(applied=%d, rows=[%d,%d)): %v", applied, start, end, err)
					}
				}
				if got := userColl.Len(); got != totalRows {
					t.Fatalf("user.Len() after seed = %d, want %d", got, totalRows)
				}

				for u := 1; u <= totalUpdates; u++ {
					applied++
					id := (u * 37) % totalRows
					if err := group.UpdateConsecutive(applied, applied, members, limits, func(b *DatabaseBatch) error {
						sb, err := b.Table("system")
						if err != nil {
							return err
						}
						var appliedBuf [8]byte
						binary.BigEndian.PutUint64(appliedBuf[:], applied)
						if err := sb.Put([]byte("applied"), appliedBuf[:]); err != nil {
							return err
						}
						ub, err := b.Table("user")
						if err != nil {
							return err
						}
						key := fmt.Sprintf("row/%08d", id)
						val := fmt.Sprintf(`{"id":%d,"k":%d,"v":%d,"payload":"%s"}`, id, id%97, u, strings.Repeat("y", 96))
						return ub.Put([]byte(key), []byte(val))
					}); err != nil {
						t.Fatalf("update %d UpdateConsecutive(applied=%d, id=%d): %v", u, applied, id, err)
					}
				}

				if err := group.Checkpoint(); err != nil {
					t.Fatalf("group.Checkpoint: %v", err)
				}
				if err := group.Close(); err != nil {
					t.Fatalf("group.Close: %v", err)
				}
				if err := log.Close(); err != nil {
					t.Fatalf("log.Close: %v", err)
				}
				if err := sysColl.Close(); err != nil {
					t.Fatalf("sysColl.Close: %v", err)
				}
				if err := userColl.Close(); err != nil {
					t.Fatalf("userColl.Close: %v", err)
				}
				if _, err := Verify(sysFile); err != nil {
					t.Fatalf("Verify(system): %v", err)
				}
				if _, err := Verify(userFile); err != nil {
					t.Fatalf("Verify(user): %v", err)
				}
				if err := sysFile.Close(); err != nil {
					t.Fatalf("sysFile.Close: %v", err)
				}
				if err := userFile.Close(); err != nil {
					t.Fatalf("userFile.Close: %v", err)
				}
				closedInitial = true

				reopenSysFile, err := os.OpenFile(sysPath, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("reopen system.vjc: %v", err)
				}
				defer func() { _ = reopenSysFile.Close() }()
				reopenUserFile, err := os.OpenFile(userPath, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("reopen user.vjc: %v", err)
				}
				defer func() { _ = reopenUserFile.Close() }()

				reopenedColls, reopenedLog, reopenedGroup, err := OpenTablesWithCheckpointGroup(
					dir, TxnLogOptions{},
					[]TransactionTableOpen{
						{File: reopenSysFile, Options: sysOpts},
						{File: reopenUserFile, Options: userOpts},
					},
					[]string{"system", "user"},
					CheckpointGroupOptions{
						OverlaySlotGeometry: true,
					},
				)
				if err != nil {
					t.Fatalf("OpenTablesWithCheckpointGroup: %v", err)
				}
				defer func() {
					_ = reopenedGroup.Close()
					_ = reopenedLog.Close()
					for _, c := range reopenedColls {
						_ = c.Close()
					}
				}()

				if reopenedGroup.AppliedIndex() != applied {
					t.Fatalf("reopened AppliedIndex = %d, want %d", reopenedGroup.AppliedIndex(), applied)
				}
				if reopenedGroup.CheckpointAppliedIndex() != applied {
					t.Fatalf("reopened CheckpointAppliedIndex = %d, want %d", reopenedGroup.CheckpointAppliedIndex(), applied)
				}
				if got := reopenedColls[1].Len(); got != totalRows {
					t.Fatalf("reopened user.Len() = %d, want %d", got, totalRows)
				}
				lastUpdatedID := (totalUpdates * 37) % totalRows
				wantVal := fmt.Sprintf(`{"id":%d,"k":%d,"payload":"%s","v":%d}`, lastUpdatedID, lastUpdatedID%97, strings.Repeat("y", 96), totalUpdates)
				gotVal, found, err := reopenedColls[1].AppendRaw(nil, []byte(fmt.Sprintf("row/%08d", lastUpdatedID)))
				if err != nil || !found {
					t.Fatalf("reopened AppendRaw(row/%08d): found=%v err=%v", lastUpdatedID, found, err)
				}
				if string(gotVal) != wantVal {
					t.Fatalf("reopened row/%08d = %q, want %q", lastUpdatedID, string(gotVal), wantVal)
				}
				if _, err := Verify(reopenSysFile); err != nil {
					t.Fatalf("Verify(reopened system): %v", err)
				}
				if _, err := Verify(reopenUserFile); err != nil {
					t.Fatalf("Verify(reopened user): %v", err)
				}
			})
		}
	}
}

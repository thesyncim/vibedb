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
	userOpts.QueueSlots = slots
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

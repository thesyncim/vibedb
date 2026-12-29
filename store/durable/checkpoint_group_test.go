package durable

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func newCheckpointGroupTestStore(
	t testing.TB, checkpointEvery uint64,
) (string, []NamedTable, *TxnLog, *CheckpointGroup) {
	return newCheckpointGroupTestStoreWithNames(
		t, checkpointEvery, "system", "user",
	)
}

func newCheckpointGroupTestResources(
	t testing.TB, names ...string,
) (string, []NamedTable, *TxnLog) {
	t.Helper()
	dir := t.TempDir()
	members := make([]NamedTable, len(names))
	for i, name := range names {
		members[i] = openTxnNamedTable(t, dir, name, txnTestOptions())
	}
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatalf("NewTxnLog: %v", err)
	}
	t.Cleanup(func() { _ = log.Close() })
	return dir, members, log
}

func (certificate *checkpointGroupCertificate) setTestMaxSpan(
	span uint8,
	txn, last uint64,
) {
	certificate.maxApplySpan = span
	certificate.maxSpanTxn = 0
	certificate.maxSpanFirst = 0
	certificate.maxSpanLast = 0
	if span > 1 {
		certificate.maxSpanTxn = txn
		certificate.maxSpanLast = last
		width := uint64(span)
		if last >= width {
			certificate.maxSpanFirst = last - width + 1
		}
	}
}

func checkpointGroupTestAllZero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func TestCheckpointGroupFileCertificateCheckPinsExactRegularEntry(t *testing.T) {
	t.Run("sibling certificate", func(t *testing.T) {
		dir := t.TempDir()
		file, err := os.OpenFile(
			filepath.Join(dir, "data.vjc"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := rejectCheckpointGroupCertificateForFile(file); err != nil {
			t.Fatalf("certificate-free entry: %v", err)
		}
		certificate, err := os.OpenFile(
			filepath.Join(dir, checkpointGroupFilename),
			os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		if err := certificate.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rejectCheckpointGroupCertificateForFile(file); !errors.Is(err, ErrCheckpointGroupRecoveryRequired) {
			t.Fatalf("sibling certificate = %v", err)
		}
	})

	t.Run("leaf symlink", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "target.vjc")
		created, err := os.OpenFile(target, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := created.Close(); err != nil {
			t.Fatal(err)
		}
		alias := filepath.Join(dir, "alias.vjc")
		if err := os.Symlink(target, alias); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		file, err := os.OpenFile(alias, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := rejectCheckpointGroupCertificateForFile(file); !errors.Is(err, ErrTransactionLogDirectoryMismatch) {
			t.Fatalf("leaf symlink = %v", err)
		}
	})

	t.Run("retargeted parent", func(t *testing.T) {
		root := t.TempDir()
		dir := filepath.Join(root, "live")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "data.vjc")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := os.Rename(dir, filepath.Join(root, "moved")); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		replacement, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := replacement.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rejectCheckpointGroupCertificateForFile(file); !errors.Is(err, ErrTransactionLogDirectoryMismatch) {
			t.Fatalf("retargeted parent = %v", err)
		}
	})
}

func TestCheckpointGroupCertificateMemberCapacity(t *testing.T) {
	names := func(count int) []string {
		result := make([]string, count)
		for i := range result {
			result[i] = "member-" + strconv.Itoa(i)
		}
		return result
	}

	t.Run("maximum", func(t *testing.T) {
		_, members, log := newCheckpointGroupTestResources(
			t, names(storeio.RootVectorMaxMembers)...,
		)
		group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{WALBackedAdoptExisting: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = group.Close() })
	})

	t.Run("one-over", func(t *testing.T) {
		requests := make([]TransactionTableOpen, storeio.RootVectorMaxMembers+1)
		if _, _, _, err := OpenTablesWithCheckpointGroup(
			filepath.Join(t.TempDir(), "must-not-open"), TxnLogOptions{},
			requests, names(storeio.RootVectorMaxMembers+1), CheckpointGroupOptions{},
		); !errors.Is(err, ErrTxnTable) {
			t.Fatalf("oversized recovery admission = %v", err)
		}
		dir, members, log := newCheckpointGroupTestResources(
			t, names(storeio.RootVectorMaxMembers+1)...,
		)
		group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{WALBackedAdoptExisting: true})
		if group != nil || !errors.Is(err, ErrTxnTable) {
			t.Fatalf("oversized group=%v err=%v", group, err)
		}
		log.regMu.Lock()
		registered := len(log.registered)
		log.regMu.Unlock()
		if registered != 0 || log.checkpointGroup != nil {
			t.Fatalf("oversized group side effects: registered=%d owner=%v", registered, log.checkpointGroup)
		}
		if _, statErr := os.Stat(filepath.Join(dir, checkpointGroupFilename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("oversized group certificate = %v", statErr)
		}
		for _, member := range members {
			if member.Table.checkpointGroup.Load() != nil ||
				member.Table.checkpointGroupRetired.Load() {
				t.Fatalf("oversized group fenced member %q", member.Name)
			}
		}
	})
}

func newCheckpointGroupTestStoreWithNames(
	t testing.TB, checkpointEvery uint64, names ...string,
) (string, []NamedTable, *TxnLog, *CheckpointGroup) {
	t.Helper()
	dir, members, log := newCheckpointGroupTestResources(t, names...)
	var err error
	group, err := NewCheckpointGroup(log, members, CheckpointGroupOptions{
		CheckpointEvery: checkpointEvery,
	})
	if err != nil {
		_ = log.Close()
		t.Fatalf("NewCheckpointGroup: %v", err)
	}
	t.Cleanup(func() {
		_ = group.Close()
	})
	return dir, members, log, group
}

func checkpointGroupPut(
	t testing.TB, group *CheckpointGroup, applied uint64,
	members []NamedTable, key string,
) {
	t.Helper()
	err := group.Update(applied, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		for _, member := range members {
			write, err := batch.Table(member.Name)
			if err != nil {
				return err
			}
			if err := write.Put([]byte(key), []byte(`{"n":1}`)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update(%d): %v", applied, err)
	}
}

func TestCheckpointGroupZeroSyncApplyAndExclusiveOwnership(t *testing.T) {
	_, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "one")

	stats := group.Stats()
	if stats.AppliedIndex != 1 || stats.CheckpointAppliedIndex != 0 ||
		stats.TransactionHighWater != 1 || stats.Updates != 1 ||
		stats.JournalSyncs != 0 || stats.MarkerSyncs != 0 ||
		stats.CertificateSyncs != 0 || stats.BarrierSyncs != 0 {
		t.Fatalf("post-apply stats = %+v", stats)
	}
	for _, member := range members {
		if _, ok := collectionDoc(t, member.Table, "one"); !ok {
			t.Fatalf("member %q missed atomic publication", member.Name)
		}
		if _, err := member.Table.Put([]byte("direct"), []byte(`{"n":2}`)); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q direct Put = %v", member.Name, err)
		}
		if err := member.Table.Flush(); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q Flush = %v", member.Name, err)
		}
		if err := member.Table.Close(); !errors.Is(err, ErrCheckpointGroupOwned) {
			t.Fatalf("member %q Close = %v", member.Name, err)
		}
	}
	if err := UpdateTables(log, members, defaultTxnLimits(), func(*DatabaseBatch) error {
		return nil
	}); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("generic UpdateTables = %v", err)
	}
	if err := log.Close(); !errors.Is(err, ErrCheckpointGroupOwned) {
		t.Fatalf("owned TxnLog.Close = %v", err)
	}

	if err := group.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	stats = group.Stats()
	if stats.CheckpointAppliedIndex != 1 || stats.CheckpointTransactions != 1 ||
		stats.JournalSyncs != uint64(len(members)) || stats.MarkerSyncs != 0 ||
		stats.CertificateSyncs != 1 || stats.BarrierSyncs != uint64(len(members)+1) {
		t.Fatalf("post-checkpoint stats = %+v", stats)
	}
}

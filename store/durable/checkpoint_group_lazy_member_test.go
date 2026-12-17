package durable

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckpointGroupCreateAndAddMemberWALBackedAndLegacy(t *testing.T) {
	for _, walBacked := range []bool{false, true} {
		name := "legacy"
		if walBacked {
			name = "wal_backed"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			sysPath := filepath.Join(dir, "system.vjc")
			userPath := filepath.Join(dir, "user.vjc")
			capturePath := filepath.Join(dir, "capture.vjc")

			openInitial := func(path string, opaque bool) (*os.File, *Table) {
				f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
				if err != nil {
					t.Fatalf("create %s: %v", path, err)
				}
				opts := Options{
					Durability:        DurabilitySync,
					OpaqueValues:      opaque,
					MaxKeyBytes:       256,
					MaxDocumentBytes:  64 << 10,
					MaxBatchDocuments: 64,
					MaxBatchBytes:     1 << 20,
				}
				if walBacked {
					opts.Durability = DurabilityBufferedVisible
				}
				c, err := Create(f, opts)
				if err != nil {
					_ = f.Close()
					t.Fatalf("Create(%s): %v", path, err)
				}
				return f, c
			}

			sysF, sysCol := openInitial(sysPath, true)
			userF, userCol := openInitial(userPath, false)
			log, err := NewTxnLog(dir, TxnLogOptions{})
			if err != nil {
				t.Fatalf("NewTxnLog: %v", err)
			}
			initialMembers := []NamedTable{
				{Name: "system", Table: sysCol},
				{Name: "user", Table: userCol},
			}
			group, err := NewCheckpointGroup(log, initialMembers, CheckpointGroupOptions{
				CheckpointEvery: 64,
				WALBacked:       walBacked,
			})
			if err != nil {
				t.Fatalf("NewCheckpointGroup: %v", err)
			}

			hasSidecar, hasCapture, err := CheckpointGroupHasMember(dir, "capture")
			if err != nil || !hasSidecar || hasCapture {
				t.Fatalf("initial CheckpointGroupHasMember = (%v, %v, %v), want (true, false, nil)", hasSidecar, hasCapture, err)
			}

			limits := TxnLimits{MaxTables: 4, MaxDocuments: 128, MaxBytes: 4 << 20}
			if err := group.UpdateConsecutive(1, 1, initialMembers, limits, func(db *DatabaseBatch) error {
				sb, err := db.TableHandle(sysCol)
				if err != nil {
					return err
				}
				ub, err := db.TableHandle(userCol)
				if err != nil {
					return err
				}
				var v [8]byte
				binary.LittleEndian.PutUint64(v[:], 1)
				if err := sb.Put([]byte("applied"), v[:]); err != nil {
					return err
				}
				return ub.Put([]byte("k1"), []byte(`{"id":"k1"}`))
			}); err != nil {
				t.Fatalf("initial update: %v", err)
			}

			// Lazily create & add capture member while the group is live.
			captureOpts := Options{
				Durability:        DurabilitySync,
				OpaqueValues:      true,
				MaxKeyBytes:       8,
				MaxDocumentBytes:  64 << 10,
				MaxBatchDocuments: 1,
				MaxBatchBytes:     (64 << 10) + 8,
				ReadConcurrency:   1,
				MaxRetiredExtents: 1024,
			}
			if walBacked {
				captureOpts.Durability = DurabilityBufferedVisible
			}
			before := group.rootVectorSequence
			capF, capCol, err := group.CreateAndAddMember("capture", capturePath, captureOpts)
			if err != nil {
				t.Fatalf("CreateAndAddMember: %v", err)
			}
			if walBacked {
				if group.rootVectorSequence < before+2 {
					t.Fatalf("replacement checkpoint sequence %d, want at least %d", group.rootVectorSequence, before+2)
				}
				if _, statErr := os.Stat(RecoveryJournalPath(capturePath)); !os.IsNotExist(statErr) {
					t.Fatalf("WAL-backed lazy capture created unexpected .rjournal: %v", statErr)
				}
			}

			hasSidecar, hasCapture, err = CheckpointGroupHasMember(dir, "capture")
			if err != nil || !hasSidecar || !hasCapture {
				t.Fatalf("post-add CheckpointGroupHasMember = (%v, %v, %v), want (true, true, nil)", hasSidecar, hasCapture, err)
			}

			allMembers := []NamedTable{
				{Name: "system", Table: sysCol},
				{Name: "user", Table: userCol},
				{Name: "capture", Table: capCol},
			}
			if !group.Owns(allMembers) {
				t.Fatal("group does not own newly added capture member")
			}

			// Commit atomically across system + user + lazy capture!
			var capKey [8]byte
			binary.BigEndian.PutUint64(capKey[:], 2)
			capVal := []byte("captured-transition-entry-2")
			if err := group.UpdateConsecutive(2, 2, allMembers, limits, func(db *DatabaseBatch) error {
				sb, err := db.TableHandle(sysCol)
				if err != nil {
					return err
				}
				ub, err := db.TableHandle(userCol)
				if err != nil {
					return err
				}
				cb, err := db.TableHandle(capCol)
				if err != nil {
					return err
				}
				var v [8]byte
				binary.LittleEndian.PutUint64(v[:], 2)
				if err := sb.Put([]byte("applied"), v[:]); err != nil {
					return err
				}
				if err := ub.Put([]byte("k2"), []byte(`{"id":"k2"}`)); err != nil {
					return err
				}
				return cb.Put(capKey[:], capVal)
			}); err != nil {
				t.Fatalf("update with lazy capture: %v", err)
			}
			if err := group.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			// Close everything cleanly and reopen all 3 members.
			if err := group.Close(); err != nil {
				t.Fatalf("group.Close: %v", err)
			}
			for _, c := range []*Table{sysCol, userCol, capCol} {
				if err := c.Close(); err != nil {
					t.Fatalf("table.Close: %v", err)
				}
			}
			if err := log.Close(); err != nil {
				t.Fatalf("log.Close: %v", err)
			}
			for _, f := range []*os.File{sysF, userF, capF} {
				if err := f.Close(); err != nil {
					t.Fatalf("file.Close: %v", err)
				}
			}

			verifyWALBackedDirFiles(t, dir, "system.vjc", "user.vjc", "capture.vjc")

			reopenFile := func(p string) *os.File {
				f, err := os.OpenFile(p, os.O_RDWR, 0)
				if err != nil {
					t.Fatalf("reopen %s: %v", p, err)
				}
				return f
			}
			rsF, ruF, rcF := reopenFile(sysPath), reopenFile(userPath), reopenFile(capturePath)
			defer rsF.Close()
			defer ruF.Close()
			defer rcF.Close()
			sysOpts := Options{Durability: DurabilitySync, OpaqueValues: true, MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 64, MaxBatchBytes: 1 << 20}
			userOpts := Options{Durability: DurabilitySync, MaxKeyBytes: 256, MaxDocumentBytes: 64 << 10, MaxBatchDocuments: 64, MaxBatchBytes: 1 << 20}
			if walBacked {
				sysOpts.Durability = DurabilityBufferedVisible
				userOpts.Durability = DurabilityBufferedVisible
			}
			reqs := []TransactionTableOpen{
				{File: rsF, Options: sysOpts},
				{File: ruF, Options: userOpts},
				{File: rcF, Options: captureOpts},
			}
			names := []string{"system", "user", "capture"}
			var cols []*Table
			var rlog *TxnLog
			var rgroup *CheckpointGroup
			if walBacked {
				cols, rlog, rgroup, err = OpenTablesWithWALBackedCheckpointGroup(dir, TxnLogOptions{}, reqs, names, CheckpointGroupOptions{CheckpointEvery: 64})
			} else {
				cols, rlog, rgroup, err = OpenTablesWithCheckpointGroup(dir, TxnLogOptions{}, reqs, names, CheckpointGroupOptions{CheckpointEvery: 64})
			}
			if err != nil {
				t.Fatalf("reopen 3-member group: %v", err)
			}
			defer func() {
				_ = rgroup.Close()
				for _, c := range cols {
					_ = c.Close()
				}
				_ = rlog.Close()
			}()
			if rgroup.AppliedIndex() != 2 || rgroup.CheckpointAppliedIndex() != 2 {
				t.Fatalf("reopened cuts = %d/%d, want 2/2", rgroup.AppliedIndex(), rgroup.CheckpointAppliedIndex())
			}
			got, found, err := cols[2].AppendRaw(nil, capKey[:])
			if err != nil || !found || !bytes.Equal(got, capVal) {
				t.Fatalf("reopened capture row = (%q, %v, %v), want %q", got, found, err, capVal)
			}
		})
	}
}

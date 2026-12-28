package durable

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestCheckpointGroupTargetTerminalAdmissionIsSideEffectFree(t *testing.T) {
	t.Run("declared-dirty-recycle-count", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		checkpointGroupPut(t, group, 1, members[1:], "dirty-terminal-member")
		checkpointGroupTestRewriteLiveJournalHeader(
			t,
			group,
			members[1].Table,
			func(header *storeio.RecoveryJournalHeader) {
				header.RecycleCount = math.MaxUint64
			},
		)
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[1:], 2,
		)
	})

	t.Run("declared-decision-sequence", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		checkpointGroupTestRewriteLiveJournalHeader(
			t,
			group,
			members[0].Table,
			func(header *storeio.RecoveryJournalHeader) {
				header.BaseSequence = math.MaxUint64
			},
		)
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[:1], 1,
		)
	})

	t.Run("declared-logical-generation", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		collection := members[0].Table
		checkpointGroupTestSetVisibleGeneration(
			t, collection, fileLogicalCutGenerationMask,
		)
		if got := collection.Generation(); got != fileLogicalCutGenerationMask {
			t.Fatalf("terminal fixture generation = %d", got)
		}
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[:1], 1,
		)
	})

	t.Run("generation-budget-exact-boundary", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		budget, ok := checkpointGroupMemberGenerationBudget(
			members[0].Table.options.MaxBatchDocuments,
		)
		if !ok || budget >= fileLogicalCutGenerationMask {
			t.Fatalf("generation budget = %d,%t", budget, ok)
		}
		checkpointGroupTestSetVisibleGeneration(
			t, members[0].Table, fileLogicalCutGenerationMask-budget,
		)
		beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
		beforeStats := group.Stats()
		beforeHeader := log.marker.Header()
		beforeCursor := log.marker.Cursor()
		group.mu.Lock()
		beforeOwner := group.certificateLocked()
		group.mu.Unlock()
		stop := errors.New("stop after exact-boundary admission")
		called := false
		err := group.Update(1, members[:1], defaultTxnLimits(), func(*DatabaseBatch) error {
			called = true
			return stop
		})
		if !called || !errors.Is(err, stop) {
			t.Fatalf("exact generation budget = called %v, err %v", called, err)
		}
		checkpointGroupTestRequireUnchangedOwner(
			t, dir, group, beforeDirectory, beforeStats,
			beforeHeader, beforeCursor, beforeOwner,
		)
	})

	t.Run("generation-budget-one-short", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		budget, ok := checkpointGroupMemberGenerationBudget(
			members[0].Table.options.MaxBatchDocuments,
		)
		if !ok || budget >= fileLogicalCutGenerationMask {
			t.Fatalf("generation budget = %d,%t", budget, ok)
		}
		checkpointGroupTestSetVisibleGeneration(
			t, members[0].Table, fileLogicalCutGenerationMask-budget+1,
		)
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[:1], 1,
		)
	})

	t.Run("recycle-budget-exact-boundary", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		budget, ok := checkpointGroupMemberRecycleBudget(
			members[0].Table.options.MaxBatchDocuments,
		)
		if !ok {
			t.Fatal("invalid recycle budget")
		}
		checkpointGroupTestRewriteLiveJournalHeader(
			t,
			group,
			members[0].Table,
			func(header *storeio.RecoveryJournalHeader) {
				header.RecycleCount = math.MaxUint64 - budget
			},
		)
		beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
		beforeStats := group.Stats()
		beforeHeader := log.marker.Header()
		beforeCursor := log.marker.Cursor()
		group.mu.Lock()
		beforeOwner := group.certificateLocked()
		group.mu.Unlock()
		stop := errors.New("stop after exact recycle-boundary admission")
		called := false
		err := group.Update(1, members[:1], defaultTxnLimits(), func(*DatabaseBatch) error {
			called = true
			return stop
		})
		if !called || !errors.Is(err, stop) {
			t.Fatalf("exact recycle budget = called %v, err %v", called, err)
		}
		checkpointGroupTestRequireUnchangedOwner(
			t, dir, group, beforeDirectory, beforeStats,
			beforeHeader, beforeCursor, beforeOwner,
		)
	})

	t.Run("recycle-budget-one-short", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 8)
		budget, ok := checkpointGroupMemberRecycleBudget(
			members[0].Table.options.MaxBatchDocuments,
		)
		if !ok {
			t.Fatal("invalid recycle budget")
		}
		checkpointGroupTestRewriteLiveJournalHeader(
			t,
			group,
			members[0].Table,
			func(header *storeio.RecoveryJournalHeader) {
				header.RecycleCount = math.MaxUint64 - budget + 1
			},
		)
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[:1], 1,
		)
	})

	t.Run("checkpoint-due-max-minus-one", func(t *testing.T) {
		dir, members, log, group := newCheckpointGroupTestStore(t, 1)
		checkpointGroupPut(t, group, 1, members[:1], "dirty")
		checkpointGroupTestRewriteLiveJournalHeader(
			t,
			group,
			members[0].Table,
			func(header *storeio.RecoveryJournalHeader) {
				header.RecycleCount = math.MaxUint64 - 1
			},
		)
		checkpointGroupTestRequireRejectedTargetUpdate(
			t, dir, group, log, members[:1], 2,
		)
	})
}

func TestCheckpointGroupTargetTopologyGenerationTerminalAdmission(t *testing.T) {
	// Prove this exact fresh-store workload takes the content-equivalent topology
	// path under the same fixed table profile.
	_, controlMembers, _, control := newCheckpointGroupTestStore(t, 8)
	if err := control.Update(
		1, controlMembers[:1], defaultTxnLimits(), (*DatabaseBatch).terminalTopologyBatch,
	); err != nil {
		t.Fatalf("topology control update: %v", err)
	}
	if splits := controlMembers[0].Table.Stats().PrimaryLeafSplits; splits == 0 {
		t.Fatal("terminal workload control did not require a topology publication")
	}

	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	collection := members[0].Table
	checkpointGroupTestSetVisibleGeneration(
		t, collection, fileLogicalCutGenerationMask-1,
	)
	beforeState := collection.state.Load()
	beforeVisible := collection.visibleState.Load()
	beforeDurable := collection.durableState.Load()
	beforeCut := collection.logicalCut.Load()
	beforeTableStats := collection.Stats()
	beforeCommitterStats := collection.committer.Stats()
	beforePublished := collection.committer.PublishedGeneration()
	beforeDurableGeneration := collection.committer.DurableGeneration()
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := log.marker.Header()
	beforeCursor := log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()
	called := false
	err := group.Update(1, members[:1], defaultTxnLimits(), func(batch *DatabaseBatch) error {
		called = true
		return batch.terminalTopologyBatch()
	})
	if called || !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("terminal topology update = called %v, err %v", called, err)
	}
	checkpointGroupTestRequireUnchangedOwner(
		t, dir, group, beforeDirectory, beforeStats,
		beforeHeader, beforeCursor, beforeOwner,
	)
	if collection.state.Load() != beforeState ||
		collection.visibleState.Load() != beforeVisible ||
		collection.durableState.Load() != beforeDurable ||
		collection.logicalCut.Load() != beforeCut ||
		collection.Stats() != beforeTableStats ||
		collection.committer.Stats() != beforeCommitterStats ||
		collection.committer.PublishedGeneration() != beforePublished ||
		collection.committer.DurableGeneration() != beforeDurableGeneration {
		t.Fatal("terminal topology admission changed root, cut, table, or committer state")
	}
}

func TestCheckpointGroupSeedTargetTerminalAdmissionIsSideEffectFree(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(testing.TB, *CheckpointGroup, *Table)
	}{
		{
			name: "generation",
			mutate: func(t testing.TB, _ *CheckpointGroup, collection *Table) {
				checkpointGroupTestSetVisibleGeneration(
					t, collection, fileLogicalCutGenerationMask-1,
				)
			},
		},
		{
			name: "recycle-count",
			mutate: func(t testing.TB, group *CheckpointGroup, collection *Table) {
				budget, ok := checkpointGroupMemberRecycleBudget(1)
				if !ok {
					t.Fatal("invalid one-entry recycle budget")
				}
				checkpointGroupTestRewriteLiveJournalHeader(
					t,
					group,
					collection,
					func(header *storeio.RecoveryJournalHeader) {
						header.RecycleCount = math.MaxUint64 - budget + 1
					},
				)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, members, log := newCheckpointGroupTestResources(t, "system", "user")
			if _, err := members[1].Table.Put(
				[]byte("row"), []byte(`{"value":"staged"}`),
			); err != nil {
				t.Fatal(err)
			}
			seed := CheckpointGroupSeed{
				Applied: 9, Member: "system", Envelope: []byte(`{"state":"imported"}`),
			}
			seed.Images = checkpointGroupSeedImagesForTest(members, seed.Member)
			group, err := NewSeededCheckpointGroup(
				log, members, seed, CheckpointGroupOptions{CheckpointEvery: 8},
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = group.Close() })
			test.mutate(t, group, members[0].Table)
			beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
			beforeStats := group.Stats()
			beforeHeader := log.marker.Header()
			beforeCursor := log.marker.Cursor()
			group.mu.Lock()
			beforeOwner := group.certificateLocked()
			group.mu.Unlock()
			err = group.Seed(
				seed, members[0], defaultTxnLimits(), []byte("state"),
			)
			if !errors.Is(err, ErrCheckpointGroupSequence) {
				t.Fatalf("terminal Seed = %v", err)
			}
			checkpointGroupTestRequireUnchangedOwner(
				t, dir, group, beforeDirectory, beforeStats,
				beforeHeader, beforeCursor, beforeOwner,
			)
			if _, found, readErr := members[0].Table.AppendRaw(
				nil, []byte("state"),
			); readErr != nil || found {
				t.Fatalf("terminal Seed row = found %v, err %v", found, readErr)
			}
		})
	}
}

func TestCheckpointGroupTargetFinalDCSNCanBeCertifiedAndFolded(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupTestRewriteLiveJournalHeader(
		t,
		group,
		members[0].Table,
		func(header *storeio.RecoveryJournalHeader) {
			header.BaseSequence = math.MaxUint64 - 1
		},
	)

	checkpointGroupPut(t, group, 1, members[:1], "last-dcsn")
	terminal := members[0].Table.journal
	if terminal.NextSequence() != 0 || terminal.Cursor() == 0 {
		t.Fatalf(
			"final-DCSN suffix = next %d cursor %d",
			terminal.NextSequence(), terminal.Cursor(),
		)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint final DCSN: %v", err)
	}
	if terminal.NextSequence() != 0 || terminal.Cursor() != 0 ||
		terminal.Header().BaseSequence != math.MaxUint64 {
		t.Fatalf(
			"folded final DCSN = base %d next %d cursor %d",
			terminal.Header().BaseSequence, terminal.NextSequence(), terminal.Cursor(),
		)
	}
	checkpointGroupTestRequireRejectedTargetUpdate(
		t, dir, group, log, members[:1], 2,
	)

	// Terminal DCSN is participant-local. Another fixed member may still append,
	// and the all-member physical fold can preserve the exhausted member's
	// BaseSequence-Max anchor without inventing a zero record sequence.
	checkpointGroupPut(t, group, 2, members[1:], "other-member")
	if err := group.Checkpoint(); err != nil {
		t.Fatalf("checkpoint beside terminal DCSN: %v", err)
	}
	if terminal.NextSequence() != 0 || terminal.Cursor() != 0 ||
		terminal.Header().BaseSequence != math.MaxUint64 {
		t.Fatalf(
			"later fold changed terminal DCSN = base %d next %d cursor %d",
			terminal.Header().BaseSequence, terminal.NextSequence(), terminal.Cursor(),
		)
	}
}

func TestCheckpointGroupTargetRecycleTerminalCheckpointRefusesBeforeMutation(t *testing.T) {
	dir, members, log, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members[:1], "dirty")
	checkpointGroupTestRewriteLiveJournalHeader(
		t,
		group,
		members[0].Table,
		func(header *storeio.RecoveryJournalHeader) {
			header.RecycleCount = math.MaxUint64
		},
	)
	faults := []*storeio.FaultJournal{
		storeio.NewFaultJournal(members[0].Table.journal),
		storeio.NewFaultJournal(members[1].Table.journal),
	}
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := log.marker.Header()
	beforeCursor := log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()

	err := group.Checkpoint()
	if !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("terminal participant checkpoint = %v", err)
	}
	for i, fault := range faults {
		if fault.Syncs() != 0 {
			t.Fatalf(
				"terminal participant checkpoint synced journal %d: syncs=%d",
				i, fault.Syncs(),
			)
		}
	}
	checkpointGroupTestRequireUnchangedOwner(
		t, dir, group, beforeDirectory, beforeStats, beforeHeader, beforeCursor, beforeOwner,
	)
}

func TestCheckpointGroupTargetRecycleTerminalRecoveryRefusesBeforeMutation(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members[:1], "dirty")
	crashImage := copyCheckpointGroupDirectory(t, dir)
	checkpointGroupTestRewriteJournalHeaderFile(
		t,
		RecoveryJournalPath(filepath.Join(crashImage, "system.vjc")),
		func(header *storeio.RecoveryJournalHeader) {
			header.RecycleCount = math.MaxUint64
		},
	)
	beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)
	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	collections, log, recovered, err := OpenTablesWithCheckpointGroup(
		crashImage,
		TxnLogOptions{},
		requests,
		[]string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if collections != nil || log != nil || recovered != nil ||
		!errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf(
			"terminal participant recovery = tables %v log %v group %v err %v",
			collections, log, recovered, err,
		)
	}
	requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
}

func TestCheckpointGroupRecoveryGenerationBudgetRefusesBeforeMemberReplay(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "certified-dirty")
	fault := errors.New("stop after certified dirty prefix")
	previousFaultHook := checkpointGroupFaultHook
	checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
		if point == checkpointGroupAfterCertificateSync {
			return fault
		}
		return nil
	}
	err := group.Checkpoint()
	checkpointGroupFaultHook = previousFaultHook
	if !errors.Is(err, fault) {
		t.Fatalf("certified dirty-prefix fixture = %v", err)
	}
	crashImage := copyCheckpointGroupDirectory(t, dir)
	beforeDirectory := checkpointGroupDirectoryBytes(t, crashImage)

	previousReplayHook := checkpointGroupBeforeMemberReplayHook
	checkpointGroupBeforeMemberReplayHook = func(collections []*Table) {
		collection := collections[1]
		visible := collection.visibleState.Load()
		exhausted := *visible
		exhausted.root.Generation = fileLogicalCutGenerationMask - 1
		collection.visibleState.Store(&exhausted)
		cut, ok := packFileLogicalCut(fileLogicalCutGenerationMask-1, 0)
		if !ok {
			panic("terminal recovery generation did not fit logical cut")
		}
		collection.writerCut.Store(cut)
		collection.logicalCut.Store(cut)
	}
	t.Cleanup(func() {
		checkpointGroupBeforeMemberReplayHook = previousReplayHook
	})
	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	collections, log, recovered, err := OpenTablesWithCheckpointGroup(
		crashImage,
		TxnLogOptions{},
		requests,
		[]string{"system", "user"},
		CheckpointGroupOptions{CheckpointEvery: 8},
	)
	checkpointGroupBeforeMemberReplayHook = previousReplayHook
	for _, file := range files {
		_ = file.Close()
	}
	if collections != nil || log != nil || recovered != nil ||
		!errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf(
			"terminal generation recovery = tables %v log %v group %v err %v",
			collections, log, recovered, err,
		)
	}
	requireCheckpointGroupDirectoryBytes(t, crashImage, beforeDirectory)
}

func TestCheckpointGroupCleanTerminalTargetRecovery(t *testing.T) {
	for _, test := range []struct {
		name      string
		mutate    func(*storeio.RecoveryJournalHeader)
		cleanNoop bool
	}{
		{
			name: "recycle-count",
			mutate: func(header *storeio.RecoveryJournalHeader) {
				header.RecycleCount = math.MaxUint64
			},
			cleanNoop: true,
		},
		{
			name: "decision-sequence",
			mutate: func(header *storeio.RecoveryJournalHeader) {
				header.BaseSequence = math.MaxUint64
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir, _, _, _ := newCheckpointGroupTestStore(t, 8)
			crashImage := copyCheckpointGroupDirectory(t, dir)
			checkpointGroupTestRewriteJournalHeaderFile(
				t,
				RecoveryJournalPath(filepath.Join(crashImage, "system.vjc")),
				test.mutate,
			)
			collections, log, group := openCheckpointGroupTestCopy(t, crashImage)
			reopenedDir := log.dir
			members := []NamedTable{
				{Name: "system", Table: collections[0]},
				{Name: "user", Table: collections[1]},
			}
			checkpointGroupTestRequireRejectedTargetUpdate(
				t, reopenedDir, group, log, members[:1], 1,
			)
			if test.cleanNoop {
				journalPath := RecoveryJournalPath(collections[0].file.Name())
				beforeJournal, readErr := os.ReadFile(journalPath)
				if readErr != nil {
					t.Fatal(readErr)
				}
				checkpointGroupPut(t, group, 1, members[1:], "other-member")
				if err := group.Checkpoint(); err != nil {
					t.Fatalf("checkpoint beside clean terminal recycle count: %v", err)
				}
				afterJournal, readErr := os.ReadFile(journalPath)
				if readErr != nil || !bytes.Equal(afterJournal, beforeJournal) {
					t.Fatalf("clean terminal journal changed: %v", readErr)
				}
				if got := collections[0].journal.Header().RecycleCount; got != math.MaxUint64 {
					t.Fatalf("clean terminal recycle count = %d", got)
				}
				closeCheckpointGroupTestHandles(t, collections, log, group)
				reopenedTables, reopenedLog, reopenedGroup := openCheckpointGroupTestCopy(
					t, reopenedDir,
				)
				if _, found := collectionDoc(
					t, reopenedTables[1], "other-member",
				); !found {
					t.Fatal("other-member update was not durable after terminal sibling reopen")
				}
				afterReopenJournal, readErr := os.ReadFile(journalPath)
				if readErr != nil || !bytes.Equal(afterReopenJournal, beforeJournal) {
					t.Fatalf("clean terminal journal changed across reopen: %v", readErr)
				}
				closeCheckpointGroupTestHandles(
					t, reopenedTables, reopenedLog, reopenedGroup,
				)
				return
			}
			checkpointGroupPut(t, group, 1, members[1:], "other-member")
			if err := group.Checkpoint(); err != nil {
				t.Fatalf("checkpoint beside recovered terminal DCSN: %v", err)
			}
		})
	}
}

func checkpointGroupTestRequireRejectedTargetUpdate(
	t testing.TB,
	dir string,
	group *CheckpointGroup,
	log *TxnLog,
	members []NamedTable,
	applied uint64,
) {
	t.Helper()
	beforeDirectory := checkpointGroupDirectoryBytes(t, dir)
	beforeStats := group.Stats()
	beforeHeader := log.marker.Header()
	beforeCursor := log.marker.Cursor()
	group.mu.Lock()
	beforeOwner := group.certificateLocked()
	group.mu.Unlock()
	called := false
	err := group.Update(applied, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		called = true
		write, collectionErr := batch.Table(members[0].Name)
		if collectionErr != nil {
			return collectionErr
		}
		return write.Put([]byte("must-not-publish"), []byte(`{"n":1}`))
	})
	if called || !errors.Is(err, ErrCheckpointGroupSequence) {
		t.Fatalf("terminal participant update = called %v, err %v", called, err)
	}
	checkpointGroupTestRequireUnchangedOwner(
		t, dir, group, beforeDirectory, beforeStats, beforeHeader, beforeCursor, beforeOwner,
	)
}

func (batch *DatabaseBatch) terminalTopologyBatch() error {
	write, err := batch.Table("system")
	if err != nil {
		return err
	}
	for i := 0; i < write.collection.options.MaxBatchDocuments; i++ {
		key := fmt.Appendf(nil, "topology-%04d", i)
		value := fmt.Appendf(nil, `{"n":%d,"pad":"`, i)
		value = appendWideJSONSafePattern(value, 1_850, i*37)
		value = append(value, '"', '}')
		if err := write.Put(key, value); err != nil {
			return err
		}
	}
	return nil
}

func checkpointGroupTestSetVisibleGeneration(
	t testing.TB,
	collection *Table,
	generation uint64,
) {
	t.Helper()
	collection.writer.Lock()
	originalVisible := collection.visibleState.Load()
	originalCut := collection.logicalCut.Load()
	if originalVisible == nil {
		collection.writer.Unlock()
		t.Fatal("generation fixture has no visible state")
	}
	exhausted := *originalVisible
	exhausted.root.Generation = generation
	terminalCut, ok := packFileLogicalCut(generation, 0)
	if !ok {
		collection.writer.Unlock()
		t.Fatalf("generation %d did not fit its canonical cut", generation)
	}
	collection.visibleState.Store(&exhausted)
	collection.writerCut.Store(terminalCut)
	collection.logicalCut.Store(terminalCut)
	collection.writer.Unlock()
	t.Cleanup(func() {
		collection.writer.Lock()
		collection.visibleState.Store(originalVisible)
		collection.writerCut.Store(originalCut)
		collection.logicalCut.Store(originalCut)
		collection.writer.Unlock()
	})
}

func checkpointGroupTestRewriteLiveJournalHeader(
	t testing.TB,
	group *CheckpointGroup,
	collection *Table,
	mutate func(*storeio.RecoveryJournalHeader),
) {
	t.Helper()
	group.mu.Lock()
	defer group.mu.Unlock()
	collection.writer.Lock()
	defer collection.writer.Unlock()
	if collection.journal == nil {
		t.Fatal("terminal participant fixture has no journal")
	}
	path := RecoveryJournalPath(collection.file.Name())
	if err := collection.journal.Close(); err != nil {
		t.Fatal(err)
	}
	checkpointGroupTestRewriteJournalHeaderFile(t, path, mutate)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := storeio.OpenRecoveryJournal(file)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	collection.journal = journal
}

func checkpointGroupTestRewriteJournalHeaderFile(
	t testing.TB,
	path string,
	mutate func(*storeio.RecoveryJournalHeader),
) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := storeio.OpenRecoveryJournal(file)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	header := journal.Header()
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	mutate(&header)
	encoded := make([]byte, storeio.RecoveryJournalHeaderSize)
	if _, err := storeio.EncodeRecoveryJournalHeader(encoded, header); err != nil {
		t.Fatal(err)
	}
	file, err = os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for slot := 0; slot < 2; slot++ {
		offset := int64(slot * storeio.RecoveryJournalHeaderSize)
		if n, writeErr := file.WriteAt(encoded, offset); writeErr != nil || n != len(encoded) {
			_ = file.Close()
			t.Fatalf("rewrite journal slot %d = %d,%v", slot, n, writeErr)
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

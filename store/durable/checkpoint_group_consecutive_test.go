package durable

import (
	"errors"
	"strconv"
	"testing"
)

func TestCheckpointGroupUpdateConsecutiveSharesAtomicUpdateContract(t *testing.T) {
	t.Run("single-entry parity", func(t *testing.T) {
		_, ordinaryMembers, _, ordinary := newCheckpointGroupTestStore(t, 8)
		_, batchMembers, _, batch := newCheckpointGroupTestStore(t, 8)
		write := func(members []NamedTable) func(*DatabaseBatch) error {
			return func(database *DatabaseBatch) error {
				for _, member := range members {
					collection, err := database.Table(member.Name)
					if err != nil {
						return err
					}
					if err := collection.Put([]byte("key"), []byte(`{"n":1}`)); err != nil {
						return err
					}
				}
				return nil
			}
		}
		if err := ordinary.Update(
			1, ordinaryMembers, defaultTxnLimits(), write(ordinaryMembers),
		); err != nil {
			t.Fatal(err)
		}
		if err := batch.UpdateConsecutive(
			1, 1, batchMembers, defaultTxnLimits(), write(batchMembers),
		); err != nil {
			t.Fatal(err)
		}
		ordinaryStats, batchStats := ordinary.Stats(), batch.Stats()
		if ordinaryStats != batchStats || ordinaryStats.Updates != 1 ||
			ordinaryStats.TransactionHighWater != 1 || ordinaryStats.LargestUpdateSpan != 1 {
			t.Fatalf("ordinary=%+v consecutive=%+v", ordinaryStats, batchStats)
		}
		for index := range ordinaryMembers {
			left, leftOK := collectionDoc(t, ordinaryMembers[index].Table, "key")
			right, rightOK := collectionDoc(t, batchMembers[index].Table, "key")
			if !leftOK || !rightOK || left != right {
				t.Fatalf("member %d parity = %q/%v %q/%v", index, left, leftOK, right, rightOK)
			}
		}
	})

	t.Run("bounded range is one transaction", func(t *testing.T) {
		_, members, _, group := newCheckpointGroupTestStore(t, 8)
		if err := group.UpdateConsecutive(
			1, 3, members, defaultTxnLimits(), func(database *DatabaseBatch) error {
				for _, member := range members {
					collection, err := database.Table(member.Name)
					if err != nil {
						return err
					}
					if err := collection.Put([]byte("final"), []byte(`{"n":3}`)); err != nil {
						return err
					}
				}
				return nil
			},
		); err != nil {
			t.Fatal(err)
		}
		stats := group.Stats()
		if stats.AppliedIndex != 3 || stats.TransactionHighWater != 1 ||
			stats.Updates != 1 || stats.CheckpointAppliedIndex != 0 ||
			stats.BarrierSyncs != 0 || stats.LargestUpdateSpan != 3 {
			t.Fatalf("batch stats = %+v", stats)
		}
		checkpointGroupPut(t, group, 4, members, "tail")
		if stats = group.Stats(); stats.AppliedIndex != 4 ||
			stats.TransactionHighWater != 2 || stats.Updates != 2 {
			t.Fatalf("tail stats = %+v", stats)
		}
	})

	t.Run("callback failure parity", func(t *testing.T) {
		injected := errors.New("injected callback failure")
		for _, consecutive := range []bool{false, true} {
			name := "update"
			if consecutive {
				name = "consecutive"
			}
			t.Run(name, func(t *testing.T) {
				_, members, _, group := newCheckpointGroupTestStore(t, 8)
				write := func(database *DatabaseBatch) error {
					collection, err := database.Table(members[0].Name)
					if err != nil {
						return err
					}
					if err := collection.Put([]byte("key"), []byte(`{"n":1}`)); err != nil {
						return err
					}
					return injected
				}
				var err error
				if consecutive {
					err = group.UpdateConsecutive(1, 3, members[:1], defaultTxnLimits(), write)
				} else {
					err = group.Update(1, members[:1], defaultTxnLimits(), write)
				}
				if !errors.Is(err, injected) {
					t.Fatalf("callback failure = %v", err)
				}
				if stats := group.Stats(); stats.AppliedIndex != 0 ||
					stats.TransactionHighWater != 0 || stats.Updates != 0 ||
					stats.LargestUpdateSpan != 0 {
					t.Fatalf("callback failure stats = %+v", stats)
				}
				if _, found := collectionDoc(t, members[0].Table, "key"); found {
					t.Fatal("callback failure published a row")
				}
			})
		}
	})
}

func TestCheckpointGroupUpdateConsecutiveRejectsEverySequenceGapBeforeCallback(t *testing.T) {
	tests := []struct {
		name        string
		first, last uint64
	}{
		{name: "zero first", first: 0, last: 1},
		{name: "skipped first", first: 2, last: 2},
		{name: "reversed", first: 1, last: 0},
		{name: "maximum final", first: 1, last: ^uint64(0)},
		{name: "one over span", first: 1, last: MaxCheckpointGroupUpdateEntries + 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 8)
			called := false
			err := group.UpdateConsecutive(
				test.first, test.last, members, defaultTxnLimits(),
				func(*DatabaseBatch) error { called = true; return nil },
			)
			if !errors.Is(err, ErrCheckpointGroupSequence) || called {
				t.Fatalf("range [%d,%d] = %v called=%v", test.first, test.last, err, called)
			}
			if stats := group.Stats(); stats.AppliedIndex != 0 ||
				stats.TransactionHighWater != 0 || stats.Updates != 0 {
				t.Fatalf("rejected stats = %+v", stats)
			}
		})
	}
}

func TestCheckpointGroupUpdateConsecutiveCrashRecoveryIsOldOrComplete(t *testing.T) {
	for _, span := range []uint64{1, 2, MaxCheckpointGroupUpdateEntries} {
		for _, checkpoint := range []bool{false, true} {
			name := "uncertified-span-" + strconv.FormatUint(span, 10)
			if checkpoint {
				name = "certified-span-" + strconv.FormatUint(span, 10)
			}
			t.Run(name, func(t *testing.T) {
				dir, members, _, group := newCheckpointGroupTestStore(t, 8)
				if err := group.UpdateConsecutive(
					1, span, members, defaultTxnLimits(), func(database *DatabaseBatch) error {
						for _, member := range members {
							collection, err := database.Table(member.Name)
							if err != nil {
								return err
							}
							if err := collection.Put([]byte("batch"), []byte(`{"n":5}`)); err != nil {
								return err
							}
						}
						return nil
					},
				); err != nil {
					t.Fatal(err)
				}
				if checkpoint {
					if err := group.Checkpoint(); err != nil {
						t.Fatal(err)
					}
				}
				crashImage := copyCheckpointGroupDirectory(t, dir)
				collections, _, reopened := openCheckpointGroupTestCopy(t, crashImage)
				wantApplied := uint64(0)
				if checkpoint {
					wantApplied = span
				}
				if reopened.AppliedIndex() != wantApplied ||
					reopened.CheckpointAppliedIndex() != wantApplied {
					t.Fatalf("recovered cut = %d/%d want %d",
						reopened.AppliedIndex(), reopened.CheckpointAppliedIndex(), wantApplied)
				}
				wantStoredSpan := uint8(0)
				if checkpoint && span > 1 {
					wantStoredSpan = uint8(span)
				}
				if reopened.maxApplySpan != wantStoredSpan {
					t.Fatalf("recovered max span = %d, want %d",
						reopened.maxApplySpan, wantStoredSpan)
				}
				if wantStoredSpan > 1 {
					if reopened.maxSpanTxn != 1 || reopened.maxSpanFirst != 1 ||
						reopened.maxSpanLast != span {
						t.Fatalf("recovered max-span witness = txn %d [%d,%d]",
							reopened.maxSpanTxn, reopened.maxSpanFirst, reopened.maxSpanLast)
					}
				} else if reopened.maxSpanTxn != 0 || reopened.maxSpanFirst != 0 ||
					reopened.maxSpanLast != 0 {
					t.Fatalf("legacy span recovered a witness = txn %d [%d,%d]",
						reopened.maxSpanTxn, reopened.maxSpanFirst, reopened.maxSpanLast)
				}
				wantLargestSpan := uint64(0)
				if checkpoint {
					wantLargestSpan = span
				}
				if got := reopened.Stats().LargestUpdateSpan; got != wantLargestSpan {
					t.Fatalf("recovered largest span = %d, want %d", got, wantLargestSpan)
				}
				for index, collection := range collections {
					_, found := collectionDoc(t, collection, "batch")
					if found != checkpoint {
						t.Fatalf("member %d found=%v want=%v", index, found, checkpoint)
					}
				}
			})
		}
	}
}

func TestCheckpointGroupUpdateConsecutiveDecisionFailureMatchesUpdate(t *testing.T) {
	for _, consecutive := range []bool{false, true} {
		name := "update"
		if consecutive {
			name = "consecutive"
		}
		t.Run(name, func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 8)
			previous := checkpointGroupFaultHook
			t.Cleanup(func() { checkpointGroupFaultHook = previous })
			checkpointGroupFaultHook = func(point checkpointGroupFaultPoint) error {
				if point == checkpointGroupAfterDecisionAppend {
					return ErrCommitOutcomeUnknown
				}
				return nil
			}
			write := func(database *DatabaseBatch) error {
				collection, err := database.Table(members[0].Name)
				if err != nil {
					return err
				}
				return collection.Put([]byte("uncertain"), []byte(`{"n":1}`))
			}
			var err error
			if consecutive {
				err = group.UpdateConsecutive(1, 3, members[:1], defaultTxnLimits(), write)
			} else {
				err = group.Update(1, members[:1], defaultTxnLimits(), write)
			}
			if !errors.Is(err, ErrCommitOutcomeUnknown) {
				t.Fatalf("fault = %v", err)
			}
			if stats := group.Stats(); stats.AppliedIndex != 0 ||
				stats.TransactionHighWater != 0 || stats.Updates != 0 {
				t.Fatalf("uncertain stats = %+v", stats)
			}
			if _, found := collectionDoc(t, members[0].Table, "uncertain"); found {
				t.Fatal("decision-fault suffix became reader-visible")
			}
			if err := group.Update(1, members[:1], defaultTxnLimits(), write); err == nil {
				t.Fatal("poisoned group accepted another update")
			}
		})
	}
}

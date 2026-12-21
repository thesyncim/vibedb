package durable

import (
	"fmt"
	"math/rand"
	"testing"
)

// TestCheckpointGroupUncertifiedReadsMatchModel interleaves group updates with
// snapshots of the uncertified suffix, current scans, explicit checkpoints and
// crash images, and checks every read lane against a model after each step.
func TestCheckpointGroupUncertifiedReadsMatchModel(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 1<<20)
			random := rand.New(rand.NewSource(seed))
			model := make(map[string]string)
			certified := make(map[string]string)
			applied, certifiedApplied := uint64(0), uint64(0)
			check := func(label string, model map[string]string, collections []*Table) {
				t.Helper()
				for _, collection := range collections {
					for key := 0; key < 48; key++ {
						name := fmt.Sprintf("k-%03d", key)
						got, found := collectionDoc(t, collection, name)
						want, present := model[name]
						if found != present || got != want {
							t.Fatalf("%s: point %s = %.16q,%t want %.16q,%t",
								label, name, got, found, want, present)
						}
					}
					rows := 0
					if _, err := collection.RangeRawCurrentBuffer(nil, func(key, value []byte) error {
						if want, present := model[string(key)]; !present || want != string(value) {
							return fmt.Errorf("current scan %s=%s", key, value)
						}
						rows++
						return nil
					}); err != nil || rows != len(model) {
						t.Fatalf("%s: current scan rows=%d want=%d err=%v",
							label, rows, len(model), err)
					}
				}
			}
			for step := 0; step < 400; step++ {
				switch choice := random.Intn(20); {
				case choice < 12:
					applied++
					count := 1 + random.Intn(6)
					keys := make([]string, count)
					deletes := make([]bool, count)
					values := make([]string, count)
					base := random.Intn(48)
					for index := range keys {
						keys[index] = fmt.Sprintf("k-%03d", (base+index*7)%48)
						_, present := model[keys[index]]
						deletes[index] = index > 0 && present && random.Intn(3) == 0
						values[index] = fmt.Sprintf(`{"n":%d,"p":"%0*d"}`,
							step, 1+random.Intn(300), index)
					}
					err := group.Update(applied, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
						for _, member := range members {
							write, err := batch.Table(member.Name)
							if err != nil {
								return err
							}
							for index, key := range keys {
								if deletes[index] {
									if err := write.Delete([]byte(key)); err != nil {
										return err
									}
									continue
								}
								if err := write.Put([]byte(key), []byte(values[index])); err != nil {
									return err
								}
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("step %d update: %v", step, err)
					}
					for index, key := range keys {
						if deletes[index] {
							delete(model, key)
						} else {
							model[key] = values[index]
						}
					}
				case choice < 17:
					member := members[random.Intn(len(members))].Table
					snapshot, err := member.Snapshot()
					if err != nil {
						t.Fatalf("step %d snapshot: %v", step, err)
					}
					rows := 0
					if err := snapshot.RangeRaw(func(key, value []byte) error {
						if want, present := model[string(key)]; !present || want != string(value) {
							return fmt.Errorf("snapshot %s=%s", key, value)
						}
						rows++
						return nil
					}); err != nil || rows != len(model) {
						t.Fatalf("step %d snapshot rows=%d want=%d err=%v",
							step, rows, len(model), err)
					}
					if err := snapshot.Close(); err != nil {
						t.Fatal(err)
					}
				case choice < 18:
					if err := group.Checkpoint(); err != nil {
						t.Fatalf("step %d checkpoint: %v", step, err)
					}
					certifiedApplied = applied
					clear(certified)
					for key, value := range model {
						certified[key] = value
					}
				default:
					image := copyCheckpointGroupDirectory(t, dir)
					collections, log, reopened := openCheckpointGroupTestCopy(t, image)
					// The group's own durability is its certified cut: an image
					// taken at any point reopens to exactly that cut, whatever
					// uncertified reads folded in memory since.
					if reopened.AppliedIndex() != certifiedApplied {
						t.Fatalf("step %d crash image applied=%d want=%d",
							step, reopened.AppliedIndex(), certifiedApplied)
					}
					check(fmt.Sprintf("step %d crash image", step), certified, collections)
					for _, collection := range collections {
						report, err := Verify(collection.file)
						if err != nil || !report.OK() {
							t.Fatalf("step %d crash image verify: %+v %v", step, report, err)
						}
					}
					closeCheckpointGroupTestHandles(t, collections, log, reopened)
				}
				live := make([]*Table, len(members))
				for index := range members {
					live[index] = members[index].Table
				}
				check(fmt.Sprintf("step %d live", step), model, live)
			}
		})
	}
}

// TestCheckpointGroupReadFoldsShareOneDescriptor pins that uncertified
// reads never reach a checkpoint through the committer. Every in-memory fold
// publishes a device-silent generation; the manual committer merges each one
// into the single descriptor still waiting for a checkpoint, so hundreds of
// folds (far more than the fixed queue's slots) occupy one entry, and the
// group-aware read lanes see every row without a group checkpoint.
func TestCheckpointGroupReadFoldsShareOneDescriptor(t *testing.T) {
	for _, lane := range []string{"coordinated-snapshot", "current-scan"} {
		t.Run(lane, func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 1<<20)
			user := members[1].Table
			const folds = 512
			applied := uint64(0)
			for applied < folds {
				applied++
				checkpointGroupPut(t, group, applied, members, fmt.Sprintf("k-%04d", applied%128))
				snapshot, err := user.Snapshot()
				if err != nil {
					t.Fatalf("fold %d: %v", applied, err)
				}
				if err := snapshot.Close(); err != nil {
					t.Fatal(err)
				}
				if stats := group.Stats(); stats.Checkpoints != 0 || stats.PhysicalCheckpoints != 0 {
					t.Fatalf("fold %d certified the group: %+v", applied, stats)
				}
				if depth := user.Stats().CommitQueueDepth; depth > 1 {
					t.Fatalf("fold %d: %d queued committer descriptors, want the folds merged into one", applied, depth)
				}
			}
			rows := 0
			switch lane {
			case "coordinated-snapshot":
				cut, err := SnapshotTables(members)
				if err != nil {
					t.Fatalf("coordinated snapshot after merged folds: %v", err)
				}
				handle, ok := cut.TableHandle(user)
				if !ok {
					t.Fatal("coordinated snapshot lost the member")
				}
				if err := handle.RangeRaw(func(_, _ []byte) error { rows++; return nil }); err != nil {
					t.Fatal(err)
				}
				if err := cut.Close(); err != nil {
					t.Fatal(err)
				}
			case "current-scan":
				if _, err := user.RangeRawCurrentBuffer(nil, func(_, _ []byte) error { rows++; return nil }); err != nil {
					t.Fatalf("current scan after merged folds: %v", err)
				}
			}
			if want := int(min(applied, 128)); rows != want {
				t.Fatalf("rows=%d want=%d after %d folds", rows, want, applied)
			}
			if err := group.Checkpoint(); err != nil {
				t.Fatalf("checkpoint after %d merged folds: %v", applied, err)
			}
			if stats := group.Stats(); stats.CheckpointAppliedIndex != applied {
				t.Fatalf("checkpoint after merged folds: %+v", stats)
			}
			checkpointGroupPut(t, group, applied+1, members, "after-checkpoint")
			if _, ok := collectionDoc(t, user, "after-checkpoint"); !ok {
				t.Fatal("write after the checkpoint is not visible")
			}
		})
	}
}

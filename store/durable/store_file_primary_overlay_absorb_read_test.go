package durable

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
)

func overlayAbsorbTestUpdate(
	t testing.TB, group *CheckpointGroup, applied uint64,
	members []NamedCollection, keys, values []string,
) {
	t.Helper()
	err := group.Update(applied, members, defaultTxnLimits(), func(batch *DatabaseBatch) error {
		for _, member := range members {
			write, err := batch.Collection(member.Name)
			if err != nil {
				return err
			}
			for index, key := range keys {
				if values[index] == "" {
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
		t.Fatalf("Update(%d): %v", applied, err)
	}
}

// TestPrimaryOverlayAbsorbReadsSeeTheAbsorbingBatch pins the generation a
// batch records when it absorbs the pending overlay into its own leaves. The
// batch rewrites keys that still have pending overlay records; a
// point read at the batch's generation must return the batch's rows, not the
// absorbed records.
func TestPrimaryOverlayAbsorbReadsSeeTheAbsorbingBatch(t *testing.T) {
	_, members, _, group := newCheckpointGroupTestStore(t, 1<<20)
	document := func(version, padding int) string {
		return fmt.Sprintf(`{"n":%d,"p":"%s"}`, version, strings.Repeat("x", padding))
	}
	overlayAbsorbTestUpdate(t, group, 1, members,
		[]string{"k-000", "k-007"},
		[]string{document(1, 40), document(1, 40)})
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	overlayAbsorbTestUpdate(t, group, 2, members,
		[]string{"k-000", "k-007"},
		[]string{document(2, 40), document(2, 140)})
	for _, member := range members {
		if !member.Collection.primaryUnifiedOverlay.hasPending() {
			t.Fatalf("member %q: the small update did not stay in the overlay", member.Name)
		}
	}
	keys := []string{"k-041", "k-000", "k-007", "k-014"}
	values := []string{document(3, 160), document(3, 200), document(3, 220), document(3, 290)}
	overlayAbsorbTestUpdate(t, group, 3, members, keys, values)
	for _, member := range members {
		collection := member.Collection
		if collection.primaryUnifiedOverlay.hasPending() ||
			len(collection.primaryPendingParents) == 0 {
			t.Fatalf("member %q: the batch did not absorb the overlay: overlay=%t parents=%d",
				member.Name, collection.primaryUnifiedOverlay.hasPending(),
				len(collection.primaryPendingParents))
		}
		for index, key := range keys {
			got, found := collectionDoc(t, collection, key)
			if got != values[index] || found != (values[index] != "") {
				t.Fatalf("member %q: %s after the absorbing batch = %.16q,%t want %.16q",
					member.Name, key, got, found, values[index])
			}
			contains, err := collection.ContainsKey([]byte(key))
			if err != nil || contains != (values[index] != "") {
				t.Fatalf("member %q: ContainsKey(%s) = %t,%v", member.Name, key, contains, err)
			}
		}
	}
}

// TestCheckpointGroupPointReadsMatchModel drives random put and delete batches
// with explicit checkpoints through a checkpoint group and compares every
// key's point read on every member with a model after each step.
func TestCheckpointGroupPointReadsMatchModel(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			_, members, _, group := newCheckpointGroupTestStore(t, 8)
			random := rand.New(rand.NewSource(seed))
			model := make(map[string]string)
			applied := uint64(0)
			for step := 0; step < 400; step++ {
				if random.Intn(12) == 0 {
					if err := group.Checkpoint(); err != nil {
						t.Fatalf("step %d checkpoint: %v", step, err)
					}
				} else {
					applied++
					count := 1 + random.Intn(6)
					keys := make([]string, count)
					values := make([]string, count)
					base := random.Intn(48)
					for index := range keys {
						keys[index] = fmt.Sprintf("k-%03d", (base+index*7)%48)
						_, present := model[keys[index]]
						if index > 0 && present && random.Intn(3) == 0 {
							continue
						}
						values[index] = fmt.Sprintf(`{"n":%d,"p":"%s"}`,
							step, strings.Repeat("x", random.Intn(300)))
					}
					overlayAbsorbTestUpdate(t, group, applied, members, keys, values)
					for index, key := range keys {
						if values[index] == "" {
							delete(model, key)
						} else {
							model[key] = values[index]
						}
					}
				}
				for _, member := range members {
					for key := 0; key < 48; key++ {
						name := fmt.Sprintf("k-%03d", key)
						got, found := collectionDoc(t, member.Collection, name)
						want, present := model[name]
						if found != present || got != want {
							t.Fatalf("step %d member %q: %s = %.16q,%t want %.16q,%t",
								step, member.Name, name, got, found, want, present)
						}
					}
				}
			}
		})
	}
}

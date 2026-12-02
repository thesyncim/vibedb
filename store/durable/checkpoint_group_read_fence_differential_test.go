package durable

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// readFenceObservation is everything a reader can see at one cut: the current
// scan, the snapshot scan, prefix scans, and point reads of present and absent
// mixed-width keys.
type readFenceObservation struct {
	current  map[string]string
	snapshot map[string]string
	prefixes map[string][]string
	points   map[string]string
}

func observeReadFence(t *testing.T, f *readFenceGroup, probes []string) readFenceObservation {
	t.Helper()
	obs := readFenceObservation{
		current:  readFenceUserState(t, f.user),
		prefixes: map[string][]string{},
		points:   map[string]string{},
	}
	_, obs.snapshot = readFenceSnapshotState(t, f)
	var cut DatabaseSnapshot
	if err := SnapshotCollectionsInto(&cut, f.members); err != nil {
		t.Fatalf("SnapshotCollectionsInto: %v", err)
	}
	user, _ := cut.CollectionHandle(f.user)
	for _, prefix := range []string{"a", "ab", "h", "gg", "c"} {
		var keys []string
		if err := user.RangePrefixRaw([]byte(prefix), func(key, value []byte) error {
			keys = append(keys, string(key)+"="+string(value))
			return nil
		}); err != nil {
			t.Fatalf("RangePrefixRaw(%q): %v", prefix, err)
		}
		obs.prefixes[prefix] = keys
	}
	_ = cut.Close()
	for _, key := range probes {
		raw, found, err := f.user.AppendRaw(nil, []byte(key))
		if err != nil {
			t.Fatalf("AppendRaw(%q): %v", key, err)
		}
		if found {
			obs.points[key] = string(raw)
		} else {
			obs.points[key] = "<absent>"
		}
	}
	return obs
}

func requireSameObservation(t *testing.T, label string, got, want readFenceObservation) {
	t.Helper()
	if !maps2Equal(got.current, want.current) {
		t.Fatalf("%s: current scan differs (%d vs %d rows)", label, len(got.current), len(want.current))
	}
	if !maps2Equal(got.snapshot, want.snapshot) {
		t.Fatalf("%s: snapshot scan differs (%d vs %d rows)", label, len(got.snapshot), len(want.snapshot))
	}
	for prefix, keys := range want.prefixes {
		if !slices.Equal(got.prefixes[prefix], keys) {
			t.Fatalf("%s: prefix %q scan differs:\n got %v\nwant %v", label, prefix, got.prefixes[prefix], keys)
		}
	}
	if !maps2Equal(got.points, want.points) {
		t.Fatalf("%s: point reads differ", label)
	}
}

// TestCheckpointGroupReadsEqualForcedCheckpoint is the differential proof for
// reads served from undurable current state: under randomized insert,
// overwrite, and delete churn over mixed-width keys (including structural
// deferred lanes), every read before a checkpoint equals the same read after
// a forced group checkpoint, and both equal an independent model.
func TestCheckpointGroupReadsEqualForcedCheckpoint(t *testing.T) {
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			for _, seed := range []int64{1, 2, 3} {
				t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
					r := rand.New(rand.NewSource(seed))
					f := newReadFenceGroup(t, mode.walBacked, 1<<20)
					model := map[string]string{}
					version := 0
					unrooted := false
					for round := range 24 {
						n := 8 + r.Intn(120)
						ops := map[string]string{}
						for range n {
							key := readFenceRandomKey(r)
							if _, exists := model[key]; exists && r.Intn(3) == 0 {
								ops[key] = ""
								continue
							}
							version++
							// Canonical member order, so the stored document
							// equals the model byte-for-byte.
							ops[key] = fmt.Sprintf(`{"pad":"%s","v":%d}`,
								strings.Repeat("x", r.Intn(64)), version)
						}
						f.apply(t, func(ub *WriteBatch) error {
							for key, value := range ops {
								if value == "" {
									if err := ub.Delete([]byte(key)); err != nil {
										return err
									}
									continue
								}
								if err := ub.Put([]byte(key), []byte(value)); err != nil {
									return err
								}
							}
							return nil
						})
						for key, value := range ops {
							if value == "" {
								delete(model, key)
							} else {
								model[key] = value
							}
						}
						f.user.writer.Lock()
						unrooted = unrooted || len(f.user.primaryPendingParents) != 0
						f.user.writer.Unlock()

						probes := make([]string, 0, 32)
						for range 32 {
							probes = append(probes, readFenceRandomKey(r))
						}
						syncs := f.syncs()
						before := observeReadFence(t, f, probes)
						if got := f.syncs() - syncs; got != 0 {
							t.Fatalf("round %d: reads issued %d syncs", round, got)
						}
						if !maps2Equal(before.current, model) {
							t.Fatalf("round %d: current scan differs from model", round)
						}
						for _, key := range probes {
							want, ok := model[key]
							if !ok {
								want = "<absent>"
							}
							if before.points[key] != want {
								t.Fatalf("round %d: point %q = %q, model %q", round, key, before.points[key], want)
							}
						}
						if r.Intn(3) == 0 {
							if err := f.group.Checkpoint(); err != nil {
								t.Fatalf("Checkpoint: %v", err)
							}
							after := observeReadFence(t, f, probes)
							requireSameObservation(t, fmt.Sprintf("round %d", round), after, before)
						}
					}
					if !unrooted {
						t.Fatal("churn never produced an unrooted structural lane")
					}
				})
			}
		})
	}
}

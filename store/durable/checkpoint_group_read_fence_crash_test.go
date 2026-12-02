package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// The crash proofs below drive checkpoint groups through a workload whose
// reads fold deferred primary lanes while the group has a reader-visible
// suffix newer than its durable certificate (journal-backed) or root vector
// (WAL-backed). The folds are device-silent and are not fenced by the group.
// Each proof then crashes the next group checkpoint at every device step and
// at every group fault point, reopens the copied image through the group's
// own recovery, and requires exactly one certified model state: never a
// folded-but-uncertified cut.

// readFenceModel is the expected user content at every applied index.
type readFenceModel map[uint64]map[string]string

type readFenceDevices struct {
	devices map[string]*storeio.FaultDevice
}

func (d *readFenceDevices) factory() func(
	*os.File, storeio.DeviceOptions, storeio.CommitterOptions,
) (*storeio.Committer, error) {
	return func(
		file *os.File, dopts storeio.DeviceOptions, copts storeio.CommitterOptions,
	) (*storeio.Committer, error) {
		return storeio.NewCommitterWithDevice(file, dopts, copts,
			func(f *os.File, o storeio.DeviceOptions) (storeio.Device, error) {
				dev, err := storeio.OpenFaultDevice(f, o)
				if err != nil {
					return nil, err
				}
				d.devices[filepath.Base(f.Name())] = dev
				return dev, nil
			})
	}
}

// readFenceCrashWorkload is deterministic for one seed: an initial certified
// base, then rounds of random churn each followed by snapshot and unrooted
// current-scan reads that fold the deferred lanes.
type readFenceCrashWorkload struct {
	seed   int64
	rounds int
}

type readFenceCrashRun struct {
	f            *readFenceGroup
	model        readFenceModel
	certified    uint64
	foldsBefore  uint64
	foldsAfter   uint64
	unrootedSeen bool
	baseSeen     bool
}

func readFenceUserState(t testing.TB, c *Collection) map[string]string {
	t.Helper()
	state := make(map[string]string)
	if err := c.RangeRawCurrent(func(key, value []byte) error {
		state[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatalf("RangeRawCurrent: %v", err)
	}
	return state
}

func readFenceSnapshotState(t testing.TB, f *readFenceGroup) (uint64, map[string]string) {
	t.Helper()
	var cut DatabaseSnapshot
	if err := SnapshotCollectionsInto(&cut, f.members); err != nil {
		t.Fatalf("SnapshotCollectionsInto: %v", err)
	}
	defer cut.Close()
	sys, _ := cut.CollectionHandle(f.system)
	user, _ := cut.CollectionHandle(f.user)
	raw, found, err := sys.AppendRaw(nil, []byte("state"))
	if err != nil || !found || len(raw) != 8 {
		t.Fatalf("snapshot state row = %x %v %v", raw, found, err)
	}
	state := make(map[string]string)
	if err := user.RangeRaw(func(key, value []byte) error {
		state[string(key)] = string(value)
		return nil
	}); err != nil {
		t.Fatalf("snapshot RangeRaw: %v", err)
	}
	return binary.LittleEndian.Uint64(raw), state
}

func readFenceRandomKey(r *rand.Rand) string {
	// Mixed-width keys: 1..40 bytes from a small alphabet so overwrites and
	// deletes hit existing rows often.
	width := 1 + r.Intn(40)
	if r.Intn(3) == 0 {
		width = 1 + r.Intn(4)
	}
	key := make([]byte, width)
	for i := range key {
		key[i] = "abcdefgh"[r.Intn(8)]
	}
	return string(key)
}

func (w readFenceCrashWorkload) run(
	t *testing.T, walBacked bool, devices *readFenceDevices,
) *readFenceCrashRun {
	t.Helper()
	if devices != nil {
		previous := storeCommitterFactory
		storeCommitterFactory = devices.factory()
		t.Cleanup(func() { storeCommitterFactory = previous })
	}
	run := &readFenceCrashRun{
		f:     newReadFenceGroup(t, walBacked, 1<<20),
		model: readFenceModel{0: {}},
	}
	f := run.f
	r := rand.New(rand.NewSource(w.seed))
	current := map[string]string{}
	version := 0
	applyBatch := func(n int) {
		ops := make([]struct {
			key, value string
		}, 0, n)
		for range n {
			key := readFenceRandomKey(r)
			value := ""
			if _, exists := current[key]; !exists || r.Intn(3) != 0 {
				version++
				value = fmt.Sprintf(`{"v":%d}`, version)
			}
			ops = append(ops, struct{ key, value string }{key, value})
		}
		f.apply(t, func(ub *WriteBatch) error {
			seen := map[string]bool{}
			for _, op := range ops {
				if seen[op.key] {
					continue
				}
				seen[op.key] = true
				if op.value == "" {
					if err := ub.Delete([]byte(op.key)); err != nil {
						return err
					}
					continue
				}
				if err := ub.Put([]byte(op.key), []byte(op.value)); err != nil {
					return err
				}
			}
			return nil
		})
		seen := map[string]bool{}
		for _, op := range ops {
			if seen[op.key] {
				continue
			}
			seen[op.key] = true
			if op.value == "" {
				delete(current, op.key)
			} else {
				current[op.key] = op.value
			}
		}
		snapshot := make(map[string]string, len(current))
		for k, v := range current {
			snapshot[k] = v
		}
		run.model[f.applied] = snapshot
	}
	for range 4 {
		applyBatch(96)
	}
	if err := f.group.Checkpoint(); err != nil {
		t.Fatalf("base Checkpoint: %v", err)
	}
	run.certified = f.applied
	run.foldsBefore = f.user.primaryOverlaySnapshotFolds.Load() +
		f.system.primaryOverlaySnapshotFolds.Load()

	readSyncs := uint64(0)
	read := func() {
		syncsBefore := f.syncs()
		certBefore := f.group.Stats().CheckpointAppliedIndex
		// Current scan first: it folds an unrooted lane under the writer.
		if got := readFenceUserState(t, f.user); !maps2Equal(got, current) {
			t.Fatalf("current scan at applied %d diverged from model", f.applied)
		}
		applied, got := readFenceSnapshotState(t, f)
		if applied != f.applied || !maps2Equal(got, current) {
			t.Fatalf("snapshot at applied %d (state row %d) diverged from model",
				f.applied, applied)
		}
		readSyncs += f.syncs() - syncsBefore
		if after := f.group.Stats().CheckpointAppliedIndex; after != certBefore {
			t.Fatalf("a read advanced the certificate from %d to %d", certBefore, after)
		}
	}
	for range w.rounds {
		applyBatch(48 + r.Intn(48))
		f.user.writer.Lock()
		if len(f.user.primaryPendingParents) != 0 {
			run.unrootedSeen = true
		}
		f.user.writer.Unlock()
		read()
		f.user.writer.Lock()
		if f.user.primaryCheckpointBase != nil &&
			f.user.primaryCheckpointBase.root.Generation >
				f.user.durableState.Load().root.Generation {
			run.baseSeen = true
		}
		f.user.writer.Unlock()
	}
	// Close with overwrite-only rounds: they add no rows, so they leave an
	// uncertified suffix that apply-time structural certification cannot
	// absorb, and the reads after them fold with that suffix visible.
	for round := range 3 {
		keys := make([]string, 0, len(current))
		for k := range current {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		version++
		v := version
		f.apply(t, func(ub *WriteBatch) error {
			for i, k := range keys {
				if i%3 != round {
					continue
				}
				if err := ub.Put([]byte(k), []byte(fmt.Sprintf(`{"v":%d}`, v))); err != nil {
					return err
				}
			}
			return nil
		})
		for i, k := range keys {
			if i%3 == round {
				current[k] = fmt.Sprintf(`{"v":%d}`, v)
			}
		}
		snapshot := make(map[string]string, len(current))
		for k, val := range current {
			snapshot[k] = val
		}
		run.model[f.applied] = snapshot
		read()
	}
	if readSyncs != 0 {
		t.Fatalf("reads issued %d syncs, want 0", readSyncs)
	}
	run.certified = f.group.Stats().CheckpointAppliedIndex
	if run.certified >= f.applied {
		t.Fatalf("no uncertified suffix remains: certified %d, applied %d",
			run.certified, f.applied)
	}
	run.foldsAfter = f.user.primaryOverlaySnapshotFolds.Load() +
		f.system.primaryOverlaySnapshotFolds.Load()
	return run
}

func maps2Equal(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// readFenceRecovered opens a copied image through the group's own recovery
// and returns the recovered applied index and user content.
func readFenceRecovered(
	t *testing.T, dir string, walBacked bool,
) (uint64, map[string]string, error) {
	t.Helper()
	// Recovery runs on the real device; the workload's fault devices stay
	// bound to the crashed image's handles.
	previousFactory := storeCommitterFactory
	storeCommitterFactory = storeio.NewCommitter
	defer func() { storeCommitterFactory = previousFactory }()
	names := []string{"system", "user"}
	requests := make([]TransactionCollectionOpen, len(names))
	files := make([]*os.File, len(names))
	for i, name := range names {
		file, err := os.OpenFile(filepath.Join(dir, name+".vjc"), os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		files[i] = file
		requests[i] = TransactionCollectionOpen{
			File: file, Options: readFenceMemberOptions(walBacked, i == 0),
		}
	}
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	var (
		collections []*Collection
		log         *TxnLog
		group       *CheckpointGroup
		err         error
	)
	if walBacked {
		collections, log, group, err = OpenCollectionsWithWALBackedCheckpointGroup(
			dir, readFenceTxnLogOptions(true), requests, names,
			CheckpointGroupOptions{CheckpointEvery: 1 << 20},
		)
	} else {
		collections, log, group, err = OpenCollectionsWithCheckpointGroup(
			dir, readFenceTxnLogOptions(false), requests, names,
			readFenceGroupOptions(false, 1<<20),
		)
	}
	if err != nil {
		return 0, nil, err
	}
	defer closeCheckpointGroupTestHandles(t, collections, log, group)
	raw, found, err := collections[0].AppendRaw(nil, []byte("state"))
	if err != nil || !found || len(raw) != 8 {
		return 0, nil, fmt.Errorf("recovered state row %x %v: %w", raw, found, err)
	}
	applied := binary.LittleEndian.Uint64(raw)
	if got := group.AppliedIndex(); got != applied {
		return 0, nil, fmt.Errorf("group applied %d, state row %d", got, applied)
	}
	return applied, readFenceUserState(t, collections[1]), nil
}

func requireReadFenceRecovery(
	t *testing.T, label, dir string, walBacked bool,
	model readFenceModel, legal ...uint64,
) uint64 {
	t.Helper()
	applied, state, err := readFenceRecovered(t, dir, walBacked)
	if err != nil {
		t.Fatalf("%s: recovery failed: %v", label, err)
	}
	if !slices.Contains(legal, applied) {
		t.Fatalf("%s: recovered applied %d, legal %v", label, applied, legal)
	}
	if !maps2Equal(state, model[applied]) {
		t.Fatalf("%s: recovered content at applied %d differs from the certified model (%d rows, want %d)",
			label, applied, len(state), len(model[applied]))
	}
	return applied
}

func TestCheckpointGroupReadFoldsUncertifiedSuffixCrashRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("crash-point sweep reruns the workload once per device step")
	}
	workload := readFenceCrashWorkload{seed: 20261202, rounds: 12}
	for _, mode := range readFenceModes() {
		t.Run(mode.name, func(t *testing.T) {
			// Probe pass: crash with the uncertified suffix folded, then count
			// each member's device commits in the next group checkpoint.
			probeDevices := &readFenceDevices{devices: map[string]*storeio.FaultDevice{}}
			probe := workload.run(t, mode.walBacked, probeDevices)
			if probe.foldsAfter == probe.foldsBefore {
				t.Fatal("workload performed no read folds with an uncertified suffix")
			}
			if !probe.unrootedSeen {
				t.Fatal("workload never produced an unrooted structural lane")
			}
			if !probe.baseSeen {
				t.Fatal("workload never left primaryCheckpointBase ahead of durable state")
			}
			image := copyCheckpointGroupDirectory(t, probe.f.dir)
			requireReadFenceRecovery(t, "crash after folds", image, mode.walBacked,
				probe.model, probe.certified)

			final := probe.f.applied
			commitsBefore := map[string]int{}
			for name, dev := range probeDevices.devices {
				commitsBefore[name] = dev.Commits()
			}
			if err := probe.f.group.Checkpoint(); err != nil {
				t.Fatalf("probe Checkpoint: %v", err)
			}
			image = copyCheckpointGroupDirectory(t, probe.f.dir)
			requireReadFenceRecovery(t, "after checkpoint", image, mode.walBacked,
				probe.model, final)
			type target struct {
				member string
				commit int
				pages  int
			}
			var targets []target
			for name, dev := range probeDevices.devices {
				records := dev.Records()
				for ordinal := commitsBefore[name]; ordinal < len(records); ordinal++ {
					targets = append(targets, target{name, ordinal, len(records[ordinal].DataPages)})
				}
			}
			if len(targets) == 0 {
				for name, dev := range probeDevices.devices {
					t.Logf("device %s commits=%d before=%d", name, dev.Commits(), commitsBefore[name])
				}
				t.Fatal("group checkpoint issued no device commits")
			}
			probe.f.close()

			phases := []storeio.FaultPhase{
				storeio.FaultAfterDataWrite, storeio.FaultDropDataThenApply,
				storeio.FaultAfterBarrier, storeio.FaultTornRoot,
				storeio.FaultAfterRootWrite, storeio.FaultAfterFinalSync,
			}
			cases := 0
			for _, tg := range targets {
				for _, phase := range phases {
					if (phase == storeio.FaultAfterDataWrite ||
						phase == storeio.FaultDropDataThenApply) && tg.pages == 0 {
						continue
					}
					name := fmt.Sprintf("%s/commit%d/phase%d", tg.member, tg.commit, phase)
					t.Run(name, func(t *testing.T) {
						devices := &readFenceDevices{devices: map[string]*storeio.FaultDevice{}}
						run := workload.run(t, mode.walBacked, devices)
						devices.devices[tg.member].Program(storeio.FaultPlan{
							Commit: tg.commit, Phase: phase,
						})
						err := run.f.group.Checkpoint()
						if !devices.devices[tg.member].Faulted() {
							t.Fatalf("fault did not fire (checkpoint err %v)", err)
						}
						image := copyCheckpointGroupDirectory(t, run.f.dir)
						run.f.close()
						requireReadFenceRecovery(t, name, image, mode.walBacked,
							run.model, run.certified, final)
					})
					cases++
				}
			}

			// Group-level crash points between the member folds and the
			// certificate / root-vector publication.
			if mode.walBacked {
				for _, member := range []string{"system", "user"} {
					t.Run("after-member-flush/"+member, func(t *testing.T) {
						run := workload.run(t, true, nil)
						var image string
						injected := errors.New("injected crash")
						previous := walBackedCheckpointAfterMemberFlushHook
						walBackedCheckpointAfterMemberFlushHook = func(name string) error {
							if name == member {
								image = copyCheckpointGroupDirectory(t, run.f.dir)
								return injected
							}
							return nil
						}
						defer func() { walBackedCheckpointAfterMemberFlushHook = previous }()
						if err := run.f.group.Checkpoint(); !errors.Is(err, injected) {
							t.Fatalf("Checkpoint = %v, want injected crash", err)
						}
						walBackedCheckpointAfterMemberFlushHook = previous
						run.f.close()
						requireReadFenceRecovery(t, "after-member-flush", image, true,
							run.model, run.certified)
					})
					cases++
				}
			} else {
				points := []checkpointGroupFaultPoint{
					checkpointGroupAfterJournalSync,
					checkpointGroupAfterCertificateWrite,
					checkpointGroupAfterCertificateSync,
					checkpointGroupAfterPhysicalCheckpoint,
				}
				for _, point := range points {
					t.Run(fmt.Sprintf("group-point%d", point), func(t *testing.T) {
						run := workload.run(t, false, nil)
						var image string
						injected := errors.New("injected crash")
						previous := checkpointGroupFaultHook
						fired := false
						checkpointGroupFaultHook = func(at checkpointGroupFaultPoint) error {
							if at == point && !fired {
								fired = true
								image = copyCheckpointGroupDirectory(t, run.f.dir)
								return injected
							}
							return nil
						}
						defer func() { checkpointGroupFaultHook = previous }()
						err := run.f.group.Checkpoint()
						checkpointGroupFaultHook = previous
						if !fired {
							t.Skipf("fault point %d not reached (err %v)", point, err)
						}
						run.f.close()
						requireReadFenceRecovery(t, fmt.Sprintf("group-point%d", point), image,
							false, run.model, run.certified, final)
					})
					cases++
				}
			}
			t.Logf("mode=%s crash cases=%d device-commit targets=%d", mode.name, cases, len(targets))
		})
	}
}


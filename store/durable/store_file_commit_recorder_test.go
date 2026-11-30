package durable

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// deviceCommit is the store file immediately before and immediately after one
// Device.Commit: the data phase, both barriers, and the root write of exactly
// one physical commit, with nothing the store did between commits (tail
// truncation, hole punching) mixed in.
type deviceCommit struct {
	before, after []byte
}

// deviceCommitRecorder captures the file around every Device.Commit of one
// store while armed. A torn-commit sweep built from these pairs covers every
// device commit a workload issued, however many generations a Flush publishes
// and however the async committer groups them, instead of assuming one commit
// between two reads of the file.
type deviceCommitRecorder struct {
	path string

	mu      sync.Mutex
	armed   bool
	commits []deviceCommit
	err     error
}

// recordingDevice is the fault device in pass-through mode, so it keeps the
// portable commit sequence and the cache-frame binding, with the file read
// around each commit.
type recordingDevice struct {
	*storeio.FaultDevice
	recorder *deviceCommitRecorder
}

func (d *recordingDevice) Commit(pages []storeio.Write, root storeio.Write) error {
	r := d.recorder
	r.mu.Lock()
	armed := r.armed
	r.mu.Unlock()
	if !armed {
		return d.FaultDevice.Commit(pages, root)
	}
	before, readErr := os.ReadFile(r.path)
	err := d.FaultDevice.Commit(pages, root)
	if err != nil {
		return err
	}
	after, afterErr := os.ReadFile(r.path)
	r.mu.Lock()
	defer r.mu.Unlock()
	if readErr != nil || afterErr != nil {
		if r.err == nil {
			r.err = fmt.Errorf("read store around device commit: %v / %v", readErr, afterErr)
		}
		return nil
	}
	r.commits = append(r.commits, deviceCommit{before: before, after: after})
	return nil
}

// createRecordedStore creates a store at file whose committer records device
// commits. Only this store's committer records: the factory is restored before
// Create returns, so the stores a sweep opens over torn images do not.
func createRecordedStore(t *testing.T, file *os.File, options Options) (*Collection, *deviceCommitRecorder) {
	t.Helper()
	recorder := &deviceCommitRecorder{path: file.Name()}
	previous := storeCommitterFactory
	storeCommitterFactory = func(
		f *os.File, dopts storeio.DeviceOptions, copts storeio.CommitterOptions,
	) (*storeio.Committer, error) {
		return storeio.NewCommitterWithDevice(f, dopts, copts,
			func(f *os.File, o storeio.DeviceOptions) (storeio.Device, error) {
				device, err := storeio.OpenFaultDevice(f, o)
				if err != nil {
					return nil, err
				}
				return &recordingDevice{FaultDevice: device, recorder: recorder}, nil
			})
	}
	collection, err := Create(file, options)
	storeCommitterFactory = previous
	if err != nil {
		t.Fatal(err)
	}
	return collection, recorder
}

// capture runs fn with recording armed and returns the device commits it
// issued. Every commit fn's mutations published must have reached the device
// before fn returns; capture fails the test when the device commit count the
// committer reports disagrees with what was recorded, or when nothing was.
func (r *deviceCommitRecorder) capture(t *testing.T, collection *Collection, fn func()) []deviceCommit {
	t.Helper()
	startCommits := collection.committer.Stats().DeviceCommits
	r.mu.Lock()
	r.armed, r.commits, r.err = true, nil, nil
	r.mu.Unlock()
	fn()
	if durable, published := collection.DurableGeneration(), collection.Generation(); durable != published {
		t.Fatalf("captured workload left generation %d published but only %d durable", published, durable)
	}
	r.mu.Lock()
	commits, err := r.commits, r.err
	r.armed, r.commits, r.err = false, nil, nil
	r.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(commits) == 0 {
		t.Fatal("captured workload issued no device commit")
	}
	if issued := collection.committer.Stats().DeviceCommits - startCommits; issued != uint64(len(commits)) {
		t.Fatalf("committer reports %d device commits, recorder saw %d", issued, len(commits))
	}
	return commits
}

// tearDeviceCommits sweeps every recorded commit at every write point. It
// returns the number of torn images checked.
func tearDeviceCommits(t *testing.T, options Options, commits []deviceCommit, label string) int {
	t.Helper()
	torn := 0
	for i, commit := range commits {
		torn += tearCommitAtEveryWritePoint(t, options, commit.before, commit.after,
			fmt.Sprintf("%s/device-commit-%d", label, i))
	}
	return torn
}

// committedGenerations returns the generation the device held before a commit
// (the newer of its two roots) and the generation the commit's root names. The
// commit's root is the slot whose bytes it changed.
func committedGenerations(t *testing.T, before, after []byte, pageSize int) (rootOffset int, oldGeneration, newGeneration uint64) {
	t.Helper()
	layout, err := storeio.MutableStoreLayout(uint32(pageSize))
	if err != nil {
		t.Fatal(err)
	}
	slot := func(image []byte, offset uint64) []byte {
		return image[offset : offset+storeio.InlineSuperblockSize]
	}
	previous, _, err := storeio.SelectInlineSuperblock(
		slot(before, layout.RootOffsets[0]), slot(before, layout.RootOffsets[1]))
	if err != nil {
		t.Fatalf("root before commit: %v", err)
	}
	rootOffset = writtenRootOffset(t, before, after, pageSize)
	written, err := storeio.DecodeInlineSuperblock(slot(after, uint64(rootOffset)))
	if err != nil {
		t.Fatalf("root the commit wrote: %v", err)
	}
	if written.Generation <= previous.Generation {
		t.Fatalf("commit wrote root generation %d over newest root %d", written.Generation, previous.Generation)
	}
	return rootOffset, previous.Generation, written.Generation
}

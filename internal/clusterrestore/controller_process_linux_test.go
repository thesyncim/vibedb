//go:build linux

package clusterrestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const restoreProcessChild = "VIBEDB_RESTORE_ACTIVATION_CHILD"

// A stepLedger is an append-only file, outside the measured activation state,
// that records every external activation step a child process takes: each
// installer and catalog call and each publication boundary the controller
// passes. The parent reads it after each child exits. A step is appended
// before it is taken, so a child that crashes still leaves the steps it
// started.
type stepLedger string

func (ledger stepLedger) record(step string) error {
	file, err := os.OpenFile(string(ledger), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteString(step + "\n")
	return errors.Join(writeErr, file.Close())
}

// take returns the steps recorded since the last take and empties the ledger.
func (ledger stepLedger) take() ([]string, error) {
	raw, err := os.ReadFile(string(ledger))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = os.Remove(string(ledger)); err != nil {
		return nil, err
	}
	return strings.Fields(string(raw)), nil
}

type processInstaller struct {
	root   string
	ledger stepLedger
}

func (installer processInstaller) Install(_ context.Context, operation Operation, ordinal uint32,
	artifact io.Reader,
) (RootWitness, error) {
	if err := installer.ledger.record("install-" + strconv.Itoa(int(ordinal))); err != nil {
		return RootWitness{}, err
	}
	payload, err := io.ReadAll(io.LimitReader(artifact, 2))
	if err != nil || len(payload) != 1 || payload[0] != byte(ordinal) {
		return RootWitness{}, ErrActivation
	}
	cut := operation.Certificate.Groups[ordinal]
	witness := RootWitness{ArtifactManifest: cut.ArtifactManifestDigest,
		SanitizedImageDigest: filled32(byte(180 + ordinal)), GenesisProof: filled32(byte(190 + ordinal)),
		SnapshotIndex: cut.SnapshotIndex, SnapshotTerm: cut.SnapshotTerm}
	appendGroupKey(witness.TargetGroup[:], operation.Targets[ordinal].Group)
	for replica := range witness.ReplicaRoots {
		content := []byte(fmt.Sprintf("fresh-root/%x/%d/%d", operation.Digest, ordinal, replica))
		digest := sha256.Sum256(content)
		witness.ReplicaRoots[replica] = digest
		path := filepath.Join(installer.root, fmt.Sprintf("group-%04d-replica-%d", ordinal, replica+1))
		if existing, readErr := os.ReadFile(path); readErr == nil {
			if !bytes.Equal(existing, content) {
				return RootWitness{}, ErrActivation
			}
			continue
		} else if !errors.Is(readErr, os.ErrNotExist) {
			return RootWitness{}, readErr
		}
		file, createErr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if createErr != nil {
			return RootWitness{}, createErr
		}
		_, writeErr := file.Write(content)
		syncErr := file.Sync()
		closeErr := file.Close()
		if writeErr != nil || syncErr != nil || closeErr != nil {
			return RootWitness{}, errors.Join(writeErr, syncErr, closeErr)
		}
	}
	directory, err := os.Open(installer.root)
	if err != nil {
		return RootWitness{}, err
	}
	if syncErr, closeErr := directory.Sync(), directory.Close(); syncErr != nil || closeErr != nil {
		return RootWitness{}, errors.Join(syncErr, closeErr)
	}
	return witness, nil
}

type processCatalog struct {
	path   string
	ledger stepLedger
}

func (catalog processCatalog) Publish(_ context.Context, witness CatalogWitness) error {
	if err := catalog.ledger.record("publish"); err != nil {
		return err
	}
	if existing, err := os.ReadFile(catalog.path); err == nil {
		if bytes.Equal(existing, witness.CatalogDigest[:]) {
			return nil
		}
		return ErrActivation
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.OpenFile(catalog.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(witness.CatalogDigest[:])
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(catalog.path))
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// The publication cuts are the fault points one complete activation passes,
// in order: the operation record, each of the three groups, the catalog
// witness and the serving permit. Cut n crashes the child at the nth.
const restoreActivationCuts = 6

// expectedActivationSteps is the exact step sequence of one child run. A run
// that crashes at cut stop takes the first stop boundaries of a complete
// activation and the work before them. A run that starts after a crash at cut
// resumedAfter (0 for a fresh root) re-verifies the operation record, installs
// only the groups whose boundary the crash did not pass, publishes the
// catalog only if the crash came before its boundary, and then re-verifies
// the catalog and the serving permit, both of which are idempotent.
func expectedActivationSteps(stop, resumedAfter int) []string {
	complete := []string{"operation"}
	installedBefore := min(max(resumedAfter-1, 0), 3)
	for ordinal := installedBefore; ordinal < 3; ordinal++ {
		complete = append(complete, "install-"+strconv.Itoa(ordinal), "group")
	}
	if resumedAfter < 5 {
		complete = append(complete, "publish")
	}
	complete = append(complete, "catalog", "permit")
	if stop == 0 {
		return complete
	}
	boundaries := 0
	for index, step := range complete {
		switch step {
		case "operation", "group", "catalog", "permit":
			boundaries++
		}
		if boundaries == stop {
			return complete[:index+1]
		}
	}
	panic("cut beyond the activation")
}

// TestActivationExternalProcessRecoversEveryPublicationCutWithinBounds crashes
// a real child process at every publication cut, restarts it twice, and
// bounds what recovery costs. The cost is counted, not timed: every external
// step each child takes (artifact installs, catalog publications, and the
// durable publication boundaries it passes) must be exactly the work the
// crash left undone, so recovery never repeats a completed install or
// publication and the replay after a completed activation installs and
// publishes nothing. Peak child RSS and durable bytes are bounded as well.
func TestActivationExternalProcessRecoversEveryPublicationCutWithinBounds(t *testing.T) {
	if child := os.Getenv(restoreProcessChild); child != "" {
		runRestoreActivationChild(t, child)
		return
	}
	if os.Getenv("VIBEDB_RESTORE_ACTIVATION_E2E") != "1" {
		t.Skip("mandatory Linux qualification has a dedicated CI invocation")
	}
	started := time.Now()
	maximumRSS := int64(0)
	maximumStorage := int64(0)
	totalSteps := 0
	for cut := 1; cut <= restoreActivationCuts; cut++ {
		root := filepath.Join(t.TempDir(), "activation")
		groups := root + "-groups"
		ledger := stepLedger(root + "-steps")
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(groups, 0o700); err != nil {
			t.Fatal(err)
		}
		run := func(stop, resumedAfter, wantExit int) {
			command := exec.Command(os.Args[0], "-test.run=^TestActivationExternalProcessRecoversEveryPublicationCutWithinBounds$")
			command.Env = append(os.Environ(),
				restoreProcessChild+"="+root+"|"+groups+"|"+string(ledger)+"|"+strconv.Itoa(stop))
			output, err := command.CombinedOutput()
			exit := 0
			if err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatal(err)
				}
				exit = exitErr.ExitCode()
			}
			if exit != wantExit {
				t.Fatalf("cut=%d stop=%d exit=%d want=%d output=%s", cut, stop, exit, wantExit, output)
			}
			if usage, ok := command.ProcessState.SysUsage().(*syscall.Rusage); ok && int64(usage.Maxrss) > maximumRSS {
				maximumRSS = int64(usage.Maxrss)
			}
			steps, err := ledger.take()
			if err != nil {
				t.Fatal(err)
			}
			if want := expectedActivationSteps(stop, resumedAfter); !slices.Equal(steps, want) {
				t.Fatalf("cut=%d stop=%d resumedAfter=%d steps=%v want=%v", cut, stop, resumedAfter, steps, want)
			}
			totalSteps += len(steps)
		}
		run(cut, 0, 91)
		run(0, cut, 0)
		run(0, restoreActivationCuts, 0)
		bytesUsed := int64(0)
		if err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				bytesUsed += info.Size()
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := filepath.Walk(groups, func(_ string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				bytesUsed += info.Size()
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if bytesUsed > 1<<20 {
			t.Fatalf("cut=%d durable bytes=%d", cut, bytesUsed)
		}
		if bytesUsed > maximumStorage {
			maximumStorage = bytesUsed
		}
	}
	if maximumRSS > 256<<10 {
		t.Fatalf("maximum RSS=%d KiB", maximumRSS)
	}
	t.Logf("restore_activation_evidence cuts=%d steps=%d elapsed_micros=%d max_rss_kib=%d max_storage_bytes=%d",
		restoreActivationCuts, totalSteps, time.Since(started).Microseconds(), maximumRSS, maximumStorage)
}

func runRestoreActivationChild(t *testing.T, encoded string) {
	parts := bytes.Split([]byte(encoded), []byte{'|'})
	if len(parts) != 4 {
		t.Fatal("invalid child input")
	}
	root, groups, ledger := string(parts[0]), string(parts[1]), stepLedger(parts[2])
	stop, err := strconv.Atoi(string(parts[3]))
	if err != nil {
		t.Fatal(err)
	}
	operation := restoreOperationFixture(t, 3)
	source := &testActivationSource{operation: operation}
	boundaries := 0
	options := Options{Root: root, Operation: operation, Installer: processInstaller{root: groups, ledger: ledger},
		Catalog: processCatalog{path: groups + "/catalog-witness", ledger: ledger}}
	options.Fault = func(point FaultPoint) error {
		step := ""
		switch point {
		case FaultAfterOperation:
			step = "operation"
		case FaultAfterGroup:
			step = "group"
		case FaultAfterCatalog:
			step = "catalog"
		case FaultAfterServingPermit:
			step = "permit"
		default:
			return nil
		}
		if err := ledger.record(step); err != nil {
			return err
		}
		boundaries++
		if boundaries == stop {
			os.Exit(91)
		}
		return nil
	}
	permit, err := activateFromSource(t.Context(), options, source)
	if err != nil || permit.Operation != operation.Digest {
		t.Fatalf("permit=%+v err=%v", permit, err)
	}
}

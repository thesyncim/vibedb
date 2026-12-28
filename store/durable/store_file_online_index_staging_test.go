package durable

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

// verifyTableFile runs Verify on a closed table file and fails on any finding,
// including space the root neither reaches, frees nor names.
func verifyTableFile(t *testing.T, path string) VerifyReport {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	report, err := Verify(file)
	if err != nil {
		t.Fatalf("Verify(%s): %v", path, err)
	}
	for _, finding := range report.Findings {
		t.Errorf("Verify(%s): %s at %d: %s", path, finding.Kind, finding.Offset, finding.Detail)
	}
	if t.Failed() {
		t.FailNow()
	}
	return report
}

func stagingTestRow(row int) []byte {
	return fmt.Appendf(nil, `{"id":%d,"s":"s%07d"}`, row, row*7919%10_000_019)
}

func stagingTestValue(row int) string { return fmt.Sprintf(`"s%07d"`, row*7919%10_000_019) }

func putStagingRows(t testing.TB, table *Table, first, n, shift int) {
	for at := first; at < first+n; at += 400 {
		err := table.Update(func(batch *WriteBatch) error {
			for row := at; row < min(at+400, first+n); row++ {
				if err := batch.Put(fmt.Appendf(nil, "k%06d", row), stagingTestRow(row+shift)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func createStagingTestTable(t *testing.T, path string, rows int) (*Table, Options) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	options := Options{
		Durability:        DurabilityBufferedVisible,
		MaxKeyBytes:       256,
		MaxDocumentBytes:  64 << 10,
		MaxBatchDocuments: 512,
		MaxBatchBytes:     1 << 20,
	}
	table, err := Create(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	putStagingRows(t, table, 0, rows, 0)
	return table, options
}

func closeTableFile(t *testing.T, table *Table) {
	t.Helper()
	file := table.file
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
}

func reopenTableFile(t *testing.T, path string, options Options) *Table {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	table, err := Open(file, options)
	if err != nil {
		_ = file.Close()
		t.Fatalf("Open(%s): %v", path, err)
	}
	return table
}

func checkStagingIndex(t *testing.T, table *Table, rows int) {
	t.Helper()
	for _, row := range []int{0, rows / 3, rows - 1} {
		keys := primaryExactTestKeys(t, table, "by_s", primaryExactTestNeedle(t, stagingTestValue(row)))
		if len(keys) != 1 || string(keys[0]) != fmt.Sprintf("k%06d", row) {
			t.Fatalf("by_s row %d = %q", row, keys)
		}
	}
}

func (table *Table) targetIndexPackRefs() []storeio.PageRef {
	table.writer.Lock()
	defer table.writer.Unlock()
	epoch := table.primaryEpoch
	if epoch == nil || len(epoch.exact) == 0 {
		return nil
	}
	var refs []storeio.PageRef
	for _, leaf := range epoch.exact[len(epoch.exact)-1].leaves {
		if len(refs) == 0 || refs[len(refs)-1] != leaf.ref {
			refs = append(refs, leaf.ref)
		}
	}
	return refs
}

func regionHolds(region storeio.FreeExtent, ref storeio.PageRef) bool {
	return ref.Offset >= region.Offset &&
		ref.Offset+uint64(ref.Length) <= region.Offset+region.Length
}

// An online build writes its base's packs off the writer, so the publication
// stages none of them: with no writes during the build every pack of the
// published index lies in the staging region and the region is referenced
// whole. With writes between staging and the close, the re-cut packs are
// staged by the publication and the region packs they replace retire in the
// same commit. Either way the root stops naming the region and every byte of
// the file is accounted for, across reopen and drop.
func TestOnlineIndexStagingPublishesStagedPacks(t *testing.T) {
	for _, writes := range []bool{false, true} {
		t.Run(fmt.Sprintf("writes=%v", writes), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "staged.vjc")
			const rows = 120_000
			table, options := createStagingTestTable(t, path, rows)
			// Shrink the publication's transaction arena below the index's pack
			// count (about sixty packs here): staging every pack inside the
			// publication, as builds used to, cannot fit it.
			const arena = 32
			var region storeio.FreeExtent
			var reserved uint64
			prev := onlineIndexAfterStageHook
			onlineIndexAfterStageHook = func() error {
				region = table.state.Load().root.StagingRegion
				reserved = table.Generation()
				if !writes {
					table.writer.Lock()
					table.options.maxTransactionPages = arena
					table.writer.Unlock()
					return nil
				}
				putStagingRows(t, table, rows/2, rows/8, rows)
				return nil
			}
			setOnlineIndexHooks(t, nil, func(changes, folds, spanning int) {
				t.Logf("close: changes=%d folds=%d spanning=%d", changes, folds, spanning)
			})
			table.writer.Lock()
			full := table.options.maxTransactionPages
			table.writer.Unlock()
			_, err := table.CreateIndex(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}})
			onlineIndexAfterStageHook = prev
			table.writer.Lock()
			table.options.maxTransactionPages = full
			table.writer.Unlock()
			if err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
			if region.Length == 0 {
				t.Fatal("build named no staging region")
			}
			if !writes && table.Generation() != reserved+1 {
				t.Fatalf("build published %d generations after its reservation, want one", table.Generation()-reserved)
			}
			refs := table.targetIndexPackRefs()
			inRegion := 0
			var referenced uint64
			for _, ref := range refs {
				if regionHolds(region, ref) {
					inRegion++
					referenced += uint64(ref.Length)
				}
			}
			t.Logf("packs=%d in region=%d region=%d referenced=%d arena=%d", len(refs), inRegion, region.Length, referenced, arena)
			if !writes && len(refs) <= arena {
				t.Fatalf("index has %d packs, want more than the %d-page transaction arena", len(refs), arena)
			}
			if !writes && (inRegion != len(refs) || referenced != region.Length) {
				t.Fatalf("publication staged %d of %d packs itself; region %d bytes, %d referenced",
					len(refs)-inRegion, len(refs), region.Length, referenced)
			}
			if writes && inRegion == len(refs) {
				t.Fatal("writes during the build re-cut no staged pack")
			}
			if got := table.state.Load().root.StagingRegion; got != (storeio.FreeExtent{}) {
				t.Fatalf("published root still names staging region %+v", got)
			}
			if !writes {
				checkStagingIndex(t, table, rows)
			}
			closeTableFile(t, table)
			verifyTableFile(t, path)

			table = reopenTableFile(t, path, options)
			if !writes {
				checkStagingIndex(t, table, rows)
			}
			if err := table.DropIndexContext(context.Background(), "by_s"); err != nil {
				t.Fatalf("DropIndex: %v", err)
			}
			closeTableFile(t, table)
			verifyTableFile(t, path)
		})
	}
}

// A build abandoned after it wrote its region releases the region in one
// commit: the root stops naming it and the space is free again.
func TestOnlineIndexStagingAbandonReleasesTheRegion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "abandon.vjc")
	const rows = 800
	table, options := createStagingTestTable(t, path, rows)
	refusal := errors.New("abandon after staging")
	var named storeio.FreeExtent
	prev := onlineIndexAfterStageHook
	onlineIndexAfterStageHook = func() error {
		named = table.state.Load().root.StagingRegion
		return refusal
	}
	_, err := table.CreateIndex(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}})
	onlineIndexAfterStageHook = prev
	if !errors.Is(err, refusal) {
		t.Fatalf("CreateIndex = %v, want the hook's refusal", err)
	}
	if named.Length == 0 {
		t.Fatal("build named no staging region")
	}
	if region := table.state.Load().root.StagingRegion; region != (storeio.FreeExtent{}) {
		t.Fatalf("abandoned build left staging region %+v", region)
	}
	if _, err := table.CreateIndex(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}}); err != nil {
		t.Fatalf("CreateIndex after abandon: %v", err)
	}
	checkStagingIndex(t, table, rows)
	closeTableFile(t, table)
	verifyTableFile(t, path)
	table = reopenTableFile(t, path, options)
	checkStagingIndex(t, table, rows)
	closeTableFile(t, table)
}

// A crash after the reservation is durable leaves a root naming a region that
// nothing references. Verify accounts it to the root, and the next open
// releases it in one generation; the build then runs again.
func TestOnlineIndexStagingCrashedRegionIsReleasedAtOpen(t *testing.T) {
	dir, imageDir := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "crash.vjc")
	image := filepath.Join(imageDir, "crash.vjc")
	const rows = 800
	table, options := createStagingTestTable(t, path, rows)
	prev := onlineIndexAfterStageHook
	onlineIndexAfterStageHook = func() error {
		if err := table.Flush(); err != nil {
			return err
		}
		// The image carries the recovery journal the root references.
		copyDirFiles(t, dir, imageDir)
		return nil
	}
	_, err := table.CreateIndex(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}})
	onlineIndexAfterStageHook = prev
	if err != nil {
		t.Fatal(err)
	}
	closeTableFile(t, table)

	report := verifyTableFile(t, image)
	if report.StagingBytes == 0 {
		t.Fatal("crash image root names no staging region")
	}
	crashed := reopenTableFile(t, image, options)
	if got := crashed.Generation(); got != report.Generation+1 {
		t.Fatalf("open published generation %d, want %d", got, report.Generation+1)
	}
	if region := crashed.state.Load().root.StagingRegion; region != (storeio.FreeExtent{}) {
		t.Fatalf("open left staging region %+v", region)
	}
	if _, present := crashed.declaredIndexInfo(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}}); present {
		t.Fatal("crash image has the unpublished index")
	}
	if _, err := crashed.CreateIndex(store.IndexDefinition{Name: "by_s", Paths: []string{"/s"}}); err != nil {
		t.Fatalf("CreateIndex after crash: %v", err)
	}
	checkStagingIndex(t, crashed, rows)
	closeTableFile(t, crashed)
	if report := verifyTableFile(t, image); report.StagingBytes != 0 {
		t.Fatalf("released image still names %d staging bytes", report.StagingBytes)
	}
}

// Crash images of a WAL-backed member build taken after the region was
// written: once before any checkpoint (the reservation is not durable), and
// once after a checkpoint made the reservation durable, with applies on top
// so freed space is reused. Both reopen with every row intact, no index, no
// staging region and every byte accounted for, and the replayed DDL builds.
func TestCheckpointGroupMemberIndexStagingCrashImages(t *testing.T) {
	dir := t.TempDir()
	sys, user, _, group, cleanup := createWALBackedTestGroup(t, dir, 1<<20)
	w := newMemberIndexWorkload(t, sys, user, group)
	const rows = 6_000
	for first := 0; first < rows; first += 400 {
		if err := w.apply(first, 400, func(row int) string { return fmt.Sprintf("g%02d", row%31) }); err != nil {
			t.Fatal(err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	definition := store.IndexDefinition{Name: "by_id", Paths: []string{"/id"}}
	silent, durable := t.TempDir(), t.TempDir()
	prev := onlineIndexAfterStageHook
	onlineIndexAfterStageHook = func() error {
		copyDirFiles(t, dir, silent)
		if err := group.Checkpoint(); err != nil {
			return err
		}
		for round := 0; round < 20; round++ {
			if err := w.apply((round*151)%rows, 64, func(row int) string { return fmt.Sprintf("x%d", row%5) }); err != nil {
				return err
			}
		}
		copyDirFiles(t, dir, durable)
		return nil
	}
	_, err := group.CreateMemberIndex(context.Background(), "user", definition)
	onlineIndexAfterStageHook = prev
	if err != nil {
		t.Fatalf("CreateMemberIndex: %v", err)
	}
	if region := user.state.Load().root.StagingRegion; region != (storeio.FreeExtent{}) {
		t.Fatalf("published member root still names staging region %+v", region)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	cleanup()
	verifyTableFile(t, filepath.Join(dir, "user.vjc"))

	for _, image := range []struct {
		name    string
		dir     string
		staging bool
	}{{"before-checkpoint", silent, false}, {"after-checkpoint", durable, true}} {
		report := verifyTableFile(t, filepath.Join(image.dir, "user.vjc"))
		if (report.StagingBytes != 0) != image.staging {
			t.Fatalf("%s image names %d staging bytes", image.name, report.StagingBytes)
		}
		_, reopened, _, reopenedGroup, cleanupImage := reopenWALBackedTestGroup(t, image.dir, 1<<20)
		if region := reopened.state.Load().root.StagingRegion; region != (storeio.FreeExtent{}) {
			t.Fatalf("%s: open left staging region %+v", image.name, region)
		}
		check := newMemberIndexWorkload(t, nil, reopened, reopenedGroup)
		check.rows = w.rowsAt(reopenedGroup.AppliedIndex())
		count := 0
		if err := reopened.RangeRawCurrent(func(key, value []byte) error { count++; return nil }); err != nil {
			t.Fatal(err)
		}
		if count != len(check.rows) {
			t.Fatalf("%s: %d rows, want %d", image.name, count, len(check.rows))
		}
		if _, present := reopened.declaredIndexInfo(definition); present {
			t.Fatalf("%s image has the unpublished index", image.name)
		}
		if _, err := reopenedGroup.CreateMemberIndex(context.Background(), "user", definition); err != nil {
			t.Fatalf("%s: replayed CreateMemberIndex: %v", image.name, err)
		}
		if err := reopenedGroup.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		cleanupImage()
		verifyTableFile(t, filepath.Join(image.dir, "user.vjc"))
	}
}

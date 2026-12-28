package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func buildJournalDeltaFallbackTable(
	t *testing.T, options Options,
) *Table {
	t.Helper()
	docs := make(map[string][]byte, 320)
	for at := range 320 {
		docs[templateHeavyOverlayKey(at)] = templateHeavyOverlayDoc(at)
	}
	coll := buildIndexedPrimaryFile(
		t, t.TempDir(), "journal-delta-fallback-*", docs, options,
	)
	rootLazyBufferedJournal(t, coll)
	return coll
}

// TestBufferedJournalDeltaResumesAfterSuccessfulBatch protects the batch
// point-of-no-return bookkeeping. A successful batch owns its admitted frames
// after router publication and must clear only the unwind tracker. Otherwise a
// stale tracker permanently makes every later ordinary overlay Flush look like
// a mixed physical cut and silently disables the cheap journal-delta lane.
func TestBufferedJournalDeltaResumesAfterSuccessfulBatch(t *testing.T) {
	const documents = 320
	options := journalDeltaTestOptions()
	coll := buildJournalDeltaFallbackTable(t, options)
	path := coll.file.Name()
	want := primaryStoreContent(t, coll)
	groups := make(map[string]int, documents)
	for at := range documents {
		groups[templateHeavyOverlayKey(at)] = at % 37
	}

	batchGroups := map[int]int{20: 57, 21: 58}
	if err := coll.Update(func(batch *WriteBatch) error {
		for at, group := range batchGroups {
			if err := batch.Put(
				[]byte(templateHeavyOverlayKey(at)),
				journalDeltaGroupDoc(at, group),
			); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("indexed batch: %v", err)
	}
	if len(coll.batchPrimaryAdmitted) != 0 {
		t.Fatalf("successful batch retained %d admitted-frame trackers",
			len(coll.batchPrimaryAdmitted))
	}
	for at, group := range batchGroups {
		key := templateHeavyOverlayKey(at)
		want[key] = journalDeltaCanonical(t, journalDeltaGroupDoc(at, group))
		groups[key] = group
	}
	beforeBatchFlush := coll.Stats()
	batchGeneration := coll.Generation()
	if err := coll.Flush(); err != nil {
		t.Fatalf("batch physical Flush: %v", err)
	}
	afterBatchFlush := coll.Stats()
	if afterBatchFlush.JournalDeltaCheckpoints !=
		beforeBatchFlush.JournalDeltaCheckpoints {
		t.Fatalf("batch Flush incorrectly used delta lane: %d -> %d",
			beforeBatchFlush.JournalDeltaCheckpoints,
			afterBatchFlush.JournalDeltaCheckpoints)
	}
	if coll.committer.DurableGeneration() != batchGeneration {
		t.Fatalf("batch physical generation = %d, want %d",
			coll.committer.DurableGeneration(), batchGeneration)
	}

	const pointAt, pointGroup = 22, 59
	pointKey := templateHeavyOverlayKey(pointAt)
	pointRaw := journalDeltaGroupDoc(pointAt, pointGroup)
	created, err := coll.Put([]byte(pointKey), pointRaw)
	if err != nil || created {
		t.Fatalf("eligible point replacement = %v,%v", created, err)
	}
	want[pointKey] = journalDeltaCanonical(t, pointRaw)
	groups[pointKey] = pointGroup
	if !coll.overlay().hasPending() {
		t.Fatal("eligible point replacement produced no row overlay")
	}
	if !coll.bufferedJournalDeltaStateEligible(batchGeneration) {
		t.Fatal("post-batch point replacement is not delta-state eligible")
	}

	previousPostSync := recoveryJournalDeltaPostSyncHook
	defer func() { recoveryJournalDeltaPostSyncHook = previousPostSync }()
	var crashImage *journalCrashImage
	recoveryJournalDeltaPostSyncHook = func(uint64) {
		image := captureJournalImage(t, path)
		crashImage = &image
	}
	beforeDelta := coll.Stats()
	physicalBeforeDelta := coll.committer.DurableGeneration()
	target := coll.Generation()
	if err := coll.Flush(); err != nil {
		t.Fatalf("post-batch delta Flush: %v", err)
	}
	afterDelta := coll.Stats()
	if afterDelta.JournalDeltaCheckpoints !=
		beforeDelta.JournalDeltaCheckpoints+1 ||
		afterDelta.JournalDeltaRecords != beforeDelta.JournalDeltaRecords+1 ||
		afterDelta.JournalDeltaBytes <= beforeDelta.JournalDeltaBytes {
		t.Fatalf("post-batch delta metrics before=%+v after=%+v",
			beforeDelta, afterDelta)
	}
	if afterDelta.JournalDeltaFullFallbacks !=
		beforeDelta.JournalDeltaFullFallbacks {
		t.Fatalf("post-batch point Flush fell back physically: %d -> %d",
			beforeDelta.JournalDeltaFullFallbacks,
			afterDelta.JournalDeltaFullFallbacks)
	}
	if coll.DurableGeneration() != target ||
		coll.committer.DurableGeneration() != physicalBeforeDelta ||
		physicalBeforeDelta >= target {
		t.Fatalf("logical/physical generation = %d/%d, want %d/%d (< target)",
			coll.DurableGeneration(), coll.committer.DurableGeneration(),
			target, physicalBeforeDelta)
	}
	if !coll.overlay().hasPending() {
		t.Fatal("delta Flush physically folded the eligible point overlay")
	}
	if crashImage == nil {
		t.Fatal("delta Flush did not reach post-sync crash seam")
	}
	assertJournalDeltaImage(
		t, options, *crashImage, want, groups, target,
		"successful-batch-then-delta",
	)
}

// TestBufferedJournalDeltaIneligibleMutationsPhysicallyFold ensures Flush never
// treats a partial overlay as the whole durable cut. Inserts, overflow values,
// and WriteBatch all leave physical staging or a generation gap and therefore
// take the root-fold fallback.
func TestBufferedJournalDeltaIneligibleMutationsPhysicallyFold(t *testing.T) {
	tests := []struct {
		name    string
		options func() Options
		mutate  func(*testing.T, *Table)
	}{
		{
			name:    "growing-insert",
			options: journalDeltaTestOptions,
			mutate: func(t *testing.T, coll *Table) {
				raw := []byte(fmt.Sprintf(
					`{"group":55,"pad":%q}`, strings.Repeat("i", coll.options.InlineValueBytes+128),
				))
				created, err := coll.Put([]byte("fresh-growing-key"), raw)
				if err != nil || !created {
					t.Fatalf("insert = %v,%v", created, err)
				}
			},
		},
		{
			name: "overflow",
			options: func() Options {
				o := journalDeltaTestOptions()
				o.InlineValueBytes = 256
				o.MaxDocumentBytes = 8 << 10
				return o
			},
			mutate: func(t *testing.T, coll *Table) {
				raw := []byte(fmt.Sprintf(
					`{"group":56,"pad":%q}`, strings.Repeat("o", 2048),
				))
				created, err := coll.Put(
					[]byte(templateHeavyOverlayKey(20)), raw,
				)
				if err != nil || created {
					t.Fatalf("overflow update = %v,%v", created, err)
				}
			},
		},
		{
			name: "batch",
			options: func() Options {
				o := journalDeltaTestOptions()
				o.Indexes = nil
				return o
			},
			mutate: func(t *testing.T, coll *Table) {
				if err := coll.Update(func(batch *WriteBatch) error {
					if err := batch.Put(
						[]byte(templateHeavyOverlayKey(20)),
						journalDeltaGroupDoc(20, 57),
					); err != nil {
						return err
					}
					return batch.Delete([]byte(templateHeavyOverlayKey(21)))
				}); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			coll := buildJournalDeltaFallbackTable(t, test.options())
			beforePhysical := coll.committer.DurableGeneration()
			before := coll.Stats()
			test.mutate(t, coll)
			target := coll.Generation()
			if err := coll.Flush(); err != nil {
				t.Fatal(err)
			}
			after := coll.Stats()
			if after.JournalDeltaCheckpoints != before.JournalDeltaCheckpoints {
				t.Fatalf("ineligible mutation used delta checkpoint: before=%d after=%d",
					before.JournalDeltaCheckpoints, after.JournalDeltaCheckpoints)
			}
			if coll.committer.DurableGeneration() != target ||
				coll.DurableGeneration() != target {
				t.Fatalf("physical/logical durable = %d/%d want %d",
					coll.committer.DurableGeneration(), coll.DurableGeneration(), target)
			}
			if coll.overlay().hasPending() {
				t.Fatal("physical fallback left row overlay pending")
			}
			if after.JournalDeltaFullFallbacks == before.JournalDeltaFullFallbacks &&
				coll.committer.DurableGeneration() == beforePhysical {
				t.Fatal("ineligible mutation neither counted nor performed a physical fallback")
			}
		})
	}
}

// TestBufferedJournalDeltaOverlayPressureCarriesUnsynced fills one complete
// effective indexed-overlay window and publishes one more mutation. Pressure
// must append the complete old window without syncing, device-silently fold it,
// and retain the final mutation in the new overlay. Flush appends that one-record
// suffix and fences both batches with exactly one Sync. If one worst-case batch
// consumes the complete bounded journal, Flush must instead take the stronger
// physical drain: after a carried prefix there is mathematically no room to
// retain the required complete future-window reserve.
func TestBufferedJournalDeltaOverlayPressureCarriesUnsynced(t *testing.T) {
	lowerExactWindow(t)
	options := journalPressureOptions()
	getFault, restoreFault := installJournalFaultSeam(t)
	defer restoreFault()
	coll := buildJournalDeltaFallbackTable(t, options)
	defer coll.Close()
	fault := getFault()
	if fault == nil {
		t.Fatal("journal fault seam was not installed")
	}
	key := []byte(templateHeavyOverlayKey(20))
	first := journalDeltaGroupDoc(20, 40)
	second := journalDeltaGroupDoc(20, 41)
	before := coll.committer.DurableGeneration()
	beforeSyncs := fault.Syncs()
	for i := range journalDeltaTestPressureMutations + 1 {
		value := first
		if i&1 != 0 {
			value = second
		}
		if _, err := coll.Put(key, value); err != nil {
			t.Fatalf("pressure Put %d: %v", i, err)
		}
	}
	stats := coll.Stats()
	if stats.PrimaryOverlayFolds == 0 {
		t.Fatal("overlay pressure physical fold was not counted")
	}
	if stats.AutomaticCheckpoints != 0 {
		t.Fatalf("device-silent fold counted %d automatic checkpoints",
			stats.AutomaticCheckpoints)
	}
	target := coll.Generation()
	if got := coll.journalDeltaAppendedGeneration.Load(); got != target-1 {
		t.Fatalf("pressure appended generation = %d, want %d",
			got, target-1)
	}
	if got := coll.journalDeltaGeneration.Load(); got != before {
		t.Fatalf("pressure durable watermark = %d, want %d", got, before)
	}
	if got := fault.Syncs(); got != beforeSyncs {
		t.Fatalf("pressure issued %d journal sync(s), want 0",
			got-beforeSyncs)
	}
	drainReason := coll.bufferedJournalDeltaPhysicalDrainReason(0)
	physicalDrainRequired := drainReason != 0
	stagedGeneration := coll.committer.PublishedGeneration()
	firstCanonical := []byte(journalDeltaCanonical(t, first))
	if got, found, err := coll.AppendRaw(nil, key); err != nil || !found ||
		!bytes.Equal(got, firstCanonical) {
		t.Fatalf("post-pressure read = %q,%v,%v want %q",
			got, found, err, firstCanonical)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	wantPhysical := before
	if physicalDrainRequired {
		wantPhysical = target
		if drainReason == bufferedJournalDeltaDrainResource {
			wantPhysical = stagedGeneration
		}
	}
	if got := coll.committer.DurableGeneration(); got != wantPhysical {
		t.Fatalf("pressure Flush physical durable = %d, want %d", got, wantPhysical)
	}
	if coll.DurableGeneration() != target ||
		coll.journalDeltaAppendedGeneration.Load() != target {
		t.Fatalf("post-pressure Flush durable=%d generation=%d",
			coll.DurableGeneration(), target)
	}
	wantSyncs := 1
	if physicalDrainRequired {
		wantSyncs = 2
	}
	if got := fault.Syncs(); got != beforeSyncs+wantSyncs {
		t.Fatalf("explicit Flush syncs = %d, want %d",
			got-beforeSyncs, wantSyncs)
	}
}

// TestBufferedJournalDeltaStructuralSplitPhysicallyFolds grows one seed tablet
// until a leaf split fires. Structural publication must reach the physical
// committer and cannot be represented as an overlay-only journal checkpoint.
func TestBufferedJournalDeltaStructuralSplitPhysicallyFolds(t *testing.T) {
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Append([]byte("seed"), []byte(`{"v":0}`)); err != nil {
		t.Fatal(err)
	}
	source, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	options := journalDeltaTestOptions()
	options.InlineValueBytes = 2048
	options.MaxDocumentBytes = 2048
	path := filepath.Join(t.TempDir(), "journal-delta-split.vibe")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateFromPrimary(source, file, options); err != nil {
		t.Fatal(err)
	}
	coll, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = coll.Close()
		_ = file.Close()
	}()

	beforeDelta := coll.Stats().JournalDeltaCheckpoints
	for at := 0; at < 48 && coll.Stats().PrimaryLeafSplits == 0; at++ {
		if _, err := coll.Put(
			[]byte(primarySplitCrashKey(at)), primarySplitCrashValue(at),
		); err != nil {
			t.Fatalf("split Put %d: %v", at, err)
		}
	}
	if coll.Stats().PrimaryLeafSplits == 0 {
		t.Fatal("fixture did not trigger a structural split")
	}
	// The split itself is a rooted structural transaction. Its publication must
	// already be physically fenced and the journal rebased before the triggering
	// Put retries against the new topology. That retry is the next logical
	// generation and may legitimately remain as one overlay delta.
	splitGeneration := coll.committer.DurableGeneration()
	target := coll.Generation()
	if splitGeneration == 0 || splitGeneration >= target {
		t.Fatalf(
			"split/rooted and retried generations = %d/%d, want rooted < logical",
			splitGeneration, target,
		)
	}
	if got := coll.journal.BaseGeneration(); got != splitGeneration {
		t.Fatalf("journal base after split = %d, want rooted %d", got, splitGeneration)
	}
	if coll.Stats().JournalDeltaCheckpoints != beforeDelta {
		t.Fatal("structural split itself was acknowledged as an overlay delta")
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := coll.Stats().JournalDeltaCheckpoints; got != beforeDelta+1 {
		t.Fatalf(
			"retried Put delta checkpoints = %d, want %d", got, beforeDelta+1,
		)
	}
	if got := coll.committer.DurableGeneration(); got != splitGeneration {
		t.Fatalf("physical generation after delta Flush = %d, want split %d", got, splitGeneration)
	}
	if got := coll.journalDeltaGeneration.Load(); got != target {
		t.Fatalf("delta durable generation = %d, want retried Put %d", got, target)
	}
}

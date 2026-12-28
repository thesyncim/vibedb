package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	vibejson "github.com/thesyncim/vibejson"
)

func journalDeltaTestOptions() Options {
	o := primaryExactOverlayTestOptions("/group")
	o.CheckpointStrength = CheckpointPowerSafe
	o.RecoveryJournal = false
	o.GroupLimit = 1
	o.CommitCoalesce = 0
	return o
}

func journalPressureOptions() Options {
	o := journalDeltaTestOptions()
	// Reserve room for a complete exact-term window of 4,096 replacements
	// (129 bytes each). At 32 MiB the byte arena folds first at 2,730.
	o.ResidentBytes = 33 << 20
	return o
}

func journalDrainOptions() Options {
	o := journalPressureOptions()
	// One staged generation reaches the physical drain threshold.
	o.QueueSlots = 2
	return o
}

// The journal-delta corpus toggles one exact-indexed scalar. Every replacement
// can consume two exact term records (remove old, add new), so its device-silent
// fold cadence is bounded by both the primary record overlay and the exact term
// record overlay. Keep pressure tests tied to those production constants rather
// than assuming the primary overlay is always the first arena exhausted.
const journalDeltaTestPressureMutations = min(
	primaryUnifiedOverlayRecords,
	exactTestWindow/2,
)

func journalDeltaGroupDoc(at, group int) []byte {
	return fmt.Appendf(nil,
		`{"id":%d,"kind":"document","group":%d,"active":%t,`+
			`"tier":"standard","region":"eu-west-1","name":"row %d"}`,
		at, group, at%3 == 0, at,
	)
}

func journalDeltaCanonical(t testing.TB, raw []byte) string {
	t.Helper()
	got, err := vibejson.AppendCanonicalize(nil, raw)
	if err != nil {
		t.Fatal(err)
	}
	return string(got)
}

// rootLazyBufferedJournal establishes the post-first-checkpoint baseline needed
// by tests of the cheap delta lane itself. The dedicated lifecycle test below
// covers the unpublished first-mutation state; the remaining tests should not
// accidentally include that one-time physical root in their checkpoint counts.
func rootLazyBufferedJournal(t testing.TB, coll *Table) {
	t.Helper()
	if coll.bufferedJournalDeltaLane() {
		return
	}
	if _, err := coll.Put(
		[]byte(templateHeavyOverlayKey(0)), templateHeavyOverlayDoc(0),
	); err != nil {
		t.Fatal(err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if !coll.bufferedJournalDeltaLane() {
		t.Fatal("first physical flush did not root lazy delta journal")
	}
}

func TestBufferedJournalDeltaOverlayFoldTransactionGeometry(t *testing.T) {
	options := journalDeltaTestOptions()
	options.ResidentBytes = 64 << 20
	options.MaxBatchDocuments = 1
	options.MaxDocumentBytes = 1 << 10
	options.BufferCount = 1024
	options.QueueSlots = 1024
	normalized, err := options.normalized()
	if err != nil {
		t.Fatalf("competitive geometry: %v", err)
	}

	const parentLevels = 4
	overlayBuckets := normalized.primaryUnifiedOverlayBuckets
	if overlayBuckets <= 64 || overlayBuckets >= primaryUnifiedOverlayBuckets {
		t.Fatalf("explicit 1024-buffer overlay buckets = %d, want adaptive (64, %d)",
			overlayBuckets, primaryUnifiedOverlayBuckets)
	}
	metadataPages := parentLevels*overlayBuckets + 2 +
		normalized.freeFoldLimit + storeio.FreeLogMaxIndexPages +
		storeio.FreeLogMaxDeltaPages
	corePages := overlayBuckets + metadataPages
	// One exact-index catalog/root plus at least the admitted dirty-leaf
	// allowance must coexist with the complete primary/free-log fold.
	minExactPages := fileStoreExactStagePagesMin +
		len(normalized.indexes) + 1
	if got, want := normalized.maxTransactionPages,
		corePages+minExactPages; got < want {
		t.Fatalf("max transaction pages = %d, want at least overlay %d + exact %d = %d",
			got, corePages, minExactPages, want)
	}
	coreBytes :=
		uint64(overlayBuckets)*
			uint64(normalized.MaxPageSize) +
			uint64(metadataPages)*uint64(normalized.PageSize)
	minBytes := coreBytes +
		uint64(minExactPages)*uint64(normalized.MaxPageSize)
	if got := normalized.maxTransactionBytes; got < minBytes {
		t.Fatalf("max transaction bytes = %d, want at least %d", got, minBytes)
	}
	if normalized.BufferCount != 1024 ||
		normalized.BufferCount <= normalized.maxTransactionPages {
		t.Fatalf("competitive BufferCount=%d cannot hold %d-page overlay fold",
			normalized.BufferCount, normalized.maxTransactionPages)
	}
}

func unindexedBufferedOverlayGeometryOptions() Options {
	return Options{
		ResidentBytes:      64 << 20,
		MaxBatchDocuments:  1,
		MaxDocumentBytes:   1 << 10,
		BufferCount:        8192,
		QueueSlots:         128,
		Durability:         DurabilityBufferedVisible,
		Backend:            BackendPortable,
		CheckpointStrength: CheckpointFilesystem,
	}
}

func TestBufferedJournalDeltaEntryScratchEligibility(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Options)
		want   int
	}{
		{name: "ordinary buffered delta", want: journalDeltaRecords},
		{
			name: "async visible",
			change: func(options *Options) {
				options.Durability = DurabilityAsyncVisible
				options.CheckpointStrength = CheckpointPowerSafe
			},
		},
		{
			name: "per mutation recovery journal",
			change: func(options *Options) {
				options.RecoveryJournal = true
			},
		},
		{
			name: "overlay disabled",
			change: func(options *Options) {
				options.QueueSlots = 1 << 16
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := unindexedBufferedOverlayGeometryOptions()
			if test.change != nil {
				test.change(&options)
			}
			normalized, err := options.normalized()
			if err != nil {
				t.Fatal(err)
			}
			scratch := newBufferedJournalDeltaDescScratch(normalized)
			if len(scratch) != test.want || cap(scratch) != test.want {
				t.Fatalf("journal delta scratch len/cap = %d/%d, want %d/%d",
					len(scratch), cap(scratch), test.want, test.want)
			}
			if test.want == 0 && scratch != nil {
				t.Fatal("ineligible journal delta scratch is non-nil")
			}
		})
	}
}

func TestBufferedJournalDeltaEntryScratchIsLazy(t *testing.T) {
	options := unindexedBufferedOverlayGeometryOptions()
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 128, options,
	)
	defer coll.Close()
	if coll.journalDeltaDescs != nil {
		t.Fatal("read-only open allocated journal delta entry scratch")
	}
	key := []byte(templateHeavyOverlayKey(0))
	value := bytes.Replace(
		templateHeavyOverlayDoc(0), []byte(`"active":true`),
		[]byte(`"active":null`), 1,
	)
	if _, err := coll.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if !coll.journalEnabled() || coll.journalID == ([16]byte{}) {
		t.Fatalf("first valid mutation did not mint lazy journal: enabled=%t id=%x buffered=%t recovery=%t",
			coll.journalEnabled(), coll.journalID, coll.buffered(), coll.options.RecoveryJournal)
	}
	if coll.journalDeltaDescs != nil {
		t.Fatal("overlay publication allocated checkpoint-only journal scratch")
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if coll.journalDeltaDescs != nil {
		t.Fatal("first flush rooted lazy journal but allocated delta scratch")
	}
	if durable := coll.durableState.Load(); durable == nil ||
		durable.root.JournalID != coll.journalID {
		t.Fatalf("first flush did not publish lazy journal: durable=%+v journal=%x",
			durable, coll.journalID)
	}
	if !coll.bufferedJournalDeltaLane() {
		t.Fatal("rooted lazy journal did not enable delta lane")
	}
	value = bytes.Replace(
		templateHeavyOverlayDoc(0), []byte(`"active":true`),
		[]byte(`"active":false`), 1,
	)
	if _, err := coll.Put(key, value); err != nil {
		t.Fatal(err)
	}
	if err := coll.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := len(coll.journalDeltaDescs); got != journalDeltaRecords {
		t.Fatalf(
			"journal delta entry scratch = %d records, want %d",
			got, journalDeltaRecords,
		)
	}
}

func TestPrimaryUnifiedOverlayAdaptiveBucketGeometry(t *testing.T) {
	t.Run("competitive maximum", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		if got := normalized.primaryUnifiedOverlayBuckets; got != primaryUnifiedOverlayBuckets {
			t.Fatalf("overlay buckets = %d, want compile maximum %d",
				got, primaryUnifiedOverlayBuckets)
		}
		if normalized.maxTransactionPages >= normalized.BufferCount {
			t.Fatalf("max transaction pages = %d, BufferCount = %d",
				normalized.maxTransactionPages, normalized.BufferCount)
		}
		if got := fileVisibilitySlots(normalized.QueueSlots) *
			normalized.maxTransactionPages; got > storeio.MaxCommitDescriptors {
			t.Fatalf("committer descriptors = %d, maximum %d",
				got, storeio.MaxCommitDescriptors)
		}
	})

	t.Run("default buffers reach maximum", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		options.BufferCount = 0
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		if got := normalized.primaryUnifiedOverlayBuckets; got != primaryUnifiedOverlayBuckets {
			t.Fatalf("overlay buckets = %d, want compile maximum %d",
				got, primaryUnifiedOverlayBuckets)
		}
		if normalized.BufferCount != 8192 {
			t.Fatalf("default BufferCount = %d, want 8192",
				normalized.BufferCount)
		}
	})

	t.Run("explicit smaller buffers stay admissible", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		options.BufferCount = 1024
		options.QueueSlots = 1024
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		if got := normalized.primaryUnifiedOverlayBuckets; got <= 64 || got >= primaryUnifiedOverlayBuckets {
			t.Fatalf("overlay buckets = %d, want adaptive (64, %d)",
				got, primaryUnifiedOverlayBuckets)
		}
		if normalized.BufferCount != 1024 ||
			normalized.maxTransactionPages >= normalized.BufferCount {
			t.Fatalf("BufferCount=%d cannot retain %d-page fold",
				normalized.BufferCount, normalized.maxTransactionPages)
		}
	})

	t.Run("resident bytes narrow the byte window", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		wide, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		options.ResidentBytes = 16 << 20
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		if got := normalized.primaryUnifiedOverlayBuckets; got != primaryUnifiedOverlayBuckets {
			t.Fatalf("overlay buckets = %d, want descriptor maximum %d",
				got, primaryUnifiedOverlayBuckets)
		}
		if got := normalized.primaryUnifiedOverlayDirtyBytes; got == 0 || got >= wide.primaryUnifiedOverlayDirtyBytes {
			t.Fatalf("16 MiB dirty-byte window = %d, want in (0,%d)",
				got, wide.primaryUnifiedOverlayDirtyBytes)
		}
		residentNeed := normalized.maxTransactionBytes +
			uint64(normalized.primaryUnifiedOverlayBytes) +
			uint64(normalized.MaxPageSize)
		if residentNeed > uint64(normalized.ResidentBytes) {
			t.Fatalf("resident need = %d, budget = %d",
				residentNeed, normalized.ResidentBytes)
		}
	})

	t.Run("small resident budget retains an adaptive arena", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		options.ResidentBytes = 8 << 20
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		preferred := primaryUnifiedOverlayTargetBytes(
			normalized.PageSize,
			normalized.MaxKeyBytes,
			normalized.InlineValueBytes,
		)
		if got := normalized.primaryUnifiedOverlayBytes; got < 64<<10 || got >= preferred {
			t.Fatalf("8 MiB overlay arena = %d, want adaptive [64 KiB,%d)",
				got, preferred)
		}
		if normalized.primaryUnifiedOverlayBuckets == 0 ||
			normalized.primaryUnifiedOverlayDirtyBytes == 0 ||
			normalized.primaryUnifiedOverlayParentBytes == 0 {
			t.Fatalf("adaptive overlay geometry disabled: bytes=%d buckets=%d dirty=%d parent=%d",
				normalized.primaryUnifiedOverlayBytes,
				normalized.primaryUnifiedOverlayBuckets,
				normalized.primaryUnifiedOverlayDirtyBytes,
				normalized.primaryUnifiedOverlayParentBytes)
		}
		residentNeed := normalized.maxTransactionBytes +
			uint64(normalized.primaryUnifiedOverlayBytes) +
			uint64(normalized.MaxPageSize)
		if residentNeed > uint64(normalized.ResidentBytes) {
			t.Fatalf("resident need = %d, budget = %d",
				residentNeed, normalized.ResidentBytes)
		}
	})

	t.Run("indexed tight residency adapts around ordinary transaction", func(t *testing.T) {
		options := journalDeltaTestOptions()
		options.MaxBatchDocuments = 1
		options.BufferCount = 8192
		options.QueueSlots = 128
		adapted := false
		for resident := int64(8 << 20); resident <= 40<<20; resident += 1 << 20 {
			options.ResidentBytes = resident
			normalized, err := options.normalized()
			if err != nil || normalized.primaryUnifiedOverlayBytes == 0 {
				continue
			}
			withoutOverlay := options
			withoutOverlay.QueueSlots = 1 << 16
			ordinary, err := withoutOverlay.normalized()
			if err != nil {
				t.Fatalf("ordinary indexed geometry at %d bytes: %v", resident, err)
			}
			if ordinary.primaryUnifiedOverlayBytes != 0 {
				t.Fatalf("ordinary reference retained %d overlay bytes",
					ordinary.primaryUnifiedOverlayBytes)
			}
			need := ordinary.maxTransactionBytes +
				uint64(normalized.primaryUnifiedOverlayBytes) +
				uint64(normalized.MaxPageSize)
			if need > uint64(resident) {
				t.Fatalf("indexed resident need = %d, budget = %d (ordinary=%d arena=%d slack=%d)",
					need, resident, ordinary.maxTransactionBytes,
					normalized.primaryUnifiedOverlayBytes, normalized.MaxPageSize)
			}
			preferred := primaryUnifiedOverlayTargetBytes(
				normalized.PageSize,
				normalized.MaxKeyBytes,
				normalized.InlineValueBytes,
			)
			if normalized.primaryUnifiedOverlayBytes < preferred {
				adapted = true
			}
		}
		if !adapted {
			t.Fatal("indexed tight-residency sweep never selected an adaptive arena")
		}
	})

	t.Run("disabled overlay has coherent zero geometry", func(t *testing.T) {
		options := unindexedBufferedOverlayGeometryOptions()
		options.QueueSlots = 1 << 16
		normalized, err := options.normalized()
		if err != nil {
			t.Fatal(err)
		}
		if normalized.primaryUnifiedOverlayBytes != 0 ||
			normalized.primaryUnifiedOverlayBuckets != 0 ||
			normalized.primaryUnifiedOverlayDirtyBytes != 0 ||
			normalized.primaryUnifiedOverlayParentBytes != 0 {
			t.Fatalf("disabled overlay geometry = bytes=%d buckets=%d dirty=%d parent=%d, want all zero",
				normalized.primaryUnifiedOverlayBytes,
				normalized.primaryUnifiedOverlayBuckets,
				normalized.primaryUnifiedOverlayDirtyBytes,
				normalized.primaryUnifiedOverlayParentBytes)
		}
	})
}

func TestBufferedJournalDeltaOneFoldDirtyHeadroom(t *testing.T) {
	options := unindexedBufferedOverlayGeometryOptions()
	options.ResidentBytes = 16 << 20
	coll := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 128, options,
	)
	rootLazyBufferedJournal(t, coll)
	available := coll.cache.DirtyCapacityAvailable()
	reserve := coll.options.maxTransactionBytes
	if available < reserve || available >= 2*reserve {
		t.Fatalf("dirty capacity = %d, want in [%d, %d)",
			available, reserve, 2*reserve)
	}
	if coll.bufferedJournalDeltaPhysicalDrainNeeded(0) {
		t.Fatal("one-fold dirty reserve forced an unnecessary physical drain")
	}
}

func TestBufferedJournalDeltaUsesOverlaySizedJournal(t *testing.T) {
	ordinaryOptions := journalDeltaTestOptions()
	ordinary := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 128, ordinaryOptions,
	)
	if err := ordinary.ensureOrdinaryBufferedRecoveryJournalLocked(); err != nil {
		t.Fatal(err)
	}
	ordinaryHeader := ordinary.journal.Header()
	wantDeltaCapacity := recoveryJournalCompactDeltaCapacityBytes
	if got := ordinary.journal.Header().Capacity; got != wantDeltaCapacity {
		t.Fatalf("ordinary delta journal capacity = %d, want %d",
			got, wantDeltaCapacity)
	}
	if got := ordinaryHeader.Capacity -
		recoveryJournalCompactFutureReserveBytes; got != uint64(2)<<20 {
		t.Fatalf("ordinary delta append window = %d, want %d",
			got, uint64(2)<<20)
	}
	if ordinaryHeader.Format != storeio.RecoveryJournalFormat {
		t.Fatalf("ordinary delta journal format = %d, want current",
			ordinaryHeader.Format)
	}

	ackOptions := journalDeltaTestOptions()
	ackOptions.RecoveryJournal = true
	ack := buildTemplateHeavyOverlayTable(
		t, t.TempDir(), 128, ackOptions,
	)
	ackHeader := ack.journal.Header()
	wantAckCapacity := recoveryJournalCapacityBytesFor(
		ack.options.MaxKeyBytes,
		ack.options.InlineValueBytes, ack.options.MaxDocumentBytes, 0,
	)
	if !ackHeader.AdaptiveCapacity || ack.journal.MaxCapacity() != wantAckCapacity {
		t.Fatalf(
			"per-mutation ack journal max capacity = %d (adaptive=%t), want cadence-sized %d",
			ack.journal.MaxCapacity(), ackHeader.AdaptiveCapacity, wantAckCapacity,
		)
	}
	if ackHeader.Format != storeio.RecoveryJournalFormat {
		t.Fatalf("per-mutation journal format = %d, want current",
			ackHeader.Format)
	}
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func cloneIntMap(src map[string]int) map[string]int {
	dst := make(map[string]int, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func journalDeltaImageBeforeSync(
	t testing.TB, storePath string, priorJournal []byte,
) journalCrashImage {
	t.Helper()
	storeBytes, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	return journalCrashImage{
		store:   storeBytes,
		journal: append([]byte(nil), priorJournal...),
	}
}

func assertJournalDeltaImage(
	t *testing.T,
	options Options,
	image journalCrashImage,
	want map[string]string,
	groups map[string]int,
	generation uint64,
	label string,
) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "recovered.vibe")
	if err := os.WriteFile(path, image.store, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".rjournal", image.journal, 0o600); err != nil {
		t.Fatal(err)
	}

	probed := []int{10, 11, 12, 13, 20, 21, 22, 23, 40, 41, 42, 43}
	for attempt := range 2 {
		file, err := os.OpenFile(path, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		coll, err := Open(file, options)
		if err != nil {
			_ = file.Close()
			t.Fatalf("%s reopen %d: %v", label, attempt, err)
		}
		if got := coll.Generation(); got != generation {
			_ = coll.Close()
			_ = file.Close()
			t.Fatalf("%s reopen %d generation = %d, want %d",
				label, attempt, got, generation)
		}
		if got := primaryStoreContent(t, coll); !mapsEqual(got, want) {
			_ = coll.Close()
			_ = file.Close()
			t.Fatalf("%s reopen %d content differs: got %d rows want %d",
				label, attempt, len(got), len(want))
		}
		for _, group := range probed {
			got := primaryExactTestKeys(
				t, coll, "group",
				primaryExactTestNeedle(t, fmt.Sprintf("%d", group)),
			)
			slices.Sort(got)
			expected := oracleGroupKeys(groups, group)
			if !slices.Equal(got, expected) {
				_ = coll.Close()
				_ = file.Close()
				t.Fatalf("%s reopen %d group=%d: got %v want %v",
					label, attempt, group, got, expected)
			}
		}
		if err := coll.Close(); err != nil {
			_ = file.Close()
			t.Fatalf("%s reopen %d close: %v", label, attempt, err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

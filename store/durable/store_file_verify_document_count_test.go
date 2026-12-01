package durable

import (
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// verifyRewriteDocumentCount rewrites the newest inline superblock of a closed
// store with DocumentCount moved by delta, resealed, so the root still
// selects but no longer counts the rows its graph holds.
func verifyRewriteDocumentCount(t *testing.T, file *os.File, delta int64) {
	t.Helper()
	bootstrap, err := storeio.DiscoverMutableInlineBootstrap(file)
	if err != nil {
		t.Fatal(err)
	}
	layout, err := storeio.MutableStoreLayout(bootstrap.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	var slots [2][storeio.InlineSuperblockSize]byte
	for slot := range slots {
		if _, err := file.ReadAt(slots[slot][:], int64(layout.RootOffsets[slot])); err != nil {
			t.Fatal(err)
		}
	}
	root, slot, err := storeio.SelectInlineSuperblock(slots[0][:], slots[1][:])
	if err != nil {
		t.Fatal(err)
	}
	root.State.DocumentCount = uint64(int64(root.State.DocumentCount) + delta)
	encoded, err := storeio.EncodeInlineSuperblock(slots[slot][:], root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(encoded, int64(layout.RootOffsets[slot])); err != nil {
		t.Fatal(err)
	}
}

// TestVerifyDetectsDocumentCountDrift: a root whose DocumentCount disagrees
// with the rows its primary graph holds is the damage a Put counted as new
// over an existing row leaves. Verify reports it without turning the
// exact-index cross-check off, and a full scan refuses the store.
func TestVerifyDetectsDocumentCountDrift(t *testing.T) {
	for _, delta := range []int64{1, -1} {
		file := createVerifyIndexFile(t, func(row int) string {
			return verifyIndexDoc(row, verifyIndexTag(row))
		}, verifyIndexTagIndex, nil, false)
		requireVerifyIndexClean(t, runVerify(t, file), verifyIndexRows)

		verifyRewriteDocumentCount(t, file, delta)
		report := runVerify(t, file)
		findings := verifyIndexFindings(report, "document-count")
		if len(findings) != 1 || len(report.Findings) != 1 {
			t.Fatalf("delta %d: findings %+v, want one document-count finding", delta, report.Findings)
		}
		requireVerifyIndexFinding(t, report, "document-count",
			"holds 2000 rows", "records "+map[int64]string{1: "2001", -1: "1999"}[delta])
		if report.IndexCheck != "checked" || report.Documents != verifyIndexRows {
			t.Fatalf("delta %d: index check %q documents %d", delta, report.IndexCheck, report.Documents)
		}

		collection, err := Open(file, Options{
			Backend: BackendPortable, ResidentBytes: 32 << 20, Indexes: verifyIndexTagIndex,
		})
		if err != nil {
			t.Fatalf("delta %d: open: %v", delta, err)
		}
		scanErr := collection.RangeRawCurrent(func(_, _ []byte) error { return nil })
		if !errors.Is(scanErr, storeio.ErrCommonPrimaryLeafCorrupt) {
			t.Errorf("delta %d: full scan = %v, want a corrupt-leaf refusal", delta, scanErr)
		}
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

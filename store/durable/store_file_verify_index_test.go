package durable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

const verifyIndexRows = 2000

func verifyIndexKey(row int) string { return fmt.Sprintf("k%05d", row) }

func verifyIndexDoc(row int, tag string) string {
	return fmt.Sprintf(`{"row":%d,"tag":%q}`, row, tag)
}

// createVerifyIndexFile bulk-builds an indexed store through CreateFromPrimary.
// exact, when non-nil, is installed as the index-build seam for that one
// build, so the exact index is built by the production builder from a
// perturbed view of the rows while the primary graph holds the real rows.
func createVerifyIndexFile(
	t *testing.T, docs func(row int) string, indexes []store.IndexDefinition,
	exact func(
		[]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement,
	) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement),
	skipUnique bool,
) *os.File {
	t.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for row := range verifyIndexRows {
		if err := builder.Append([]byte(verifyIndexKey(row)), []byte(docs(row))); err != nil {
			t.Fatal(err)
		}
	}
	source, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(
		filepath.Join(t.TempDir(), "verify-index.vibe"),
		os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	primaryBulkTestExactInput, primaryBulkTestSkipUnique = exact, skipUnique
	defer func() {
		primaryBulkTestExactInput, primaryBulkTestSkipUnique = nil, false
	}()
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20, Indexes: indexes,
	}
	if _, err := CreateFromPrimary(source, file, options); err != nil {
		t.Fatal(err)
	}
	return file
}

func verifyIndexTag(row int) string { return fmt.Sprintf("t%02d", row%50) }

var verifyIndexTagIndex = []store.IndexDefinition{
	{Name: "tag", Paths: []string{"/tag"}},
}

// verifyIndexReplace returns an index-build seam that hands the builder a copy
// of the rows with row target's document replaced.
func verifyIndexReplace(target int, doc string) func(
	[]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement,
) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement) {
	return func(
		records []storeio.PrimaryGraphRecord,
		placements []storeio.PrimaryGraphPlacement,
	) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement) {
		perturbed := append([]storeio.PrimaryGraphRecord(nil), records...)
		perturbed[target].Value = doc
		return perturbed, placements
	}
}

func verifyIndexFindings(report VerifyReport, kind string) []VerifyFinding {
	var out []VerifyFinding
	for _, finding := range report.Findings {
		if finding.Kind == kind {
			out = append(out, finding)
		}
	}
	return out
}

func requireVerifyIndexFinding(
	t *testing.T, report VerifyReport, kind string, needles ...string,
) {
	t.Helper()
	for _, finding := range verifyIndexFindings(report, kind) {
		matched := true
		for _, needle := range needles {
			if !strings.Contains(finding.Detail, needle) {
				matched = false
				break
			}
		}
		if matched {
			return
		}
	}
	t.Fatalf("no %s finding naming %q: %+v", kind, needles, report.Findings)
}

func runVerify(t *testing.T, file *os.File) VerifyReport {
	t.Helper()
	report, err := Verify(file)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func requireVerifyIndexClean(t *testing.T, report VerifyReport, wantTerms int64) {
	t.Helper()
	if !report.OK() {
		t.Fatalf("clean indexed store reported findings: %+v", report.Findings)
	}
	if report.IndexCheck != "checked" {
		t.Fatalf("index cross-check did not run: %q", report.IndexCheck)
	}
	if report.IndexRowTerms != report.IndexPostings ||
		wantTerms >= 0 && report.IndexRowTerms != wantTerms {
		t.Fatalf("row terms=%d postings=%d want=%d",
			report.IndexRowTerms, report.IndexPostings, wantTerms)
	}
}

func TestVerifyIndexPostingsClean(t *testing.T) {
	file := createVerifyIndexFile(t, func(row int) string {
		return verifyIndexDoc(row, verifyIndexTag(row))
	}, verifyIndexTagIndex, nil, false)
	requireVerifyIndexClean(t, runVerify(t, file), verifyIndexRows)
}

// TestVerifyIndexPostingMissing: the index omits row 777's posting.
func TestVerifyIndexPostingMissing(t *testing.T) {
	const target = 777
	file := createVerifyIndexFile(t, func(row int) string {
		return verifyIndexDoc(row, verifyIndexTag(row))
	}, verifyIndexTagIndex,
		verifyIndexReplace(target, fmt.Sprintf(`{"row":%d}`, target)), false)
	report := runVerify(t, file)
	requireVerifyIndexFinding(t, report, "index-posting-missing",
		verifyIndexKey(target), verifyIndexTag(target), "(tag)")
	if got := len(report.Findings); got != 1 {
		t.Fatalf("want exactly the missing posting, got %+v", report.Findings)
	}
}

// TestVerifyIndexPostingStaleLiveSlot: row 777's posting carries a term the
// row does not have, on the row's own (live) slot.
func TestVerifyIndexPostingStaleLiveSlot(t *testing.T) {
	const target = 777
	file := createVerifyIndexFile(t, func(row int) string {
		return verifyIndexDoc(row, verifyIndexTag(row))
	}, verifyIndexTagIndex,
		verifyIndexReplace(target, verifyIndexDoc(target, "stale-term")), false)
	report := runVerify(t, file)
	requireVerifyIndexFinding(t, report, "index-posting-stale",
		verifyIndexKey(target), "stale-term", verifyIndexTag(target))
	requireVerifyIndexFinding(t, report, "index-posting-missing",
		verifyIndexKey(target), verifyIndexTag(target))
	if len(verifyIndexFindings(report, "index-posting-dead-slot")) != 0 {
		t.Fatalf("a live-slot stale posting reported as dead: %+v", report.Findings)
	}
	// Open admits a live-slot stale posting: only the offline check sees it.
	file2, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file2.Close()
	if collection, err := Open(file2, Options{Backend: BackendPortable}); err != nil {
		t.Fatalf("open: %v", err)
	} else {
		_ = collection.Close()
	}
}

// TestVerifyIndexPostingDeadSlot: the index carries a posting on a slot of an
// existing bucket that holds no row, the shape that makes Open fail.
func TestVerifyIndexPostingDeadSlot(t *testing.T) {
	var ghostBucket storeio.BucketID
	var ghostSlot uint8
	file := createVerifyIndexFile(t, func(row int) string {
		return verifyIndexDoc(row, verifyIndexTag(row))
	}, verifyIndexTagIndex, func(
		records []storeio.PrimaryGraphRecord,
		placements []storeio.PrimaryGraphPlacement,
	) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement) {
		used := make(map[storeio.BucketID]*[4]uint64)
		for _, placement := range placements {
			mask := used[placement.Bucket]
			if mask == nil {
				mask = new([4]uint64)
				used[placement.Bucket] = mask
			}
			mask[placement.Slot>>6] |= uint64(1) << (placement.Slot & 63)
		}
		found := false
		for _, placement := range placements {
			mask := used[placement.Bucket]
			for slot := 255; slot >= 0; slot-- {
				if mask[slot>>6]&(uint64(1)<<(slot&63)) == 0 {
					ghostBucket, ghostSlot, found = placement.Bucket, uint8(slot), true
					break
				}
			}
			if found {
				break
			}
		}
		if !found {
			t.Fatal("every bucket is full")
		}
		return append(append([]storeio.PrimaryGraphRecord(nil), records...),
				storeio.PrimaryGraphRecord{Key: "ghost", Value: verifyIndexDoc(-1, "ghost-term")}),
			append(append([]storeio.PrimaryGraphPlacement(nil), placements...),
				storeio.PrimaryGraphPlacement{Bucket: ghostBucket, Slot: ghostSlot})
	}, false)
	report := runVerify(t, file)
	requireVerifyIndexFinding(t, report, "index-posting-dead-slot",
		"ghost-term", fmt.Sprintf("bucket %d slot %d", ghostBucket, ghostSlot))
	if got := len(report.Findings); got != 1 {
		t.Fatalf("want exactly the dead-slot posting, got %+v", report.Findings)
	}
	file2, err := os.OpenFile(file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file2.Close()
	collection, err := Open(file2, Options{Backend: BackendPortable})
	if err != nil {
		if !errors.Is(err, storeio.ErrPrimaryExactIndexCorrupt) &&
			!errors.Is(err, storeio.ErrIndexTermLeafCorrupt) {
			t.Logf("open failed with %v", err)
		}
		return
	}
	defer collection.Close()
	// Open validates ExactIndexRoot + catalog eagerly and hydrates leaves
	// lazily on the first exact-index probe; hydration must fail closed on the
	// dead-slot posting without admitting it.
	snap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	if _, probeErr := snap.AppendIndexMasks(
		nil, "tag", primaryExactTestNeedle(t, `"ghost-term"`),
	); probeErr == nil {
		t.Fatal("exact probe admitted a dead-slot posting")
	} else if !errors.Is(probeErr, storeio.ErrPrimaryExactIndexCorrupt) &&
		!errors.Is(probeErr, storeio.ErrIndexTermLeafCorrupt) {
		t.Fatalf("unexpected probe error: %v", probeErr)
	}
}

// TestVerifyIndexPostingFindingsCapped destroys the index (every row a
// different term) and expects a bounded report whose listed and unlisted
// per-posting findings add up to the exact damage: each row's posting is
// stale and each row's own term is missing. One bucket per naming pass
// proves the total does not depend on how many buckets one pass names.
func TestVerifyIndexPostingFindingsCapped(t *testing.T) {
	file := createVerifyIndexFile(t, func(row int) string {
		return verifyIndexDoc(row, verifyIndexTag(row))
	}, verifyIndexTagIndex, func(
		records []storeio.PrimaryGraphRecord,
		placements []storeio.PrimaryGraphPlacement,
	) ([]storeio.PrimaryGraphRecord, []storeio.PrimaryGraphPlacement) {
		perturbed := append([]storeio.PrimaryGraphRecord(nil), records...)
		for row := range perturbed {
			perturbed[row].Value = verifyIndexDoc(row, "x")
		}
		return perturbed, placements
	}, false)
	defer func(buckets int) { verifyIndexDivergentBuckets = buckets }(verifyIndexDivergentBuckets)
	for _, buckets := range []int{verifyIndexDivergentBuckets, 1} {
		verifyIndexDivergentBuckets = buckets
		report := runVerify(t, file)
		if len(report.Findings) > verifyIndexPostingFindings+1 {
			t.Fatalf("buckets per pass %d: unbounded report: %d findings", buckets, len(report.Findings))
		}
		if len(verifyIndexFindings(report, "index-findings-truncated")) != 1 {
			t.Fatalf("buckets per pass %d: no truncation finding: %+v", buckets, report.Findings)
		}
		stale := len(verifyIndexFindings(report, "index-posting-stale"))
		missing := len(verifyIndexFindings(report, "index-posting-missing"))
		if stale+missing != verifyIndexPostingFindings ||
			stale+missing+report.UnlistedFindings != 2*verifyIndexRows {
			t.Fatalf("buckets per pass %d: listed stale=%d missing=%d unlisted=%d, want %d in all",
				buckets, stale, missing, report.UnlistedFindings, 2*verifyIndexRows)
		}
	}
}

var verifyIndexUnique = []store.IndexDefinition{
	{Name: "tag", Paths: []string{"/tag"}},
	{Name: "u", Paths: []string{"/u"}, Unique: true},
}

func verifyIndexUniqueDoc(row int, u string) string {
	return fmt.Sprintf(`{"row":%d,"tag":%q,"u":%s}`, row, verifyIndexTag(row), u)
}

func verifyIndexUniqueValue(row int) string {
	switch row {
	case 100, 1500:
		return `"dup"`
	case 200, 300:
		return `null` // NULL never conflicts
	}
	return fmt.Sprintf(`"u%05d"`, row)
}

func TestVerifyIndexUniqueClean(t *testing.T) {
	file := createVerifyIndexFile(t, func(row int) string {
		if row == 1500 {
			return verifyIndexUniqueDoc(row, `"u-other"`)
		}
		return verifyIndexUniqueDoc(row, verifyIndexUniqueValue(row))
	}, verifyIndexUnique, nil, false)
	requireVerifyIndexClean(t, runVerify(t, file), 2*verifyIndexRows)
}

// TestVerifyIndexUniqueDuplicate: two live rows carry one unique term. With a
// complete index the duplicate shows as adjacent postings; with one posting
// missing (the shape that lets a duplicate through) it is found from the
// missing row's term.
func TestVerifyIndexUniqueDuplicate(t *testing.T) {
	docs := func(row int) string {
		return verifyIndexUniqueDoc(row, verifyIndexUniqueValue(row))
	}
	t.Run("both-postings", func(t *testing.T) {
		file := createVerifyIndexFile(t, docs, verifyIndexUnique, nil, true)
		report := runVerify(t, file)
		requireVerifyIndexFinding(t, report, "index-unique-duplicate",
			verifyIndexKey(100), verifyIndexKey(1500), "(u)")
		if got := len(report.Findings); got != 1 {
			t.Fatalf("want exactly the duplicate, got %+v", report.Findings)
		}
	})
	t.Run("missing-posting", func(t *testing.T) {
		file := createVerifyIndexFile(t, docs, verifyIndexUnique,
			verifyIndexReplace(1500, fmt.Sprintf(`{"row":1500,"tag":%q}`,
				verifyIndexTag(1500))), true)
		report := runVerify(t, file)
		requireVerifyIndexFinding(t, report, "index-posting-missing",
			verifyIndexKey(1500), "(u)")
		requireVerifyIndexFinding(t, report, "index-unique-duplicate",
			verifyIndexKey(100), verifyIndexKey(1500))
	})
}

// TestVerifyIndexLiveStoreShapes covers stores written through Put: several
// physical indexes (one compound, one unique), overflow-valued rows, deletes,
// and an empty indexed table.
func TestVerifyIndexLiveStoreShapes(t *testing.T) {
	options := Options{
		Backend: BackendPortable, ResidentBytes: 32 << 20,
		InlineValueBytes: 256, MaxDocumentBytes: 8192,
		Indexes: []store.IndexDefinition{
			{Name: "tag", Paths: []string{"/tag"}},
			{Name: "tag_row", Paths: []string{"/tag", "/row"}},
			{Name: "id", Paths: []string{"/id"}, Unique: true},
		},
	}
	open := func(t *testing.T) (*os.File, *Table) {
		file, err := os.OpenFile(
			filepath.Join(t.TempDir(), "verify-index-live.vibe"),
			os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600,
		)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		collection, err := Create(file, options)
		if err != nil {
			t.Fatal(err)
		}
		return file, collection
	}
	t.Run("empty", func(t *testing.T) {
		file, collection := open(t)
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
		requireVerifyIndexClean(t, runVerify(t, file), 0)
	})
	// Batches replace index pages in RAM between checkpoints.
	for name, put := range map[string]func(c *Table, key, doc []byte) error{
		"rows": func(c *Table, key, doc []byte) error {
			_, err := c.Put(key, doc)
			return err
		},
		"batches": func(c *Table, key, doc []byte) error {
			return c.Update(func(batch *WriteBatch) error { return batch.Put(key, doc) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			file, collection := open(t)
			pad := strings.Repeat("p", 1500)
			live := 0
			for row := range 1200 {
				doc := fmt.Sprintf(`{"id":%d,"row":%d,"tag":%q}`, row, row, verifyIndexTag(row))
				if row%7 == 0 {
					doc = fmt.Sprintf(`{"id":%d,"pad":%q,"row":%d,"tag":%q}`,
						row, pad, row, verifyIndexTag(row))
				}
				if err := put(collection, []byte(verifyIndexKey(row)), []byte(doc)); err != nil {
					t.Fatalf("put %d: %v", row, err)
				}
				live++
			}
			for row := 0; row < 1200; row += 11 {
				if _, err := collection.Delete([]byte(verifyIndexKey(row))); err != nil {
					t.Fatal(err)
				}
				live--
			}
			if err := collection.Close(); err != nil {
				t.Fatal(err)
			}
			if len(verifyScanFile(t, file, storeio.PageOverflow)) == 0 {
				t.Fatal("corpus wrote no overflow value")
			}
			requireVerifyIndexClean(t, runVerify(t, file), int64(3*live))
		})
	}

}

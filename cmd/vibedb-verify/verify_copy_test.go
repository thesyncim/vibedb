package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const copyDocuments = 400

// buildClosedCopySource follows the embedded backup procedure's first step: a
// database with an indexed and a plain collection, written transactionally and
// closed cleanly.
func buildClosedCopySource(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "source")
	db, err := durable.OpenDatabase(dir, durable.DatabaseOptions{Options: verifyTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	indexed := verifyTestOptions()
	indexed.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
	if _, err = db.CreateCollection("tagged", indexed); err != nil {
		t.Fatal(err)
	}
	if _, err = db.CreateCollection("plain", verifyTestOptions()); err != nil {
		t.Fatal(err)
	}
	// solo is written only by single-collection batches, so the decision log
	// never names it.
	solo, err := db.CreateCollection("solo", verifyTestOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err = solo.Update(func(batch *durable.WriteBatch) error {
		return batch.Put([]byte("solo"), []byte(`{"n":0}`))
	}); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < copyDocuments; start += 50 {
		if err = db.Update(func(batch *durable.DatabaseBatch) error {
			tagged, err := batch.Collection("tagged")
			if err != nil {
				return err
			}
			plain, err := batch.Collection("plain")
			if err != nil {
				return err
			}
			for i := start; i < start+50; i++ {
				key := []byte(fmt.Sprintf("%08d", i))
				if err := tagged.Put(key, fmt.Appendf(nil, `{"tag":"t%d","n":%d}`, i%7, i)); err != nil {
					return err
				}
				if err := plain.Put(key, fmt.Appendf(nil, `{"n":%d}`, i)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func copyDirectory(t *testing.T, source, destination string) {
	t.Helper()
	if err := os.Mkdir(destination, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(source)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			t.Fatalf("unexpected source entry %q", entry.Name())
		}
		raw, err := os.ReadFile(filepath.Join(source, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(destination, entry.Name()), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// TestVerifyDatabaseCopyCloseCopyVerifyReopen runs the documented embedded
// backup: close, copy, verify every member with the full store verifier
// (including the exact-index cross-check), and reopen the copy.
func TestVerifyDatabaseCopyCloseCopyVerifyReopen(t *testing.T) {
	source := buildClosedCopySource(t)
	backup := filepath.Join(t.TempDir(), "backup")
	copyDirectory(t, source, backup)
	code, stdout, stderr := captureRun(t, "vibedb-verify", "verify", backup)
	if code != 0 || !strings.Contains(stdout, "result ok") {
		t.Fatalf("verify(copy) = %d stdout=%q stderr=%q", code, stdout, stderr)
	}
	for _, want := range []string{
		`member collection="plain"`, `member collection="tagged"`,
		fmt.Sprintf(`documents=%d index_check="checked" row_terms=%d postings=%d findings=0 unlisted=0 result=ok`, copyDocuments, copyDocuments, copyDocuments),
		"members=3 unknown=0 findings=0",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("verify(copy) stdout does not contain %q:\n%s", want, stdout)
		}
	}
	db, err := durable.OpenDatabase(backup, durable.DatabaseOptions{Options: verifyTestOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"tagged", "plain"} {
		collection, ok := db.Collection(name)
		if !ok || collection.Len() != copyDocuments {
			t.Fatalf("reopened %s: ok=%t", name, ok)
		}
		if _, found, err := collection.AppendRaw(nil, []byte(fmt.Sprintf("%08d", copyDocuments-1))); err != nil || !found {
			t.Fatalf("reopened %s last row found=%t err=%v", name, found, err)
		}
	}
}

// TestVerifyDatabaseDamagedCopyIsRefused damages a closed copy three ways that
// journal and transaction pairing alone cannot see: a corrupted member page, a
// member primary dropped from the copy, and an unrecognized file.
func TestVerifyDatabaseDamagedCopyIsRefused(t *testing.T) {
	source := buildClosedCopySource(t)

	corrupt := filepath.Join(t.TempDir(), "corrupt")
	copyDirectory(t, source, corrupt)
	path := collectionPath(t, corrupt, "tagged")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	report, err := verifyFile(path)
	if err != nil || !report.OK() {
		t.Fatalf("intact member: %+v %v", report, err)
	}
	// Find one flipped byte that leaves the member's root and identity readable
	// (so transaction pairing still passes) but breaks a reachable page.
	damaged := false
	for offset := len(raw) - 4096 + 100; offset > 0 && !damaged; offset -= 4096 {
		raw[offset] ^= 0xff
		if err = os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		_, identityErr := readPrimaryIdentity(path)
		report, verifyErr := verifyFile(path)
		damaged = identityErr == nil && verifyErr == nil && !report.OK()
		if !damaged {
			raw[offset] ^= 0xff
		}
	}
	if !damaged {
		t.Fatal("no single-byte page damage hides from transaction pairing")
	}
	combined, err := verifyDatabaseTxn(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range combined.Findings {
		if finding.Member == "" {
			t.Fatalf("transaction pairing alone already sees the damage: %+v", finding)
		}
	}
	code, stdout, _ := captureRun(t, "vibedb-verify", "verify", corrupt)
	if code != 1 || strings.Contains(stdout, "result ok") ||
		!strings.Contains(stdout, `finding member="tagged" kind=`) ||
		!strings.Contains(stdout, `member collection="tagged"`) || !strings.Contains(stdout, "result=fail") {
		t.Fatalf("verify(corrupt member) = %d:\n%s", code, stdout)
	}

	missing := filepath.Join(t.TempDir(), "missing")
	copyDirectory(t, source, missing)
	if err = os.Remove(collectionPath(t, missing, "solo")); err != nil {
		t.Fatal(err)
	}
	code, stdout, _ = captureRun(t, "vibedb-verify", "verify", missing)
	if code != 1 || !strings.Contains(stdout, "finding kind=missing_collection") ||
		!strings.Contains(stdout, `names collection \"solo\"`) || strings.Contains(stdout, "missing_participant") {
		t.Fatalf("verify(missing member) = %d:\n%s", code, stdout)
	}

	unknown := filepath.Join(t.TempDir(), "unknown")
	copyDirectory(t, source, unknown)
	if err = os.WriteFile(filepath.Join(unknown, "notes.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(filepath.Join(unknown, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	code, stdout, _ = captureRun(t, "vibedb-verify", "verify", unknown)
	if code != 0 || !strings.Contains(stdout, `unknown entry="notes.txt" type=file`) ||
		!strings.Contains(stdout, `unknown entry="nested" type=directory`) ||
		!strings.Contains(stdout, "members=3 unknown=2 findings=0") {
		t.Fatalf("verify(unknown entries) = %d:\n%s", code, stdout)
	}
}

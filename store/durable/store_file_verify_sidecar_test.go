package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestVerifySkipIndexSummariesAndTinSidecarIntegrity(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatalf("OpenDatabase: %v", err)
	}
	options := testDatabaseOptions()
	options.SkipIndexes = []string{"/score"}
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	col, err := db.CreateCollection("docs", options)
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 64; i++ {
		body := fmt.Sprintf("archive document number %03d", i)
		if i%4 == 0 {
			body = fmt.Sprintf("alpha vintage timepiece %03d", i)
		}
		mustPut(t, col, fmt.Sprintf("k-%03d", i), fmt.Sprintf(`{"id":"k-%03d","score":%d,"body":%q}`, i, i*10, body))
	}
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	hits, err := col.TinSearch(snap, "/body", "alpha", 50)
	if err != nil {
		snap.Close()
		t.Fatalf("TinSearch: %v", err)
	}
	if len(hits) != 16 {
		snap.Close()
		t.Fatalf("TinSearch hits = %d, want 16", len(hits))
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	primaryPath := col.file.Name()
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// 1. Clean store verifies with skip summaries checked and sidecar checked.
	f, err := os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("Verify clean: %v", err)
	}
	if !report.OK() {
		t.Fatalf("Verify clean findings: %+v", report.Findings)
	}
	if report.SkipSummariesChecked == 0 {
		t.Fatalf("SkipSummariesChecked = 0, want > 0")
	}

	sidecar := tinSidecarPath(primaryPath)
	origSidecar, err := os.ReadFile(sidecar)
	if err != nil {
		t.Fatalf("expected persisted tin sidecar at %q: %v", filepath.Base(sidecar), err)
	}
	if report.TinSidecarCheck != "checked" {
		t.Fatalf("TinSidecarCheck = %q, want checked", report.TinSidecarCheck)
	}

	// 2. Corrupting sidecar metadata CRC must produce a tin-sidecar finding.
	corruptMeta := append([]byte(nil), origSidecar...)
	corruptMeta[tinSidecarPrefix+1] ^= 0xff
	if err := os.WriteFile(sidecar, corruptMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err = os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err = Verify(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("Verify corrupt meta: %v", err)
	}
	if report.OK() || report.TinSidecarCheck != "corrupt" {
		t.Fatalf("corrupt sidecar metadata: OK=%t TinSidecarCheck=%q findings=%+v", report.OK(), report.TinSidecarCheck, report.Findings)
	}

	// 3. Corrupting the embedded tinF stream payload must also fail Verify.
	corruptStream := append([]byte(nil), origSidecar...)
	corruptStream[len(corruptStream)-1] ^= 0xff
	if err := os.WriteFile(sidecar, corruptStream, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err = os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err = Verify(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("Verify corrupt stream: %v", err)
	}
	if report.OK() || report.TinSidecarCheck != "corrupt" {
		t.Fatalf("corrupt sidecar stream: OK=%t TinSidecarCheck=%q findings=%+v", report.OK(), report.TinSidecarCheck, report.Findings)
	}

	// 4. Removing the sidecar leaves Verify clean with TinSidecarCheck="absent".
	if err := os.Remove(sidecar); err != nil {
		t.Fatal(err)
	}
	f, err = os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err = Verify(f)
	_ = f.Close()
	if err != nil {
		t.Fatalf("Verify absent sidecar: %v", err)
	}
	if !report.OK() || report.TinSidecarCheck != "absent" {
		t.Fatalf("absent sidecar: OK=%t TinSidecarCheck=%q findings=%+v", report.OK(), report.TinSidecarCheck, report.Findings)
	}
}

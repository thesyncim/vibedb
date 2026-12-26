package durable

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestVerifyTinSidecarPathTableBoundary(t *testing.T) {
	dir := t.TempDir()
	primaryPath := filepath.Join(dir, "tbl.vdb")
	f, err := os.Create(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var storeID [16]byte
	storeID[0] = 0x42
	// Metadata layout: prefix + storeID(16) + gen(8) + liveRows(4) + pathCount(4) + body(12).
	// With pathCount=1, tableBytes=16 fits relative to pos-4 (remaining=16)
	// but exceeds remaining bytes after advancing past pathCount (remaining=12).
	metaLen := tinSidecarPrefix + 16 + 8 + 4 + 4 + 12
	buf := make([]byte, metaLen+tinSidecarCRCSize)
	copy(buf[0:4], tinSidecarMagic)
	buf[4] = tinSidecarVersion
	binary.LittleEndian.PutUint32(buf[5:9], uint32(metaLen))
	pos := tinSidecarPrefix
	copy(buf[pos:pos+16], storeID[:])
	pos += 16
	binary.LittleEndian.PutUint64(buf[pos:pos+8], 1)
	pos += 8
	binary.LittleEndian.PutUint32(buf[pos:pos+4], 0)
	pos += 4
	binary.LittleEndian.PutUint32(buf[pos:pos+4], 1)
	crc := crc32.Checksum(buf[:metaLen], tinSidecarCRCTable)
	binary.LittleEndian.PutUint32(buf[metaLen:], crc)

	if err := os.WriteFile(tinSidecarPath(primaryPath), buf, 0o600); err != nil {
		t.Fatal(err)
	}

	report := VerifyReport{PageCounts: map[string]int{}}
	w := &verifyWalker{
		file:    f,
		storeID: storeID,
		root:    storeio.StateRoot{Generation: 1},
		report:  &report,
	}
	w.verifyTinSidecar()
	if report.TinSidecarCheck != "corrupt" {
		t.Fatalf("TinSidecarCheck = %q, want corrupt", report.TinSidecarCheck)
	}
	if len(report.Findings) != 1 || !strings.Contains(report.Findings[0].Detail, "stream table count") {
		t.Fatalf("unexpected findings: %+v", report.Findings)
	}
}

func TestVerifySpaceAccountingOverflow(t *testing.T) {
	report := VerifyReport{PageCounts: map[string]int{}}
	w := &verifyWalker{
		pageSize:     4096,
		fileEnd:      4096 * 64,
		freeReplayed: true,
		root: storeio.StateRoot{
			StagingRegion: storeio.FreeExtent{Offset: math.MaxUint64 - 8, Length: 64},
		},
		report: &report,
	}
	w.checkSpaceAccounting()
	found := false
	for _, finding := range report.Findings {
		if finding.Kind == "bounds" && strings.Contains(finding.Detail, "overflows uint64") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected bounds overflow finding, got %+v", report.Findings)
	}
}

func TestOpenTableErrorReleasesShareAndLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tbl.vdb")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	ledger := nodemem.NewLedger(nodemem.PlanFor(256 << 20))
	share := ledger.PageCache
	opts := Options{
		Durability:    DurabilityAsyncVisible,
		ResidentShare: share,
	}
	tbl, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	if used := share.Used(); used != 0 {
		t.Fatalf("share.Used() after Close = %d, want 0", used)
	}

	// Open with mismatched geometry should fail and release writer lock + share grant.
	badOpts := opts
	badOpts.PageSize = 8192
	if _, err := Open(f, badOpts); err == nil {
		t.Fatal("expected Open with mismatched PageSize to fail")
	}
	if used := share.Used(); used != 0 {
		t.Fatalf("share.Used() after failed Open = %d, want 0", used)
	}

	reopened, err := Open(f, opts)
	if err != nil {
		t.Fatalf("reopen after failed Open: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if used := share.Used(); used != 0 {
		t.Fatalf("share.Used() after reopen Close = %d, want 0", used)
	}
}

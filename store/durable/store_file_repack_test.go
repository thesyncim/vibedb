package durable

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/store"
)

// TestFilePrimaryRepackRoundTrip is the repack (vacuum-into) gate: a churned
// store whose lexical-adjacency locality has collapsed is rewritten through the
// ordinary snapshot/read path into a fresh store, and the result must be
//
//   - clean under the offline verify walker,
//   - byte-exact in contents against every key of the churned store, and
//   - back at ~1.00x leaf adjacency, having reclaimed the free space churn left.
func TestFilePrimaryRepackRoundTrip(t *testing.T) {
	present := 20_000
	budget := 40_000
	if testing.Short() {
		present = 4_000
		budget = 8_000
	}
	universe := present * 2

	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	oracle := make(map[int][]byte, present)
	for id := 0; id < universe; id += 2 {
		value := primaryChurnValue(nil, 0)
		if err := builder.Append([]byte(primaryChurnKey(id)), value); err != nil {
			t.Fatalf("append id %d: %v", id, err)
		}
		oracle[id] = value
	}
	built, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}

	options := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
	}
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "churn.vibe")
	srcFile, err := os.OpenFile(srcPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateFromPrimary(built, srcFile, options); err != nil {
		t.Fatal(err)
	}

	collection, err := Open(srcFile, options)
	if err != nil {
		t.Fatal(err)
	}

	// Scatter the store with steady mixed churn: 70% same-size replace, 30%
	// delete+reinsert, matching the churn qualification workload.
	part := newPrimaryChurnPartition(universe)
	rng := rand.New(rand.NewPCG(0x6d75726d75726174, 0x9e3779b97f4a7c15))
	valueScratch := make([]byte, 0, 64)
	revision, fallbacks, applied := 0, 0, 0
	for applied < budget {
		if rng.Float64() < 0.70 {
			applied += primaryChurnReplace(t, collection, oracle, part, rng, &revision, &valueScratch, &fallbacks)
		} else {
			applied += primaryChurnMove(t, collection, oracle, part, rng, &revision, &valueScratch, &fallbacks)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}

	churnedAdjacency, churnedFileEnd := repackTestAdjacency(t, collection)
	t.Logf(
		"churned store: adjacency %.2fx extents, file_end %d, live keys %d",
		churnedAdjacency, churnedFileEnd, len(oracle),
	)
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}

	// Repack through the ordinary read path into a fresh store.
	srcReopen, err := os.OpenFile(srcPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer srcReopen.Close()
	outPath := filepath.Join(dir, "repacked.vibe")
	outFile, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	report, err := Repack(srcReopen, outFile, options)
	if err != nil {
		t.Fatalf("repack: %v", err)
	}
	if report.Documents != len(oracle) {
		t.Fatalf("repack documents = %d, want %d", report.Documents, len(oracle))
	}
	if report.OutputFileEnd > report.SourceFileEnd {
		t.Fatalf(
			"repack grew the file: output_file_end %d > source_file_end %d",
			report.OutputFileEnd, report.SourceFileEnd,
		)
	}
	t.Logf(
		"repacked store: documents %d, source_file_end %d -> output_file_end %d (%.1f%% of source)",
		report.Documents, report.SourceFileEnd, report.OutputFileEnd,
		100*float64(report.OutputFileEnd)/float64(report.SourceFileEnd),
	)

	// The repacked store must verify clean under the offline walker.
	verifyReport, err := Verify(outFile)
	if err != nil {
		t.Fatalf("verify repacked: %v", err)
	}
	if !verifyReport.OK() {
		for _, finding := range verifyReport.Findings {
			t.Errorf("verify finding: %+v", finding)
		}
		t.Fatalf("repacked store failed verify with %d findings", len(verifyReport.Findings))
	}

	// Reopen the repacked store and compare contents byte-exact against every
	// live key, and confirm every absent key still misses.
	repacked, err := Open(outFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer repacked.Close()
	if got := int(repacked.Len()); got != len(oracle) {
		t.Fatalf("repacked Len = %d, want %d", got, len(oracle))
	}
	buffer := make([]byte, 0, 64)
	for id := 0; id < universe; id++ {
		want, wantOK := oracle[id]
		got, ok, err := repacked.AppendRaw(buffer[:0], []byte(primaryChurnKey(id)))
		if err != nil || ok != wantOK || !bytes.Equal(got, want) {
			t.Fatalf(
				"contents drift id %d: got %q,%v,%v want %q,%v",
				id, got, ok, err, want, wantOK,
			)
		}
		buffer = got
	}

	// Adjacency must be restored to the pristine bulk-build value of ~1.00x.
	repackedAdjacency, repackedFileEnd := repackTestAdjacency(t, repacked)
	t.Logf(
		"repacked adjacency %.2fx extents, file_end %d",
		repackedAdjacency, repackedFileEnd,
	)
	if repackedAdjacency > 1.01 {
		t.Fatalf(
			"repack did not restore locality: adjacency %.2fx, want <= 1.01x",
			repackedAdjacency,
		)
	}
}

func TestFilePrimaryRepackPreservesSchemaIndexesAndOverflow(t *testing.T) {
	dir := t.TempDir()
	options := testFileCatalogOptions(t)
	options.Durability = DurabilityBufferedVisible
	options.InlineValueBytes = 256
	options.MaxDocumentBytes = 16 << 10
	sourcePath := filepath.Join(dir, "advanced-source.vibe")
	sourceFile, err := os.OpenFile(
		sourcePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	source, err := Create(sourceFile, options)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]byte{
		"a": []byte(`{"id":1}`),
		"b": fmt.Appendf(nil, `{"id":2,"pad":%q}`, strings.Repeat("x", 6<<10)),
		"c": []byte(`{"id":3}`),
	}
	for key, value := range want {
		if _, err := source.Put([]byte(key), value); err != nil {
			t.Fatalf("source Put(%q): %v", key, err)
		}
	}
	if err := source.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sourceFile.Close(); err != nil {
		t.Fatal(err)
	}
	sourceFile, err = os.OpenFile(sourcePath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer sourceFile.Close()
	outPath := filepath.Join(dir, "advanced-repacked.vibe")
	outFile, err := os.OpenFile(outPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()
	report, err := Repack(sourceFile, outFile, options)
	if err != nil {
		t.Fatal(err)
	}
	if report.Documents != len(want) {
		t.Fatalf("repacked documents = %d, want %d", report.Documents, len(want))
	}
	reopened, err := Open(outFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if stats, state := reopened.Stats(), reopened.state.Load(); stats.DocumentCount != uint64(len(want)) || state == nil ||
		state.root.IndexCount != 1 {
		t.Fatalf("repacked advanced stats/state = %+v/%+v", stats, state)
	}
	for key, value := range want {
		got, found, readErr := reopened.AppendRaw(nil, []byte(key))
		if readErr != nil || !found || !bytes.Equal(got, value) {
			t.Fatalf("repacked %q = %q,%v,%v, want %q", key, got, found, readErr, value)
		}
	}
}

func TestFilePrimaryRepackPreservesOpaqueOverflow(t *testing.T) {
	dir := t.TempDir()
	options := testFileStoreOptions()
	options.Durability = DurabilityBufferedVisible
	options.OpaqueValues = true
	options.InlineValueBytes = 128
	options.MaxDocumentBytes = 8 << 10
	options.Indexes = nil
	options.Table = store.Options{}
	sourcePath := filepath.Join(dir, "opaque-source.vibe")
	sourceFile, err := os.OpenFile(
		sourcePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	source, err := Create(sourceFile, options)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{0x00, 0xff, 0x81, 0x7f}, 1024)
	if _, err := source.Put([]byte("binary"), want); err != nil {
		t.Fatal(err)
	}
	if err := source.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sourceFile.Close(); err != nil {
		t.Fatal(err)
	}
	sourceFile, err = os.OpenFile(sourcePath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer sourceFile.Close()
	outFile, err := os.OpenFile(
		filepath.Join(dir, "opaque-repacked.vibe"),
		os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()
	if _, err := Repack(sourceFile, outFile, options); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(outFile, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, found, err := reopened.AppendRaw(nil, []byte("binary"))
	if err != nil || !found || !bytes.Equal(got, want) {
		t.Fatalf("opaque repack = %x,%v,%v", got, found, err)
	}
}

// repackTestAdjacency reports the lexical-adjacency locality ratio for the
// table's current durable graph, plus its file end.
//
// Locality means each lexically-adjacent leaf is placed immediately after its
// predecessor, so |offset[i]-offset[i-1]| equals extent[i-1] for a perfectly
// clustered layout. The ratio is the summed adjacent offset deltas divided by
// the summed *predecessor* extents those deltas are compared against — not the
// mean extent over all leaves. For any contiguous layout the two sums are equal
// term for term, so the ratio is exactly 1.00 regardless of how leaf extents are
// distributed across size classes; a scattered (churned) graph reads far above
// 1.00 because its deltas dwarf the extents separating ordered neighbours.
//
// The earlier mean-delta / mean-extent form only equalled 1.00 when every leaf
// shared one extent class. It drifted above 1.00 on a bulk build that produced a
// mix of extent classes — e.g. after the compact delta-stream packing lands one
// leaf's optimally encoded payload a few bytes over a 4 KiB quantum, giving it a
// 16 KiB extent among 12 KiB neighbours — even though that layout is perfectly
// contiguous with zero reclaimable inter-leaf space. Pairing each delta with its
// own predecessor extent removes that size-class bias while still catching real
// scatter.
func repackTestAdjacency(t *testing.T, collection *Table) (float64, uint64) {
	t.Helper()
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}
	leaves, _, err := collection.walkChurnGraph()
	if err != nil {
		t.Fatalf("graph walk: %v", err)
	}
	if len(leaves) == 0 {
		t.Fatal("graph walk returned no leaves")
	}
	var adjSum, adjExtentSum float64
	for i := 1; i < len(leaves); i++ {
		delta := int64(leaves[i].offset) - int64(leaves[i-1].offset)
		if delta < 0 {
			delta = -delta
		}
		adjSum += float64(delta)
		adjExtentSum += float64(leaves[i-1].extent)
	}
	ratio := 0.0
	if adjExtentSum != 0 {
		ratio = adjSum / adjExtentSum
	}
	return ratio, collection.state.Load().fileEnd
}

func TestRepackColumnarUsesStreamingPath(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 32 << 20,
		Durability:    DurabilityBufferedVisible,
		ColumnarCols: []columnbatch.ColSpec{
			{Name: "id", Type: columnbatch.TypeInt64},
			{Name: "name", Type: columnbatch.TypeBytes},
		},
	}
	srcPath := filepath.Join(dir, "col-src.vibe")
	srcFile, err := os.OpenFile(srcPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	src, err := Create(srcFile, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 32 {
		key := fmt.Appendf(nil, "k-%04d", i)
		val := fmt.Appendf(nil, `{"id":%d,"name":"row-%d"}`, i, i)
		if _, err := src.Put(key, val); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	if err := src.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srcFile.Close(); err != nil {
		t.Fatal(err)
	}

	srcReopen, err := os.OpenFile(srcPath, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer srcReopen.Close()
	outFile, err := os.OpenFile(filepath.Join(dir, "col-repacked.vibe"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer outFile.Close()

	report, err := Repack(srcReopen, outFile, opts)
	if err != nil {
		t.Fatalf("Repack columnar: %v", err)
	}
	if report.Documents != 32 {
		t.Fatalf("Repack documents = %d, want 32", report.Documents)
	}
	vr, err := Verify(outFile)
	if err != nil {
		t.Fatal(err)
	}
	if !vr.OK() {
		t.Fatalf("repacked columnar store failed verify: %+v", vr.Findings)
	}
	reopened, err := Open(outFile, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if !reopened.isColumnar() || reopened.Len() != 32 {
		t.Fatalf("reopened columnar=%t len=%d, want true/32", reopened.isColumnar(), reopened.Len())
	}
}

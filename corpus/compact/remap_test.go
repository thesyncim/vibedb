package compact

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/corpus/recfile"
)

func testRemap(t testing.TB) *OrdinalRemap {
	t.Helper()
	r, err := newOrdinalRemap(5, 6, []RemapEntry{
		{Old: 11, New: 0, ExternalID: 5},
		{Old: 0, New: 3, ExternalID: 50, OldInBase: true},
		{Old: 6, New: 1, ExternalID: 10},
		{Old: 4, New: 2, ExternalID: 30, OldInBase: true},
	}, 14)
	if err != nil {
		t.Fatalf("newOrdinalRemap: %v", err)
	}
	return r
}

func TestOrdinalRemapMapsBothDirections(t *testing.T) {
	t.Parallel()

	r := testRemap(t)
	if r.Len() != 4 || r.FromGeneration() != 5 || r.ToGeneration() != 6 || r.IsInverse() {
		t.Fatalf("remap header: len=%d %d->%d", r.Len(), r.FromGeneration(), r.ToGeneration())
	}
	if got := r.Entries(); got[0].Old != 0 || got[3].Old != 11 {
		t.Fatalf("Entries not in ascending old order: %+v", got)
	}
	for _, e := range r.Entries() {
		mapped, ext, inBase, ok := r.Map(e.Old)
		if !ok || mapped != e.New || ext != e.ExternalID || !inBase {
			t.Fatalf("Map(%d) = (%d, %d, %v, %v)", e.Old, mapped, ext, inBase, ok)
		}
		back, ext, inBase, ok := r.Inverse().Map(e.New)
		if !ok || back != e.Old || ext != e.ExternalID || inBase != e.OldInBase {
			t.Fatalf("Inverse().Map(%d) = (%d, %d, %v, %v)", e.New, back, ext, inBase, ok)
		}
		if got, ok := r.LookupExternalID(e.ExternalID); !ok || got != e {
			t.Fatalf("LookupExternalID(%d) = (%+v, %v)", e.ExternalID, got, ok)
		}
	}
	if _, _, _, ok := r.Map(7); ok {
		t.Fatal("Map resolved an unmapped ordinal")
	}
	if _, _, _, ok := r.Inverse().Map(4); ok {
		t.Fatal("Inverse().Map resolved an ordinal beyond the compacted base")
	}
	if _, ok := r.LookupExternalID(999); ok {
		t.Fatal("LookupExternalID resolved an unknown ID")
	}

	// Ordinals created after the compaction input was pinned: the source
	// assigned ordinals up to 13 (12 and 13 belonged to documents that were
	// already dead), so 14 is the first late ordinal and lands on the first
	// ordinal above the compacted base.
	if r.SourceOrdinalEnd() != 14 {
		t.Fatalf("SourceOrdinalEnd = %d, want 14", r.SourceOrdinalEnd())
	}
	if got, ok := r.Shift(14); !ok || got != 4 {
		t.Fatalf("Shift(14) = (%d, %v), want 4", got, ok)
	}
	if got, ok := r.Shift(22); !ok || got != 12 {
		t.Fatalf("Shift(22) = (%d, %v), want 12", got, ok)
	}
	for _, inside := range []uint32{11, 12, 13} {
		if _, ok := r.Shift(inside); ok {
			t.Fatalf("Shift accepted ordinal %d, which the source had already assigned", inside)
		}
	}
	// Moving back never lands on an ordinal the source had already assigned,
	// even to a dead document.
	if got, ok := r.Inverse().Shift(4); !ok || got != 14 {
		t.Fatalf("Inverse().Shift(4) = (%d, %v), want 14", got, ok)
	}
	if _, ok := r.Inverse().Shift(3); ok {
		t.Fatal("Inverse().Shift accepted an ordinal inside the compacted base")
	}
	if _, ok := r.Inverse().Shift(math.MaxUint32); ok {
		t.Fatal("Shift did not detect overflow")
	}
	if r.Inverse().Inverse().IsInverse() || r.Inverse().FromGeneration() != 6 || r.Inverse().ToGeneration() != 5 {
		t.Fatal("Inverse does not flip direction")
	}

	var nilRemap *OrdinalRemap
	if nilRemap.Len() != 0 {
		t.Fatal("nil remap Len")
	}
	if _, _, _, ok := nilRemap.Map(0); ok {
		t.Fatal("nil remap Map")
	}
	if _, ok := nilRemap.Shift(0); ok {
		t.Fatal("nil remap Shift")
	}
	if _, ok := nilRemap.LookupExternalID(0); ok {
		t.Fatal("nil remap LookupExternalID")
	}

	// An empty remap shifts from ordinal 0.
	empty, err := newOrdinalRemap(1, 2, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := empty.Shift(3); !ok || got != 3 || empty.Len() != 0 {
		t.Fatalf("empty remap Shift(3) = (%d, %v)", got, ok)
	}
}

func TestOrdinalRemapRejectsNonBijections(t *testing.T) {
	t.Parallel()

	cases := map[string][]RemapEntry{
		"duplicate old":      {{Old: 1, New: 0, ExternalID: 1}, {Old: 1, New: 1, ExternalID: 2}},
		"duplicate new":      {{Old: 1, New: 0, ExternalID: 1}, {Old: 2, New: 0, ExternalID: 2}},
		"new out of range":   {{Old: 1, New: 5, ExternalID: 1}},
		"not external order": {{Old: 1, New: 0, ExternalID: 9}, {Old: 2, New: 1, ExternalID: 3}},
		"duplicate external": {{Old: 1, New: 0, ExternalID: 4}, {Old: 2, New: 1, ExternalID: 4}},
		"old at ordinal end": {{Old: 1000, New: 0, ExternalID: 4}},
	}
	for name, entries := range cases {
		if _, err := newOrdinalRemap(1, 2, entries, 1000); !errors.Is(err, ErrCorruptRemap) {
			t.Errorf("%s: newOrdinalRemap = %v, want ErrCorruptRemap", name, err)
		}
	}
}

func TestRemapAndGraveyardFilesRoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	r := testRemap(t)
	path := filepath.Join(dir, "remap.vrec")
	if err := r.WriteFile(path); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	// The file is direction-independent and deterministic.
	inversePath := filepath.Join(dir, "remap-inverse.vrec")
	if err := r.Inverse().WriteFile(inversePath); err != nil {
		t.Fatal(err)
	}
	a, _ := os.ReadFile(path)
	b, _ := os.ReadFile(inversePath)
	if !bytes.Equal(a, b) || len(a) != recfile.HeaderSize+5*RemapRecordSize {
		t.Fatalf("remap file is direction-dependent or has unexpected size %d", len(a))
	}
	loaded, err := ReadRemapFile(path, 5, 6)
	if err != nil {
		t.Fatalf("ReadRemapFile: %v", err)
	}
	if !slices.Equal(loaded.Entries(), r.Entries()) || loaded.FromGeneration() != 5 || loaded.ToGeneration() != 6 ||
		loaded.SourceOrdinalEnd() != 14 {
		t.Fatalf("loaded remap differs: %+v", loaded.Entries())
	}

	// Corruption and schema confusion fail closed.
	corrupt := slices.Clone(a)
	corrupt[len(corrupt)-1] ^= 0xff
	corruptPath := filepath.Join(dir, "corrupt.vrec")
	if err := os.WriteFile(corruptPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRemapFile(corruptPath, 5, 6); !errors.Is(err, ErrCorruptRemap) {
		t.Fatalf("ReadRemapFile(corrupt) = %v, want ErrCorruptRemap", err)
	}
	if _, err := ReadRemapFile(filepath.Join(dir, "absent.vrec"), 5, 6); !errors.Is(err, ErrCorruptRemap) {
		t.Fatalf("ReadRemapFile(absent) = %v, want ErrCorruptRemap", err)
	}
	gravePath := filepath.Join(dir, "graveyard.vrec")
	if err := WriteGraveyardFile(gravePath, []uint64{3, 20, 40}); err != nil {
		t.Fatalf("WriteGraveyardFile: %v", err)
	}
	if _, err := ReadRemapFile(gravePath, 5, 6); !errors.Is(err, ErrCorruptRemap) {
		t.Fatalf("ReadRemapFile(graveyard file) = %v, want ErrCorruptRemap", err)
	}
	if _, err := ReadGraveyardFile(path); err == nil {
		t.Fatal("ReadGraveyardFile accepted a remap file")
	}
	// A well-formed record file whose records are not a bijection.
	badPath := filepath.Join(dir, "bad.vrec")
	cfg := recfile.Config{RecordSize: RemapRecordSize, KeyLen: 4, SchemaTag: RemapSchemaTag, Flags: recfile.KeyOrderUint32LE}
	trailer := func(oldEnd, count byte) [RemapRecordSize]byte {
		return [RemapRecordSize]byte{0: oldEnd, 4: count, 16: 2}
	}
	for name, recs := range map[string][][RemapRecordSize]byte{
		"no records":            nil,
		"no trailer":            {{0: 1}},
		"new out of range":      {{0: 1, 4: 9}, trailer(5, 1)},
		"unknown flags":         {{0: 1, 16: 0x80}, trailer(5, 1)},
		"reserved bytes":        {{0: 1, 20: 1}, trailer(5, 1)},
		"trailer count":         {{0: 1}, trailer(5, 2)},
		"trailer external ID":   {{0: 1}, {0: 5, 4: 1, 8: 7, 16: 2}},
		"trailer in the middle": {{0: 1, 16: 2}, trailer(5, 1)},
	} {
		if err := recfile.WriteFile(badPath, cfg, func(w *recfile.Writer) error {
			for _, rec := range recs {
				if err := w.Append(rec[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("%s: write: %v", name, err)
		}
		if _, err := ReadRemapFile(badPath, 5, 6); !errors.Is(err, ErrCorruptRemap) {
			t.Errorf("%s: ReadRemapFile = %v, want ErrCorruptRemap", name, err)
		}
	}
	wide := recfile.Config{RecordSize: RemapRecordSize + 8, KeyLen: 4, SchemaTag: RemapSchemaTag, Flags: recfile.KeyOrderUint32LE}
	if err := recfile.WriteFile(badPath, wide, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRemapFile(badPath, 5, 6); !errors.Is(err, ErrCorruptRemap) {
		t.Fatalf("ReadRemapFile(wrong record size) = %v, want ErrCorruptRemap", err)
	}

	ids, err := ReadGraveyardFile(gravePath)
	if err != nil || !slices.Equal(ids, []uint64{3, 20, 40}) {
		t.Fatalf("ReadGraveyardFile = (%v, %v)", ids, err)
	}
	if err := WriteGraveyardFile(gravePath, []uint64{9, 3}); err == nil {
		t.Fatal("WriteGraveyardFile accepted descending IDs")
	}
	emptyPath := filepath.Join(dir, "empty.vrec")
	if err := WriteGraveyardFile(emptyPath, nil); err != nil {
		t.Fatal(err)
	}
	if ids, err := ReadGraveyardFile(emptyPath); err != nil || len(ids) != 0 {
		t.Fatalf("empty graveyard = (%v, %v)", ids, err)
	}
	wideGrave := recfile.Config{RecordSize: 16, KeyLen: 8, SchemaTag: GraveyardSchemaTag, Flags: recfile.KeyOrderUint64LE}
	if err := recfile.WriteFile(badPath, wideGrave, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadGraveyardFile(badPath); !errors.Is(err, recfile.ErrCorrupt) {
		t.Fatalf("ReadGraveyardFile(wrong record size) = %v, want recfile.ErrCorrupt", err)
	}

	tag := RemapSidecarSchemaTag(5, 6)
	if from, to, ok := ParseRemapSidecarSchemaTag(tag); !ok || from != 5 || to != 6 {
		t.Fatalf("ParseRemapSidecarSchemaTag(%q) = (%d, %d, %v)", tag, from, to, ok)
	}
	for _, bad := range []string{"", "VREC0001", tag + "x", "VREC0001:ordinal-remap:v1:from=5", "VREC0001:ordinal-remap:v1:from=05:to=6", "VREC0001:ordinal-remap:v1:from=a:to=6"} {
		if _, _, ok := ParseRemapSidecarSchemaTag(bad); ok {
			t.Errorf("ParseRemapSidecarSchemaTag(%q) accepted", bad)
		}
	}
}

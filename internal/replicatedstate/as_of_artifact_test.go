package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// asOfArtifactRows writes one artifact of d's group, rewound to T when rewind
// is set, verifies it, and returns its user rows by relation and key.
func asOfArtifactRows(t testing.TB, d *asOfDriver, T hlc.Timestamp, rewind bool) map[replication.RelationID]map[string]string {
	t.Helper()
	machine := d.fixture.machine
	snapshot, err := machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	var cut AsOfReadCut
	if err := machine.DataReadCutAsOfInto(nil, T, snapshot.Fence().Applied, &cut); err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	options := SnapshotArtifactOptions{}
	if rewind {
		options.AsOf = &cut
	}
	var artifact bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&artifact, snapshot, options)
	if err != nil {
		t.Fatal(err)
	}
	// A second pass over the same cut is byte-identical: the two-pass backup
	// export hashes the first and streams the second.
	var replay bytes.Buffer
	if again, err := WriteSnapshotArtifact(&replay, snapshot, options); err != nil || again.Digest != manifest.Digest ||
		!bytes.Equal(replay.Bytes(), artifact.Bytes()) {
		t.Fatalf("second pass differs: %v", err)
	}
	rows := map[replication.RelationID]map[string]string{1: {}, 2: {}}
	if _, err := VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
		Rows: func(_ SnapshotArtifactCheckpoint, chunk SnapshotArtifactRows) error {
			if chunk.Table() != SnapshotArtifactUser {
				return nil
			}
			iterator := chunk.Iterator()
			for {
				key, value, ok := iterator.Next()
				if !ok {
					return nil
				}
				rows[chunk.Relation()][string(key)] = string(value)
			}
		},
	}); err != nil {
		t.Fatal(err)
	}
	// The rewound image is exactly what point reads at T answer.
	if rewind {
		for _, key := range d.observed {
			relation, raw := replication.RelationID(1), key
			if strings.HasPrefix(key, "i:") {
				relation, raw = 2, key[2:]
			}
			value, found, err := cut.AppendRaw(relation, []byte(raw), nil)
			if err != nil {
				t.Fatal(err)
			}
			got, present := rows[relation][raw]
			if present != found || got != string(value) {
				t.Fatalf("artifact at %s has %q=%q (%v), as-of read %q (%v)", T, raw, got, present, value, found)
			}
		}
	}
	return rows
}

func minTimestamp(a, b hlc.Timestamp) hlc.Timestamp {
	if b.Less(a) {
		return b
	}
	return a
}

// TestAsOfArtifactCapturesCrossGroupTransactionAllOrNone runs one
// transaction across two groups and backs both up, rewound to one timestamp
// T = the lower closure, at every stage of its life:
//   - prepared on both and undecided;
//   - released on A while B still holds it prepared, with later plain writes
//     on A, so A's latest rows contain it and the export must rewind them;
//   - released on both.
//
// Both groups' artifacts contain the transaction, or neither does. The
// latest-state export of the middle stage, what independent per-group cuts
// capture, is shown torn as the negative control.
func TestAsOfArtifactCapturesCrossGroupTransactionAllOrNone(t *testing.T) {
	a, b := newAsOfDriver(t, 2), newAsOfDriver(t, 2)
	b.wall += 7_000 // the groups' clocks differ
	for _, d := range []*asOfDriver{a, b} {
		if _, err := d.fixture.machine.ArmAsOf(); err != nil {
			t.Fatal(err)
		}
	}
	x, other := a.keys[0], a.keys[1]
	for _, d := range []*asOfDriver{a, b} {
		d.put(x)
		d.put(other)
		d.put(x)
	}
	idA, ok := a.prepare(x)
	if !ok {
		t.Fatal("A voted no")
	}
	idB, ok := b.prepare(x)
	if !ok {
		t.Fatal("B voted no")
	}
	committed := map[*asOfDriver]string{}
	for _, d := range []*asOfDriver{a, b} {
		committed[d] = fmt.Sprintf(`{"email":"%s","v":%d}`, x, d.versions[x])
	}
	s := a.pending[idA].prepare
	if s.Less(b.pending[idB].prepare) {
		s = b.pending[idB].prepare
	}
	stage := func(name string, want bool) hlc.Timestamp {
		t.Helper()
		T := minTimestamp(a.fixture.machine.ClosedTimestamp(), b.fixture.machine.ClosedTimestamp())
		rowsA := asOfArtifactRows(t, a, T, true)[1][x]
		rowsB := asOfArtifactRows(t, b, T, true)[1][x]
		inA, inB := rowsA == committed[a], rowsB == committed[b]
		if inA != inB {
			t.Fatalf("%s: backup at %s is torn: A=%q B=%q", name, T, rowsA, rowsB)
		}
		if inA != want {
			t.Fatalf("%s: backup at %s contains the transaction = %v, want %v", name, T, inA, want)
		}
		return T
	}
	stage("prepared on both", false)

	a.commit(idA, s)
	for range 4 {
		a.put(other)
	}
	T := stage("released on A only", false)
	if !T.Less(s) {
		t.Fatalf("T %s is not below the commit timestamp %s while B holds a prepare", T, s)
	}
	latestA := asOfArtifactRows(t, a, a.fixture.machine.ClosedTimestamp(), false)[1][x]
	latestB := asOfArtifactRows(t, b, b.fixture.machine.ClosedTimestamp(), false)[1][x]
	if latestA != committed[a] || latestB == committed[b] {
		t.Fatalf("negative control: independent cuts A=%q B=%q are not torn", latestA, latestB)
	}

	b.commit(idB, s)
	for i := 0; minTimestamp(a.fixture.machine.ClosedTimestamp(), b.fixture.machine.ClosedTimestamp()).Less(s); i++ {
		if i == 16 {
			t.Fatal("closure never passed the commit timestamp")
		}
		a.put(other)
		b.put(other)
	}
	stage("released on both", true)
}

// TestAsOfArtifactRefusesACutThatDoesNotCoverTheSnapshot checks the
// artifact fails closed rather than rewinding with history it cannot prove:
// an as-of cut pinned before the snapshot's applied state, and an undo index
// over the cut's bound.
func TestAsOfArtifactRefusesACutThatDoesNotCoverTheSnapshot(t *testing.T) {
	d := newAsOfDriver(t, 2)
	machine := d.fixture.machine
	if _, err := machine.ArmAsOf(); err != nil {
		t.Fatal(err)
	}
	d.put(d.keys[0])
	T := machine.ClosedTimestamp()
	var cut AsOfReadCut
	if err := machine.DataReadCutAsOfInto(nil, T, machine.Applied(), &cut); err != nil {
		t.Fatal(err)
	}
	d.put(d.keys[0])
	snapshot, err := machine.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WriteSnapshotArtifact(io.Discard, snapshot, SnapshotArtifactOptions{AsOf: &cut}); !errors.Is(err, ErrSnapshotArtifact) {
		t.Fatalf("stale cut = %v, want refusal", err)
	}
	_ = cut.Close()
	if err := machine.DataReadCutAsOfInto(nil, T, snapshot.Fence().Applied, &cut); err != nil {
		t.Fatal(err)
	}
	cut.undoLimit = 1
	if _, err := WriteSnapshotArtifact(io.Discard, snapshot, SnapshotArtifactOptions{AsOf: &cut}); !errors.Is(err, ErrAsOfUndoBound) {
		t.Fatalf("over-bound undo = %v, want ErrAsOfUndoBound", err)
	}
	_ = cut.Close()
	_ = snapshot.Close()
}

// asOfArtifactFixture is a group of keys rows with every other key, and its
// index entry, changed above T, pinned as a snapshot and an as-of cut at T.
func asOfArtifactFixture(tb testing.TB, keys int) (*ReadSnapshot, *AsOfReadCut) {
	tb.Helper()
	d := newAsOfDriver(tb, keys)
	machine := d.fixture.machine
	if _, err := machine.ArmAsOf(); err != nil {
		tb.Fatal(err)
	}
	for _, key := range d.keys {
		d.put(key)
	}
	T := machine.ClosedTimestamp()
	for i, key := range d.keys {
		if i%2 == 0 {
			d.put(key)
		}
	}
	snapshot, err := machine.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = snapshot.Close() })
	cut := new(AsOfReadCut)
	if err := machine.DataReadCutAsOfInto(nil, T, snapshot.Fence().Applied, cut); err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = cut.Close() })
	return snapshot, cut
}

// TestAsOfArtifactAllocationsDoNotScaleWithRows checks the rewind adds a
// fixed number of allocations per rewound relation over the plain export,
// whatever the row and undo counts: the merge allocates nothing per row.
func TestAsOfArtifactAllocationsDoNotScaleWithRows(t *testing.T) {
	extra := func(keys int) float64 {
		snapshot, cut := asOfArtifactFixture(t, keys)
		payload := make([]byte, 0, DefaultSnapshotArtifactChunkBytes)
		export := func(asOf *AsOfReadCut) func() {
			return func() {
				if _, err := WriteSnapshotArtifact(io.Discard, snapshot, SnapshotArtifactOptions{
					PayloadBuffer: payload, AsOf: asOf,
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
		export(cut)() // index the undo once
		return testing.AllocsPerRun(20, export(cut)) - testing.AllocsPerRun(20, export(nil))
	}
	small, large := extra(8), extra(256)
	if large != small || large > 4 {
		t.Fatalf("rewind adds %.0f allocations at 8 keys and %.0f at 256, want the same fixed count <= 4", small, large)
	}
}

// BenchmarkWriteSnapshotArtifactAsOf compares the plain and rewound export
// of the same pinned group, half of whose rows changed above the cut.
func BenchmarkWriteSnapshotArtifactAsOf(b *testing.B) {
	snapshot, cut := asOfArtifactFixture(b, 256)
	for _, mode := range []struct {
		name string
		asOf *AsOfReadCut
	}{{"plain", nil}, {"rewound", cut}} {
		b.Run(mode.name, func(b *testing.B) {
			options := SnapshotArtifactOptions{
				PayloadBuffer: make([]byte, 0, DefaultSnapshotArtifactChunkBytes), AsOf: mode.asOf,
			}
			var err error
			artifactSink, err = WriteSnapshotArtifact(io.Discard, snapshot, options)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(artifactSink.PayloadBytes))
			b.ResetTimer()
			for b.Loop() {
				artifactSink, err = WriteSnapshotArtifact(io.Discard, snapshot, options)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

package distributedtxn

import "testing"

var dtxnSOTABenchSink uint64

func BenchmarkDTXNValidateAuthorityWitnesses15Pages(b *testing.B) {
	_, pages := buildManifest(b, 17_000)
	raw := appendManifestPages(nil, pages[:MaxManifestSegmentsPerCommand])
	seq, err := OpenManifestSegmentSequence(raw)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for range b.N {
		if err := seq.ValidateAuthorityWitnesses(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDTXNManifestSegmentMatchesTarget(b *testing.B) {
	_, pages := buildManifest(b, 17_000)
	want := manifestTarget(64)
	page := pages[0]
	b.ReportAllocs()
	b.SetBytes(int64(len(page)))
	b.ResetTimer()
	for range b.N {
		present, matches, err := ManifestSegmentMatchesTarget(page, 64, want)
		if err != nil || !present || !matches {
			b.Fatalf("got %v %v %v", present, matches, err)
		}
	}
}

func BenchmarkDTXNInteractiveCoordinatorDigest4(b *testing.B) {
	raw, err := AppendInteractiveCoordinator(nil, InteractiveCoordinatorRecord{
		ID: testID(), LeaseNanos: 1_000_000, ExpiryWall: 999, Participants: []uint64{1, 2, 3, 4},
	})
	if err != nil {
		b.Fatal(err)
	}
	view, err := OpenInteractiveCoordinator(raw)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var d Digest
	for range b.N {
		d = view.Digest()
	}
	dtxnSOTABenchSink = uint64(d[0])
}

func BenchmarkDTXNTargetDigestSmall(b *testing.B) {
	scopes := []IntentScope{{Start: 17, End: 18}, {Start: 91, End: 92}}
	mutation := make([]byte, 128)
	b.ReportAllocs()
	b.SetBytes(int64(len(mutation)))
	b.ResetTimer()
	var d Digest
	for range b.N {
		d = TargetDigest(20, scopes, mutation)
	}
	dtxnSOTABenchSink = uint64(d[0])
}

func BenchmarkDTXNScopeConflictLocked(b *testing.B) {
	j := &Journal{barrierBits: 20}
	for i := range uint32(128) {
		j.barrierIndex = append(j.barrierIndex, barrierScope{
			start: i * 16, end: i*16 + 4, id: testID(),
		})
	}
	j.barriers = len(j.barrierIndex)
	access := []IntentScope{{Start: 1000, End: 1001}, {Start: 2005, End: 2006}}
	b.ReportAllocs()
	b.ResetTimer()
	var hits uint64
	for range b.N {
		if j.scopeConflictLocked(20, access) {
			hits++
		}
	}
	dtxnSOTABenchSink = hits
}

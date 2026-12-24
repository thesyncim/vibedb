//go:build !norepl

package schemainstall

import (
	"testing"
)

func BenchmarkRecordCodecRoundTrip(b *testing.B) {
	rec := Record{
		State:    StatePrepared,
		Revision: 1,
		Request: Request{
			Operation:                  [32]byte{1},
			AllocationGeneration:       1,
			FromSchemaGeneration:       1,
			ToSchemaGeneration:         2,
			BundleBytes:                128,
			FromRelationManifestDigest: [32]byte{2},
			ToRelationManifestDigest:   [32]byte{3},
			ApplyContractDigest:        [32]byte{4},
			BundleDigest:               [32]byte{5},
		},
		Installation: [32]byte{6},
	}
	rec.Request.Group.ClusterID[0] = 1
	rec.Request.Group.ClusterIncarnation[0] = 2
	rec.Request.Group.TopologyRecoveryEpoch = 1
	rec.Request.Group.ShardIncarnation[0] = 3
	rec.Request.Group.GroupID[0] = 4

	buf := make([]byte, 0, recordBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		buf, err = appendRecord(buf[:0], rec)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = openRecord(buf); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRecordCodecZeroAllocs(t *testing.T) {
	rec := Record{
		State:    StatePrepared,
		Revision: 1,
		Request: Request{
			Operation:                  [32]byte{1},
			AllocationGeneration:       1,
			FromSchemaGeneration:       1,
			ToSchemaGeneration:         2,
			BundleBytes:                128,
			FromRelationManifestDigest: [32]byte{2},
			ToRelationManifestDigest:   [32]byte{3},
			ApplyContractDigest:        [32]byte{4},
			BundleDigest:               [32]byte{5},
		},
		Installation: [32]byte{6},
	}
	rec.Request.Group.ClusterID[0] = 1
	rec.Request.Group.ClusterIncarnation[0] = 2
	rec.Request.Group.TopologyRecoveryEpoch = 1
	rec.Request.Group.ShardIncarnation[0] = 3
	rec.Request.Group.GroupID[0] = 4
	buf := make([]byte, 0, recordBytes)
	if allocs := testing.AllocsPerRun(500, func() {
		var err error
		buf, err = appendRecord(buf[:0], rec)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = openRecord(buf); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("appendRecord+openRecord allocs = %.1f, want 0", allocs)
	}
}

package snapshottransfer

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/backupimage"
)

func TestExportPublishedArtifactBKI1AndZeroAllocs(t *testing.T) {
	// Test zero-alloc buffer pack/unpack using shared pooled 64 KiB codec.
	raw := bytes.Repeat([]byte(`{"id":42,"country":"PT","currency":"EUR","status":"ok","payload":"0123456789abcdef"}`+"\n"), 2048)
	packed := make([]byte, 0, len(raw)+4096)
	out := make([]byte, 0, len(raw))
	var stats backupimage.StreamStats
	var err error
	packed, stats, err = PackArtifactStreamBKI1Into(packed[:0], raw)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Ratio() < 5 {
		t.Fatalf("expected >=5x ratio, got %.2fx", stats.Ratio())
	}
	out, _, err = UnpackArtifactStreamBKI1Into(out[:0], packed)
	if err != nil || !bytes.Equal(out, raw) {
		t.Fatal("unpack round-trip mismatch")
	}
	if a := testing.AllocsPerRun(50, func() {
		var e error
		packed, _, e = PackArtifactStreamBKI1Into(packed[:0], raw)
		if e != nil {
			t.Fatal(e)
		}
		out, _, e = UnpackArtifactStreamBKI1Into(out[:0], packed)
		if e != nil {
			t.Fatal(e)
		}
	}); a != 0 {
		t.Fatalf("warm Pack/UnpackArtifactStreamBKI1Into allocs = %.2f, want 0", a)
	}

	// Fail-closed descriptor validation.
	var buf bytes.Buffer
	if _, err := ExportPublishedArtifactBKI1(context.Background(), nil, Descriptor{}, &buf, backupimage.Options{}); err == nil {
		t.Fatal("expected error for nil repository / invalid descriptor")
	}

	// Real published artifact streaming export round-trip.
	repo := openTestRepository(t, filepath.Join(t.TempDir(), "bki1-repo"))
	payload := bytesForTransferBudget(256 << 10)
	d := testDescriptor(payload)
	appendAll(t, repo, d, payload, 0)

	buf.Reset()
	expStats, err := ExportPublishedArtifactBKI1(context.Background(), repo, d, &buf, backupimage.Options{})
	if err != nil {
		t.Fatalf("ExportPublishedArtifactBKI1: %v", err)
	}
	if expStats.RawBytes != uint64(len(payload)) {
		t.Fatalf("RawBytes=%d want %d", expStats.RawBytes, len(payload))
	}
	decoded, _, err := UnpackArtifactStreamBKI1Into(nil, buf.Bytes())
	if err != nil || !bytes.Equal(decoded, payload) {
		t.Fatalf("exported BKI1 mismatch: err=%v len=%d/%d", err, len(decoded), len(payload))
	}

	// Cancelled context must fail closed.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	buf.Reset()
	if _, err := ExportPublishedArtifactBKI1(ctx, repo, d, &buf, backupimage.Options{}); err == nil {
		t.Fatal("expected canceled context error")
	}
}

func BenchmarkSnapshotTransferBKI1(b *testing.B) {
	descriptor, rawPayload := buildBenchReplicatedArtifact(b, 500, false)
	_, lz4Payload := buildBenchReplicatedArtifact(b, 500, true)
	packed := make([]byte, 0, len(rawPayload)+4096)
	var stats backupimage.StreamStats
	var err error
	packed, stats, err = PackArtifactStreamBKI1Into(packed[:0], rawPayload)
	if err != nil {
		b.Fatal(err)
	}
	out := make([]byte, 0, len(rawPayload))
	_ = descriptor
	b.Logf("500-doc artifact: uncompressed=%d B, legacy_replicatedstate_lz4=%d B, bki1=%d B (%.2fx vs raw, %.2fx vs legacy_lz4)",
		len(rawPayload), len(lz4Payload), len(packed), stats.Ratio(), float64(len(lz4Payload))/float64(len(packed)))

	b.Run("bki1_pack_raw_artifact", func(b *testing.B) {
		b.SetBytes(int64(len(rawPayload)))
		b.ReportAllocs()
		for b.Loop() {
			var e error
			packed, _, e = PackArtifactStreamBKI1Into(packed[:0], rawPayload)
			if e != nil {
				b.Fatal(e)
			}
		}
		b.ReportMetric(stats.Ratio(), "ratio")
	})
	b.Run("bki1_unpack_raw_artifact", func(b *testing.B) {
		b.SetBytes(int64(len(rawPayload)))
		b.ReportAllocs()
		for b.Loop() {
			var e error
			out, _, e = UnpackArtifactStreamBKI1Into(out[:0], packed)
			if e != nil {
				b.Fatal(e)
			}
		}
		b.ReportMetric(stats.Ratio(), "ratio")
	})
}

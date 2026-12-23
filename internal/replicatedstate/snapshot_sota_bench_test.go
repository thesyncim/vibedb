package replicatedstate

import (
	"bytes"
	"testing"
)

func BenchmarkSnapshotArtifactLZ4(b *testing.B) {
	_, snapshot := snapshotArtifactFixture(b)
	var raw bytes.Buffer
	payloadBuf := make([]byte, 0, DefaultSnapshotArtifactChunkBytes)
	manifest, err := WriteSnapshotArtifact(&raw, snapshot, SnapshotArtifactOptions{
		TargetChunkBytes: DefaultSnapshotArtifactChunkBytes,
		CompressLZ4:      true,
		PayloadBuffer:    payloadBuf,
	})
	if err != nil {
		b.Fatal(err)
	}
	encoded := raw.Bytes()

	b.Run("WriteLZ4", func(b *testing.B) {
		var dst bytes.Buffer
		dst.Grow(len(encoded))
		b.SetBytes(int64(len(encoded)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst.Reset()
			if _, err := WriteSnapshotArtifact(&dst, snapshot, SnapshotArtifactOptions{
				TargetChunkBytes: DefaultSnapshotArtifactChunkBytes,
				CompressLZ4:      true,
				PayloadBuffer:    payloadBuf,
			}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("VerifyLZ4", func(b *testing.B) {
		var rd bytes.Reader
		b.SetBytes(int64(len(encoded)))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			rd.Reset(encoded)
			got, err := VerifySnapshotArtifact(&rd, SnapshotArtifactCallbacks{
				PayloadBuffer: payloadBuf,
			})
			if err != nil || got.Digest != manifest.Digest {
				b.Fatal(got.Digest, err)
			}
		}
	})
}

func BenchmarkWriteSnapshotArtifactLZ4Large(b *testing.B) {
	_, snapshot := snapshotArtifactFixture(b)
	var raw bytes.Buffer
	payloadBuf := make([]byte, 0, DefaultSnapshotArtifactChunkBytes)
	if _, err := WriteSnapshotArtifact(&raw, snapshot, SnapshotArtifactOptions{
		TargetChunkBytes: DefaultSnapshotArtifactChunkBytes,
		CompressLZ4:      true,
		PayloadBuffer:    payloadBuf,
	}); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(raw.Len()))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		raw.Reset()
		if _, err := WriteSnapshotArtifact(&raw, snapshot, SnapshotArtifactOptions{
			TargetChunkBytes: DefaultSnapshotArtifactChunkBytes,
			CompressLZ4:      true,
			PayloadBuffer:    payloadBuf,
		}); err != nil {
			b.Fatal(err)
		}
	}
}

package rangesplit

import (
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store/durable"
)

func BenchmarkSourceCaptureNextTailEntry(b *testing.B) {
	capture, cursor, workspace, document := newSourceCaptureEncodedEntry(b)
	logicalBytes := len("row") + len(document)
	b.ReportAllocs()
	b.SetBytes(int64(logicalBytes))
	b.ResetTimer()
	for range b.N {
		if _, ok, err := capture.NextTailEntry(cursor, workspace); err != nil || !ok {
			b.Fatalf("read ok=%v err=%v", ok, err)
		}
	}
	reportSourceCaptureBytes(b, workspace, logicalBytes)
}

func BenchmarkSourceCaptureLiveRead(b *testing.B) {
	capture, cursor, workspace, document := newSourceCaptureEncodedEntry(b)
	logicalBytes := len("row") + len(document)
	binary.BigEndian.PutUint64(workspace.key[:], cursor.applied+1)
	b.ReportAllocs()
	b.SetBytes(int64(logicalBytes))
	b.ResetTimer()
	for range b.N {
		raw, found, err := capture.target.Table.AppendRaw(
			workspace.raw[:0], workspace.key[:],
		)
		if err != nil || !found {
			b.Fatalf("read found=%v err=%v", found, err)
		}
		workspace.raw = raw
	}
	reportSourceCaptureBytes(b, workspace, logicalBytes)
}

func BenchmarkSourceCaptureSnapshotRead(b *testing.B) {
	capture, cursor, workspace, document := newSourceCaptureEncodedEntry(b)
	logicalBytes := len("row") + len(document)
	binary.BigEndian.PutUint64(workspace.key[:], cursor.applied+1)
	var snapshot durable.Snapshot
	if err := capture.target.Table.SnapshotInto(&snapshot); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := snapshot.Close(); err != nil {
			b.Error(err)
		}
	})
	b.ReportAllocs()
	b.SetBytes(int64(logicalBytes))
	b.ResetTimer()
	for range b.N {
		raw, found, err := snapshot.AppendRaw(workspace.raw[:0], workspace.key[:])
		if err != nil || !found {
			b.Fatalf("read found=%v err=%v", found, err)
		}
		workspace.raw = raw
	}
	reportSourceCaptureBytes(b, workspace, logicalBytes)
}

func BenchmarkSourceCaptureDecodeEntry(b *testing.B) {
	capture, cursor, workspace, document := newSourceCaptureEncodedEntry(b)
	logicalBytes := len("row") + len(document)
	binary.BigEndian.PutUint64(workspace.key[:], cursor.applied+1)
	raw, found, err := capture.target.Table.AppendRaw(nil, workspace.key[:])
	if err != nil || !found {
		b.Fatalf("read found=%v err=%v", found, err)
	}
	if _, err := capture.decodeEntry(raw, workspace); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(logicalBytes))
	b.ResetTimer()
	for range b.N {
		if _, err := capture.decodeEntry(raw, workspace); err != nil {
			b.Fatal(err)
		}
	}
	reportSourceCaptureBytes(b, workspace, logicalBytes)
}

func BenchmarkSourceCaptureAppendHeader(b *testing.B) {
	capture, _, _, _ := newSourceCaptureEncodedEntry(b)
	state := replicatedstate.State{
		Applied:            capture.current.applied,
		LastTerm:           capture.current.term,
		LastEntryDigest:    capture.current.entryDigest,
		DataChainDigest:    capture.current.dataChainDigest,
		SnapshotBaseDigest: capture.base.BaseDigest,
		Binding: replicatedstate.Binding{
			OwnershipEpoch:  capture.current.ownershipEpoch,
			RoutingVersion:  capture.current.routingVersion,
			RouteGeneration: capture.current.routeGeneration,
		},
	}
	encodedBytes := sourceCaptureHeaderFixedBytes + len(capture.partitioner.collection)
	dst := make([]byte, 0, encodedBytes)
	b.Run("cold_workspace", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(encodedBytes))
		for range b.N {
			var workspace SourceCaptureWorkspace
			encoded, _, err := capture.appendHeader(dst[:0], state, &workspace)
			if err != nil || len(encoded) != encodedBytes {
				b.Fatalf("header bytes=%d err=%v", len(encoded), err)
			}
		}
	})
	b.Run("warm_workspace", func(b *testing.B) {
		var workspace SourceCaptureWorkspace
		if _, _, err := capture.appendHeader(dst[:0], state, &workspace); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.SetBytes(int64(encodedBytes))
		b.ResetTimer()
		for range b.N {
			encoded, _, err := capture.appendHeader(dst[:0], state, &workspace)
			if err != nil || len(encoded) != encodedBytes {
				b.Fatalf("header bytes=%d err=%v", len(encoded), err)
			}
		}
	})
}

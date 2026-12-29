package pitr

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

type countingGetStore struct {
	ObjectStore
	mu   sync.Mutex
	gets map[string]int
}

func (s *countingGetStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.gets[key]++
	s.mu.Unlock()
	return s.ObjectStore.Get(ctx, key)
}

func TestRestoreToPointInTimeSinglePassNoDoubleDownload(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryStore()
	archiver := NewArchiver(mem)
	binding := pitrTestMinimalBinding()
	baseTS := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC).UnixNano()

	var (
		prevSHA [32]byte
		segKeys []string
		lsn     uint64
		raftIdx uint64 = 1
	)
	enc := NewSegmentEncoder()
	for segID := uint64(1); segID <= 5; segID++ {
		enc.Reset(segID, prevSHA, DefaultCompression)
		for j := 0; j < 4; j++ {
			lsn++
			raftIdx++
			cmd := pitrTestMutationCommand(t, binding, 1, lsn,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("k-%03d", raftIdx)),
					Value: []byte(fmt.Sprintf("v-%03d", raftIdx)),
				})
			if err := enc.AppendRecord(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: baseTS + int64(lsn)*int64(time.Millisecond),
				Kind:              RecordPut,
				Key:               EntryKey("g1", raftIdx),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, sum, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		hdr, _, err := archiver.ArchiveWALSegment(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		segKeys = append(segKeys, walSegmentObjectKey(hdr.FirstLSN, hdr.LastLSN, hdr.SegmentID))
		prevSHA = sum
	}

	counting := &countingGetStore{ObjectStore: mem, gets: make(map[string]int)}
	outDir := filepath.Join(t.TempDir(), "single-pass-out")
	res, err := RestoreToPointInTime(ctx, counting, RestoreOptions{
		Group:     "g1",
		OutputDir: outDir,
	})
	if err != nil {
		t.Fatalf("RestoreToPointInTime(OutputDir): %v", err)
	}
	if res.Replay.AppliedCount != 20 || res.RestoredKeys != 20 {
		t.Fatalf("unexpected restore result: %+v", res)
	}
	for _, key := range segKeys {
		if got := counting.gets[key]; got != 1 {
			t.Fatalf("segment %q downloaded %d times, want 1 (single-pass OutputDir restore)", key, got)
		}
	}

	// Corrupt the last segment -> single-pass OutputDir restore MUST fail closed and leave no artifacts!
	rawLast, err := mem.Get(ctx, segKeys[len(segKeys)-1])
	if err != nil {
		t.Fatal(err)
	}
	corruptLast := append([]byte(nil), rawLast...)
	corruptLast[len(corruptLast)-1] ^= 0xFF
	if err := mem.Put(ctx, segKeys[len(segKeys)-1], corruptLast); err != nil {
		t.Fatal(err)
	}

	failOut := filepath.Join(t.TempDir(), "fail-closed-out")
	if _, err := RestoreToPointInTime(ctx, mem, RestoreOptions{
		Group:     "g1",
		OutputDir: failOut,
	}); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("corrupt last segment err = %v, want ErrCorrupted", err)
	}
	if _, statErr := os.Stat(failOut); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected failed OutputDir %q not to exist, statErr=%v", failOut, statErr)
	}
}

func TestRestoreToPointInTimeChunkedAndOver64MiB(t *testing.T) {
	t.Run("SmallChunkThresholdAndValidation", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		binding := pitrTestMinimalBinding()
		baseTS := time.Date(2026, 7, 1, 11, 0, 0, 0, time.UTC).UnixNano()

		enc := NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, DefaultCompression)
		const total = 24
		for i := uint64(1); i <= total; i++ {
			cmd := pitrTestMutationCommand(t, binding, 1, i,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("item/%04d", i)),
					Value: bytes.Repeat([]byte(fmt.Sprintf("val-%04d-", i)), 16),
				})
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: baseTS + int64(i)*int64(time.Millisecond),
				Kind:              RecordPut,
				Key:               EntryKey("g1", i+1),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}

		// Reject MaxOutputSegmentBytes exceeding decoder limit fail-closed.
		if _, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:                 "g1",
			OutputDir:             filepath.Join(t.TempDir(), "too-large"),
			MaxOutputSegmentBytes: DefaultMaxDecompressedSize + 1,
		}); !errors.Is(err, ErrInvalidTarget) {
			t.Fatalf("oversized MaxOutputSegmentBytes err = %v, want ErrInvalidTarget", err)
		}

		outDir := filepath.Join(t.TempDir(), "chunked-restore")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:                 "g1",
			OutputDir:             outDir,
			MaxOutputSegmentBytes: 1024,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(chunked): %v", err)
		}
		if res.ReplayedSegments < 3 || res.RestoredKeys != total {
			t.Fatalf("unexpected chunked restore result: segments=%d keys=%d", res.ReplayedSegments, res.RestoredKeys)
		}

		var decoded uint64
		hdrs, finalSum, err := NewSegmentDecoder().DecodeFile(res.ReplayedSegmentPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("replayed LSN=%d, want %d", rec.LSN, decoded)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(replayed.vpit): %v", err)
		}
		if len(hdrs) != res.ReplayedSegments || decoded != total {
			t.Fatalf("DecodeFile: hdrs=%d decoded=%d, want %d/%d", len(hdrs), decoded, res.ReplayedSegments, total)
		}
		if gotSHA := hex.EncodeToString(finalSum[:]); gotSHA != res.ReplayedSHA256 {
			t.Fatalf("ReplayedSHA256 mismatch: result=%s decoded=%s", res.ReplayedSHA256, gotSHA)
		}

		rawManifest, err := os.ReadFile(res.ManifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var manifest RestoreManifest
		if err := vibejson.Unmarshal(rawManifest, &manifest); err != nil {
			t.Fatal(err)
		}
		if manifest.ReplayedSegments != res.ReplayedSegments || manifest.ReplayedSHA256 != res.ReplayedSHA256 {
			t.Fatalf("manifest mismatch: %+v", manifest)
		}
	})

	t.Run("Over64MiBDefaultChunkCap", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		binding := pitrTestMinimalBinding()
		baseTS := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC).UnixNano()

		// Archive 70 entries of ~1 MiB each (~70 MiB total uncompressed > 64 MiB DefaultMaxDecompressedSize)
		// rotating across 4 keys so restored.vdb also exercises arena flushing & same-key coalescing.
		const (
			segs        = 10
			recsPerSeg  = 7
			totalRecs   = segs * recsPerSeg
			payloadSize = 1 << 20
		)
		valBuf := bytes.Repeat([]byte("R"), payloadSize)
		enc := NewSegmentEncoder()
		var prevSHA [32]byte
		var lsn uint64
		for s := uint64(1); s <= segs; s++ {
			enc.Reset(s, prevSHA, CompressionLZ4)
			for j := 0; j < recsPerSeg; j++ {
				lsn++
				tag := byte(lsn)
				valBuf[0] = tag
				valBuf[len(valBuf)-1] = ^tag
				keyName := fmt.Sprintf("hot-key-%d", lsn%4)
				cmd := pitrTestMutationCommand(t, binding, 1, lsn,
					replication.Mutation{Kind: replication.MutationPut, Key: []byte(keyName), Value: valBuf})
				if err := enc.AppendRecord(WALRecord{
					LSN:               lsn,
					TimestampUnixNano: baseTS + int64(lsn)*int64(time.Millisecond),
					Kind:              RecordPut,
					Key:               EntryKey("g-large", lsn+1),
					Value:             cmd,
				}); err != nil {
					t.Fatal(err)
				}
			}
			raw, sum, err := enc.Finalize()
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
				t.Fatal(err)
			}
			prevSHA = sum
		}

		outDir := filepath.Join(t.TempDir(), "restore-over-64mib")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:     "g-large",
			OutputDir: outDir,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(>64 MiB): %v", err)
		}
		if res.ReplayedSegments < 3 || res.Replay.AppliedCount != totalRecs || res.RestoredKeys != 4 {
			t.Fatalf("unexpected >64 MiB restore result: segments=%d applied=%d keys=%d",
				res.ReplayedSegments, res.Replay.AppliedCount, res.RestoredKeys)
		}

		// Default SegmentDecoder (64 MiB cap) MUST decode all >64 MiB cleanly!
		var (
			decoded           uint64
			totalUncompressed uint64
		)
		hdrs, finalSum, err := NewSegmentDecoder().DecodeFile(res.ReplayedSegmentPath, func(rec WALRecord) error {
			decoded++
			if rec.LSN != decoded {
				return fmt.Errorf("LSN=%d, want %d", rec.LSN, decoded)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("DecodeFile(>64 MiB replayed.vpit): %v", err)
		}
		if decoded != totalRecs || len(hdrs) != res.ReplayedSegments {
			t.Fatalf("decoded=%d hdrs=%d, want %d/%d", decoded, len(hdrs), totalRecs, res.ReplayedSegments)
		}
		if hex.EncodeToString(finalSum[:]) != res.ReplayedSHA256 {
			t.Fatalf("ReplayedSHA256 mismatch after >64 MiB decode")
		}
		for i, h := range hdrs {
			totalUncompressed += uint64(h.UncompressedLen)
			if int(h.UncompressedLen) > DefaultOutputSegmentBytes {
				t.Fatalf("chunk %d UncompressedLen=%d exceeds DefaultOutputSegmentBytes=%d",
					i, h.UncompressedLen, DefaultOutputSegmentBytes)
			}
		}
		if totalUncompressed <= DefaultMaxDecompressedSize {
			t.Fatalf("total uncompressed %d did not exceed DefaultMaxDecompressedSize %d",
				totalUncompressed, DefaultMaxDecompressedSize)
		}

		// Verify restored.vdb holds exact final values for all 4 rotating keys (LSNs 67..70).
		dbFile, err := os.OpenFile(res.RestoredDBPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dbFile.Close() }()
		col, err := durable.Open(dbFile, RestoredDBOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = col.Close() }()
		for lastLSN := uint64(totalRecs - 3); lastLSN <= totalRecs; lastLSN++ {
			k := []byte(fmt.Sprintf("hot-key-%d", lastLSN%4))
			got, found, err := col.AppendRaw(nil, k)
			if err != nil || !found || len(got) != payloadSize {
				t.Fatalf("key %q = (len=%d, found=%v, err=%v)", k, len(got), found, err)
			}
			tag := byte(lastLSN)
			if got[0] != tag || got[len(got)-1] != ^tag {
				t.Fatalf("key %q tag mismatch: got (%x,%x), want (%x,%x)", k, got[0], got[len(got)-1], tag, ^tag)
			}
		}
	})
}

func TestRestoreTableBatcherOrderingAcrossBoundaries(t *testing.T) {
	binding := pitrTestMinimalBinding()
	mkPut := func(seq uint64, k, v string) ArchivedEntry {
		return ArchivedEntry{
			Group: "g1", Index: seq, LSN: seq,
			Data: pitrTestMutationCommand(t, binding, 1, seq,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: []byte(v)}),
		}
	}
	mkDel := func(seq uint64, k string) ArchivedEntry {
		return ArchivedEntry{
			Group: "g1", Index: seq, LSN: seq,
			Data: pitrTestMutationCommand(t, binding, 1, seq,
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte(k)}),
		}
	}

	// Build a tricky sequence covering Put->Put->Delete->Put, Put->Delete, Delete->Put,
	// multi-mutation commands, and opaque entries across tiny batch limits (maxDocs=2, 3, 5).
	entries := []ArchivedEntry{
		mkPut(1, "alpha", "v1"),
		mkPut(2, "beta", "b1"),
		mkPut(3, "alpha", "v2"),       // overwrite across/within batch
		mkPut(4, "gamma", "g1"),       // triggers flush at maxDocs=2 or 3
		mkDel(5, "alpha"),             // delete key that may live on disk or in batch
		mkPut(6, "delta", "d1"),       // triggers flush
		mkPut(7, "alpha", "v3-final"), // re-insert after delete across batch boundary!
		mkDel(8, "beta"),              // delete key flushed in batch 1 -> must NOT survive
		mkDel(9, "never-existed"),     // delete absent key
		mkPut(10, "epsilon", "e1"),
		mkDel(11, "epsilon"), // put then delete -> must NOT survive
		{
			// Single command doing Put -> Delete -> Put on same key "zeta" + Delete "gamma"
			Group: "g1", Index: 12, LSN: 12,
			Data: pitrTestMutationCommand(t, binding, 1, 12,
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("zeta"), Value: []byte("z1")},
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("zeta")},
				replication.Mutation{Kind: replication.MutationPut, Key: []byte("zeta"), Value: []byte("z2")},
				replication.Mutation{Kind: replication.MutationDelete, Key: []byte("gamma")},
			),
		},
		{Group: "g1", Index: 13, LSN: 13, Data: []byte("opaque-raft-cmd")},
	}

	openTempCol := func(name string) (*durable.Table, func()) {
		f, col, err := openStagedRestoreDB(filepath.Join(t.TempDir(), name+".vdb"))
		if err != nil {
			t.Fatal(err)
		}
		return col, func() {
			_ = col.Close()
			_ = f.Close()
		}
	}

	// Build reference table via per-entry commits.
	refCol, closeRef := openTempCol("ref")
	defer closeRef()
	for _, e := range entries {
		if err := applyEntryToRestoredTable(refCol, e); err != nil {
			t.Fatalf("ref apply %d: %v", e.Index, err)
		}
	}

	// Verify batched replay matches reference identically for every tiny batch size!
	for _, tc := range []struct {
		name     string
		maxDocs  int
		maxBytes int
	}{
		{"MaxDocs1", 1, 16 << 20},
		{"MaxDocs2", 2, 16 << 20},
		{"MaxDocs3", 3, 16 << 20},
		{"SmallMaxBytes", 1024, 32},
		{"DefaultLimits", 1024, 16 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, closeCol := openTempCol(tc.name)
			defer closeCol()
			batcher := newRestoreTableBatcherWithLimits(col, tc.maxDocs, tc.maxBytes)
			for _, e := range entries {
				if err := batcher.ApplyEntry(e); err != nil {
					t.Fatalf("batcher ApplyEntry(%d): %v", e.Index, err)
				}
			}
			if err := batcher.Flush(); err != nil {
				t.Fatalf("batcher Flush: %v", err)
			}

			if col.Len() != refCol.Len() {
				t.Fatalf("Len=%d, want %d", col.Len(), refCol.Len())
			}
			checkKeys := [][]byte{
				[]byte("alpha"), []byte("beta"), []byte("gamma"), []byte("delta"),
				[]byte("epsilon"), []byte("zeta"), []byte("never-existed"), EntryKey("g1", 13),
			}
			for _, k := range checkKeys {
				gotV, gotOK, err := col.AppendRaw(nil, k)
				if err != nil {
					t.Fatalf("col.AppendRaw(%q): %v", k, err)
				}
				wantV, wantOK, err := refCol.AppendRaw(nil, k)
				if err != nil {
					t.Fatalf("refCol.AppendRaw(%q): %v", k, err)
				}
				if gotOK != wantOK || !bytes.Equal(gotV, wantV) {
					t.Fatalf("key %q: got (%q, %v), want (%q, %v)", k, gotV, gotOK, wantV, wantOK)
				}
			}
			if tc.name == "DefaultLimits" && batcher.flushCount != 1 {
				t.Fatalf("DefaultLimits flushCount = %d, want 1", batcher.flushCount)
			}
		})
	}

	// End-to-end RestoreToPointInTime crossing multiple 1024-doc MaxBatchDocuments boundaries (2500 entries).
	t.Run("EndToEndMultiBatch2500Entries", func(t *testing.T) {
		ctx := context.Background()
		store := NewMemoryStore()
		archiver := NewArchiver(store)
		baseTS := time.Date(2026, 7, 2, 10, 0, 0, 0, time.UTC).UnixNano()

		enc := NewSegmentEncoder()
		enc.Reset(1, [32]byte{}, DefaultCompression)
		const total = 2500
		expected := make(map[string]string, 1500)
		for i := uint64(1); i <= total; i++ {
			var mut replication.Mutation
			switch {
			case i%5 == 0:
				// Delete a previously written key across batch boundaries.
				targetKey := fmt.Sprintf("row-%04d", i-1)
				mut = replication.Mutation{Kind: replication.MutationDelete, Key: []byte(targetKey)}
				delete(expected, targetKey)
			case i%7 == 0:
				// Overwrite a hot key repeatedly across all 3 batches.
				hotKey := "hot-counter"
				val := fmt.Sprintf("v-%d", i)
				mut = replication.Mutation{Kind: replication.MutationPut, Key: []byte(hotKey), Value: []byte(val)}
				expected[hotKey] = val
			default:
				k := fmt.Sprintf("row-%04d", i)
				v := fmt.Sprintf("val-%04d", i)
				mut = replication.Mutation{Kind: replication.MutationPut, Key: []byte(k), Value: []byte(v)}
				expected[k] = v
			}
			cmd := pitrTestMutationCommand(t, binding, 1, i, mut)
			if err := enc.AppendRecord(WALRecord{
				LSN:               i,
				TimestampUnixNano: baseTS + int64(i)*int64(time.Microsecond),
				Kind:              RecordPut,
				Key:               EntryKey("g-batch", i+1),
				Value:             cmd,
			}); err != nil {
				t.Fatal(err)
			}
		}
		raw, _, err := enc.Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := archiver.ArchiveWALSegment(ctx, raw); err != nil {
			t.Fatal(err)
		}

		outDir := filepath.Join(t.TempDir(), "restore-2500")
		res, err := RestoreToPointInTime(ctx, store, RestoreOptions{
			Group:     "g-batch",
			OutputDir: outDir,
		})
		if err != nil {
			t.Fatalf("RestoreToPointInTime(2500): %v", err)
		}
		if res.Replay.AppliedCount != total || res.RestoredKeys != uint64(len(expected)) {
			t.Fatalf("result applied=%d keys=%d, want %d/%d", res.Replay.AppliedCount, res.RestoredKeys, total, len(expected))
		}

		dbFile, err := os.OpenFile(res.RestoredDBPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dbFile.Close() }()
		col, err := durable.Open(dbFile, RestoredDBOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = col.Close() }()
		for k, wantV := range expected {
			gotV, found, err := col.AppendRaw(nil, []byte(k))
			if err != nil || !found || string(gotV) != wantV {
				t.Fatalf("key %q: got (%q, %v, %v), want %q", k, gotV, found, err, wantV)
			}
		}
		// Spot-check deleted keys are absent.
		for i := 5; i <= total; i += 5 {
			k := fmt.Sprintf("row-%04d", i-1)
			if _, exists := expected[k]; !exists {
				if _, found, err := col.AppendRaw(nil, []byte(k)); err != nil || found {
					t.Fatalf("deleted key %q still present: found=%v err=%v", k, found, err)
				}
			}
		}
	})
}

func BenchmarkRestoreTableBatching(b *testing.B) {
	binding := pitrTestMinimalBinding()
	const numEntries = 500
	entries := make([]ArchivedEntry, numEntries)
	for i := 0; i < numEntries; i++ {
		seq := uint64(i + 1)
		entries[i] = ArchivedEntry{
			Group: "g-bench",
			Index: seq + 1,
			LSN:   seq,
			Data: pitrTestMutationCommand(b, binding, 1, seq,
				replication.Mutation{
					Kind:  replication.MutationPut,
					Key:   []byte(fmt.Sprintf("user/%06d", i)),
					Value: []byte(fmt.Sprintf(`{"id":%d,"status":"active","payload":"pitr-restore-benchmark"}`, i)),
				}),
		}
	}

	b.Run("PerEntryUpdate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			f, col, err := openStagedRestoreDB(filepath.Join(b.TempDir(), "per-entry.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			for _, e := range entries {
				if err := applyEntryToRestoredTable(col, e); err != nil {
					b.Fatal(err)
				}
			}
			if err := col.Flush(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = col.Close()
			_ = f.Close()
		}
	})

	b.Run("BatchedUpdate", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			f, col, err := openStagedRestoreDB(filepath.Join(b.TempDir(), "batched.vdb"))
			if err != nil {
				b.Fatal(err)
			}
			batcher := newRestoreTableBatcher(col)
			b.StartTimer()
			for _, e := range entries {
				if err := batcher.ApplyEntry(e); err != nil {
					b.Fatal(err)
				}
			}
			if err := batcher.Flush(); err != nil {
				b.Fatal(err)
			}
			if err := col.Flush(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = col.Close()
			_ = f.Close()
		}
	})
}

// The unbatched reference applies each entry in its own update.
func applyEntryToRestoredTable(col *durable.Table, entry ArchivedEntry) error {
	if len(entry.Data) == 0 {
		return nil
	}
	_, payload, cmd, ok := unwrapCommandPayload(entry.Data)
	if ok && cmd.Kind() == replication.CommandMutationBatch {
		if cmd.MutationCount() == 0 {
			return nil
		}
		return col.Update(func(batch *durable.WriteBatch) error {
			relBatches := cmd.RelationBatches()
			for relBatches.Next() {
				muts := relBatches.Batch().Mutations()
				for muts.Next() {
					m := muts.Mutation()
					switch m.Kind {
					case replication.MutationPut,
						replication.MutationPutIfAbsent,
						replication.MutationPutAbsent,
						replication.MutationPutPresent,
						replication.MutationPutAbsentOrEqual,
						replication.MutationPutDigestEqual:
						if err := batch.Put(m.Key, m.Value); err != nil {
							return err
						}
					case replication.MutationDelete,
						replication.MutationDeleteDigestEqual:
						if err := batch.Delete(m.Key); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})
	}
	// Non-mutation Raft command (or opaque archived command): preserve raw bytes under its entry key.
	return col.Update(func(batch *durable.WriteBatch) error {
		return batch.Put(EntryKey(entry.Group, entry.Index), payload)
	})
}

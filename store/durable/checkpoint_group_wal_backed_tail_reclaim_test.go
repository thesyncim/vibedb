package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func verifyWALBackedDirFiles(t *testing.T, dir string, names ...string) {
	t.Helper()
	for _, name := range names {
		f, err := os.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("open %s for Verify: %v", name, err)
		}
		if _, err := Verify(f); err != nil {
			_ = f.Close()
			t.Fatalf("Verify(%s): %v", name, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", name, err)
		}
	}
}

func fileSizeBytes(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%s): %v", path, err)
	}
	return info.Size()
}

func walBackedTailDoc(i int, payloadBytes int) []byte {
	// Use deterministic incompressible ASCII so each overflow document occupies
	// multi-quantum extents under transparent LZ4 overflow compression and grows
	// user.vjc past tailReclaimMinFileBytes.
	pad := deterministicIncompressibleASCII(uint64(i+1), payloadBytes)
	return []byte(fmt.Sprintf(`{"id":%d,"pad":"%s"}`, i, pad))
}

func TestCheckpointGroupWALBackedTailReclaimShrinksAfterBulkDelete(t *testing.T) {
	for _, tc := range []struct {
		name         string
		deleteStart  int
		deleteEnd    int
		totalKeys    int
		payloadBytes int
	}{
		{
			name:         "tail_prune_right_half",
			totalKeys:    180,
			deleteStart:  24,
			deleteEnd:    180,
			payloadBytes: 16 << 10,
		},
		{
			name:         "front_prune_left_half_relocates_tail",
			totalKeys:    160,
			deleteStart:  0,
			deleteEnd:    140,
			payloadBytes: 16 << 10,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
			members := []NamedCollection{
				{Name: "system", Collection: sysColl},
				{Name: "user", Collection: userColl},
			}
			limits := TxnLimits{MaxCollections: 4, MaxDocuments: 1024, MaxBytes: 16 << 20}

			applied := uint64(0)
			// Phase 1: Bulk insert ~2.6-3.0 MiB so user.vjc grows well above tailReclaimMinFileBytes.
			for start := 0; start < tc.totalKeys; start += 20 {
				end := min(start+20, tc.totalKeys)
				applied++
				idx := applied
				if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
					sb, err := db.CollectionHandle(sysColl)
					if err != nil {
						return err
					}
					ub, err := db.CollectionHandle(userColl)
					if err != nil {
						return err
					}
					var val [8]byte
					binary.LittleEndian.PutUint64(val[:], idx)
					if err := sb.Put([]byte("applied"), val[:]); err != nil {
						return err
					}
					for k := start; k < end; k++ {
						if err := ub.Put([]byte(fmt.Sprintf("key-%05d", k)), walBackedTailDoc(k, tc.payloadBytes)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					cleanup()
					t.Fatalf("insert batch %d: %v", idx, err)
				}
			}
			if err := group.Checkpoint(); err != nil {
				cleanup()
				t.Fatalf("Checkpoint after bulk insert: %v", err)
			}
			userPath := filepath.Join(dir, "user.vjc")
			peakBytes := fileSizeBytes(t, userPath)
			if peakBytes < 2<<20 {
				cleanup()
				t.Fatalf("peak user.vjc = %d bytes, want >= 2 MiB", peakBytes)
			}

			// Phase 2: Bulk delete (simulating range-split retained prune or bulk DELETE).
			for start := tc.deleteStart; start < tc.deleteEnd; start += 20 {
				end := min(start+20, tc.deleteEnd)
				applied++
				idx := applied
				if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
					sb, err := db.CollectionHandle(sysColl)
					if err != nil {
						return err
					}
					ub, err := db.CollectionHandle(userColl)
					if err != nil {
						return err
					}
					var val [8]byte
					binary.LittleEndian.PutUint64(val[:], idx)
					if err := sb.Put([]byte("applied"), val[:]); err != nil {
						return err
					}
					for k := start; k < end; k++ {
						if err := ub.Delete([]byte(fmt.Sprintf("key-%05d", k))); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					cleanup()
					t.Fatalf("delete batch %d: %v", idx, err)
				}
			}
			if err := group.Checkpoint(); err != nil {
				cleanup()
				t.Fatalf("Checkpoint after bulk delete: %v", err)
			}
			// For front-half delete with many surviving tail leaves, a few additional
			// steady checkpoints allow bounded O(1) relocation (4 leaves/pass) to pull
			// every surviving leaf down into low holes.
			for step := 0; step < 3 && fileSizeBytes(t, userPath) > peakBytes/2; step++ {
				applied++
				idx := applied
				if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
					sb, err := db.CollectionHandle(sysColl)
					if err != nil {
						return err
					}
					var val [8]byte
					binary.LittleEndian.PutUint64(val[:], idx)
					return sb.Put([]byte("applied"), val[:])
				}); err != nil {
					cleanup()
					t.Fatalf("post-delete checkpoint update %d: %v", step, err)
				}
				if err := group.Checkpoint(); err != nil {
					cleanup()
					t.Fatalf("post-delete Checkpoint %d: %v", step, err)
				}
			}

			shrunkBytes := fileSizeBytes(t, userPath)
			t.Logf("%s: user.vjc shrank from %d bytes (%.2f MiB) to %d bytes (%.2f MiB) [saved %.1f%%]",
				tc.name, peakBytes, float64(peakBytes)/(1<<20),
				shrunkBytes, float64(shrunkBytes)/(1<<20),
				100*float64(peakBytes-shrunkBytes)/float64(peakBytes))
			if shrunkBytes >= peakBytes/2 {
				cleanup()
				t.Fatalf("expected user.vjc to shrink by >50%% via ftruncate: peak=%d after=%d", peakBytes, shrunkBytes)
			}
			if got := userColl.exactRootProtectedFileEnd.Load(); got == 0 || int64(got) > shrunkBytes {
				cleanup()
				t.Fatalf("exactRootProtectedFileEnd = %d, file size = %d", got, shrunkBytes)
			}
			cleanup()

			// Phase 3: Reopen and verify every surviving key, every deleted key, and full Verify().
			verifyWALBackedDirFiles(t, dir, "system.vjc", "user.vjc")
			rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, dir, 4096)
			defer rclean()
			if rg.AppliedIndex() != applied || rg.CheckpointAppliedIndex() != applied {
				t.Fatalf("reopened applied=%d cert=%d, want %d", rg.AppliedIndex(), rg.CheckpointAppliedIndex(), applied)
			}
			wantSurviving := uint64(tc.totalKeys - (tc.deleteEnd - tc.deleteStart))
			if ru.Len() != wantSurviving {
				t.Fatalf("reopened user.Len() = %d, want %d", ru.Len(), wantSurviving)
			}
			for k := 0; k < tc.totalKeys; k++ {
				got, found, err := ru.AppendRaw(nil, []byte(fmt.Sprintf("key-%05d", k)))
				if err != nil {
					t.Fatalf("reopened AppendRaw(key-%05d): %v", k, err)
				}
				deleted := k >= tc.deleteStart && k < tc.deleteEnd
				if deleted {
					if found {
						t.Fatalf("deleted key-%05d reappeared after ftruncate+reopen", k)
					}
					continue
				}
				want := walBackedTailDoc(k, tc.payloadBytes)
				if !found || !bytes.Equal(got, want) {
					t.Fatalf("surviving key-%05d corrupted after ftruncate+reopen: found=%v len=%d wantLen=%d", k, found, len(got), len(want))
				}
			}
			gotApp, ok, err := rs.AppendRaw(nil, []byte("applied"))
			if err != nil || !ok || binary.LittleEndian.Uint64(gotApp) != applied {
				t.Fatalf("reopened system applied = (%x, %v, %v), want %d", gotApp, ok, err, applied)
			}
		})
	}
}

func TestCheckpointGroupWALBackedTailReclaimCrashBeforeAndAfterFloorAdvance(t *testing.T) {
	dir := t.TempDir()
	sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
	members := []NamedCollection{
		{Name: "system", Collection: sysColl},
		{Name: "user", Collection: userColl},
	}
	limits := TxnLimits{MaxCollections: 4, MaxDocuments: 1024, MaxBytes: 16 << 20}

	const totalKeys = 160
	const keepKeys = 20
	const payloadBytes = 16 << 10
	applied := uint64(0)

	// Cut 1: Insert 160 keys (~2.6 MiB) and checkpoint.
	for start := 0; start < totalKeys; start += 20 {
		end := min(start+20, totalKeys)
		applied++
		idx := applied
		if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
			sb, err := db.CollectionHandle(sysColl)
			if err != nil {
				return err
			}
			ub, err := db.CollectionHandle(userColl)
			if err != nil {
				return err
			}
			var val [8]byte
			binary.LittleEndian.PutUint64(val[:], idx)
			if err := sb.Put([]byte("applied"), val[:]); err != nil {
				return err
			}
			for k := start; k < end; k++ {
				if err := ub.Put([]byte(fmt.Sprintf("key-%05d", k)), walBackedTailDoc(k, payloadBytes)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			cleanup()
			t.Fatalf("insert batch %d: %v", idx, err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		cleanup()
		t.Fatalf("Checkpoint Cut 1: %v", err)
	}
	cut1Applied := applied
	userPath := filepath.Join(dir, "user.vjc")
	cut1FileSize := fileSizeBytes(t, userPath)
	cut1FloorGen := userColl.exactRootRecoveryFloor.Load()
	cut1ProtectedEnd := userColl.exactRootProtectedFileEnd.Load()
	if cut1FileSize < 2<<20 || cut1FloorGen == 0 || cut1ProtectedEnd == 0 {
		cleanup()
		t.Fatalf("Cut 1 baseline invalid: size=%d floor=%d protectedEnd=%d", cut1FileSize, cut1FloorGen, cut1ProtectedEnd)
	}

	// Cut 2: Delete keys [keepKeys, totalKeys).
	// Hold a read snapshot during the first Checkpoint so post-checkpoint tail
	// reclaim is vetoed while checkpoint.roots advances to Cut 2 (large FileEnd).
	// Then close the snapshot and locally trim user.vjc's FileEnd BEFORE
	// checkpoint.roots publishes the trimmed root, proving:
	//   1. ftruncate MUST NOT shrink user.vjc below cut2ProtectedEnd while
	//      checkpoint.roots still references cut2ProtectedEnd.
	//   2. Crashing right here and reopening from checkpoint.roots recovers Cut 2
	//      intact with zero corruption and passes Verify().
	snap, err := userColl.Snapshot()
	if err != nil {
		cleanup()
		t.Fatalf("Snapshot: %v", err)
	}
	for start := keepKeys; start < totalKeys; start += 20 {
		end := min(start+20, totalKeys)
		applied++
		idx := applied
		if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
			sb, err := db.CollectionHandle(sysColl)
			if err != nil {
				return err
			}
			ub, err := db.CollectionHandle(userColl)
			if err != nil {
				return err
			}
			var val [8]byte
			binary.LittleEndian.PutUint64(val[:], idx)
			if err := sb.Put([]byte("applied"), val[:]); err != nil {
				return err
			}
			for k := start; k < end; k++ {
				if err := ub.Delete([]byte(fmt.Sprintf("key-%05d", k))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = snap.Close()
			cleanup()
			t.Fatalf("delete batch %d: %v", idx, err)
		}
	}
	if err := group.Checkpoint(); err != nil {
		_ = snap.Close()
		cleanup()
		t.Fatalf("Checkpoint Cut 2 with active snapshot: %v", err)
	}
	// While snapshot is held, every Cut 1 key must remain readable through snap
	// and user.vjc must NOT have been truncated.
	if got := fileSizeBytes(t, userPath); got < cut1FileSize {
		_ = snap.Close()
		cleanup()
		t.Fatalf("user.vjc truncated while active snapshot held: before=%d after=%d", cut1FileSize, got)
	}
	for k := 0; k < totalKeys; k++ {
		got, found, err := snap.AppendRaw(nil, []byte(fmt.Sprintf("key-%05d", k)))
		if err != nil || !found || !bytes.Equal(got, walBackedTailDoc(k, payloadBytes)) {
			_ = snap.Close()
			cleanup()
			t.Fatalf("snapshot read key-%05d failed: found=%v err=%v", k, found, err)
		}
	}
	if err := snap.Close(); err != nil {
		cleanup()
		t.Fatalf("close snapshot: %v", err)
	}

	// Advance one relocation checkpoint while disabling post-checkpoint rounds
	// via a no-op hook so live routing/leaf pages move down to low offsets and
	// checkpoint.roots advances exactRootRecoveryFloor past their old high pages,
	// while FileEnd is still large (~3.3 MiB).
	defer func() { walBackedCheckpointAfterMemberFlushHook = nil }()
	walBackedCheckpointAfterMemberFlushHook = func(string) error { return nil }
	applied++
	relocIdx := applied
	if err := group.UpdateConsecutive(relocIdx, relocIdx, members, limits, func(db *DatabaseBatch) error {
		sb, err := db.CollectionHandle(sysColl)
		if err != nil {
			return err
		}
		ub, err := db.CollectionHandle(userColl)
		if err != nil {
			return err
		}
		var val [8]byte
		binary.LittleEndian.PutUint64(val[:], relocIdx)
		if err := sb.Put([]byte("applied"), val[:]); err != nil {
			return err
		}
		return ub.Put([]byte("key-00000"), walBackedTailDoc(0, payloadBytes))
	}); err != nil {
		cleanup()
		t.Fatalf("Cut 3 relocation update: %v", err)
	}
	if err := group.Checkpoint(); err != nil {
		cleanup()
		t.Fatalf("Checkpoint Cut 3: %v", err)
	}

	// Now inject a crash right after user.vjc flushes its tail-trimmed root
	// (lowering state.fileEnd and BOTH .vjc superblock slots) and right BEFORE
	// checkpoint.roots publishes the trimmed root!
	cut3Applied := applied
	cut3ProtectedEnd := userColl.exactRootProtectedFileEnd.Load()
	injectedCrash := fmt.Errorf("injected crash before checkpoint.roots publish")
	walBackedCheckpointAfterMemberFlushHook = func(memberName string) error {
		if memberName == "user" {
			return injectedCrash
		}
		return nil
	}
	applied++
	crashIdx := applied
	if err := group.UpdateConsecutive(crashIdx, crashIdx, members, limits, func(db *DatabaseBatch) error {
		sb, err := db.CollectionHandle(sysColl)
		if err != nil {
			return err
		}
		ub, err := db.CollectionHandle(userColl)
		if err != nil {
			return err
		}
		var val [8]byte
		binary.LittleEndian.PutUint64(val[:], crashIdx)
		if err := sb.Put([]byte("applied"), val[:]); err != nil {
			return err
		}
		return ub.Put([]byte("key-00001"), walBackedTailDoc(1, payloadBytes))
	}); err != nil {
		cleanup()
		t.Fatalf("Cut 4 pre-crash update: %v", err)
	}
	if err := group.Checkpoint(); err == nil {
		cleanup()
		t.Fatal("expected injected crash during Checkpoint Cut 4")
	}
	walBackedCheckpointAfterMemberFlushHook = nil

	userColl.writer.Lock()
	localTrimmedFileEnd := userColl.state.Load().fileEnd
	localMaxDurable := userColl.committer.MaxDurableFileEnd()
	userColl.writer.Unlock()

	if localTrimmedFileEnd >= cut3ProtectedEnd {
		cleanup()
		t.Fatalf("expected TrimTailFreeExtent to lower fileEnd below protectedEnd: local=%d protected=%d",
			localTrimmedFileEnd, cut3ProtectedEnd)
	}
	if gotSize := fileSizeBytes(t, userPath); uint64(gotSize) < cut3ProtectedEnd {
		cleanup()
		t.Fatalf("UNSAFE TRUNCATE BEFORE FLOOR ADVANCE: fileSize=%d < exactRootProtectedFileEnd=%d (localMaxDurable=%d)",
			gotSize, cut3ProtectedEnd, localMaxDurable)
	}

	// Copy the crashed directory BEFORE checkpoint.roots advanced past Cut 3.
	crashBeforeFloorDir := t.TempDir()
	copyDirFiles(t, dir, crashBeforeFloorDir)
	cleanup()

	// Phase A: Reopen crashBeforeFloorDir -> must recover Cut 3 from
	// checkpoint.roots with zero corruption and exact data integrity.
	{
		rs, ru, _, rg, rclean := reopenWALBackedTestGroup(t, crashBeforeFloorDir, 4096)
		if rg.AppliedIndex() != cut3Applied || rg.CheckpointAppliedIndex() != cut3Applied {
			rclean()
			t.Fatalf("crash-before-floor reopen applied=%d cert=%d, want %d", rg.AppliedIndex(), rg.CheckpointAppliedIndex(), cut3Applied)
		}
		if ru.Len() != keepKeys {
			rclean()
			t.Fatalf("crash-before-floor reopen user.Len()=%d, want %d", ru.Len(), keepKeys)
		}
		for k := 0; k < totalKeys; k++ {
			got, found, err := ru.AppendRaw(nil, []byte(fmt.Sprintf("key-%05d", k)))
			if err != nil {
				rclean()
				t.Fatalf("crash-before-floor key-%05d: %v", k, err)
			}
			if k < keepKeys {
				if !found || !bytes.Equal(got, walBackedTailDoc(k, payloadBytes)) {
					rclean()
					t.Fatalf("crash-before-floor surviving key-%05d corrupted", k)
				}
			} else if found {
				rclean()
				t.Fatalf("crash-before-floor deleted key-%05d reappeared", k)
			}
		}

		// Phase B: Replay Cut 4 and advance checkpoint.roots cleanly ->
		// exactRootProtectedFileEnd drops and ftruncate shrinks user.vjc!
		reopenedMembers := []NamedCollection{
			{Name: "system", Collection: rs},
			{Name: "user", Collection: ru},
		}
		if err := rg.UpdateConsecutive(crashIdx, crashIdx, reopenedMembers, limits, func(db *DatabaseBatch) error {
			sb, err := db.CollectionHandle(rs)
			if err != nil {
				return err
			}
			ub, err := db.CollectionHandle(ru)
			if err != nil {
				return err
			}
			var val [8]byte
			binary.LittleEndian.PutUint64(val[:], crashIdx)
			if err := sb.Put([]byte("applied"), val[:]); err != nil {
				return err
			}
			return ub.Put([]byte("key-00001"), walBackedTailDoc(1, payloadBytes))
		}); err != nil {
			rclean()
			t.Fatalf("reopened replay update: %v", err)
		}
		if err := rg.Checkpoint(); err != nil {
			rclean()
			t.Fatalf("reopened replay Checkpoint: %v", err)
		}
		crashUserPath := filepath.Join(crashBeforeFloorDir, "user.vjc")
		afterFloorSize := fileSizeBytes(t, crashUserPath)
		t.Logf("crash/reopen test: cut1Applied=%d cut1Size=%d cut3Protected=%d localTrimmed=%d afterFloorTruncate=%d",
			cut1Applied, cut1FileSize, cut3ProtectedEnd, localTrimmedFileEnd, afterFloorSize)
		if afterFloorSize >= cut1FileSize/2 {
			rclean()
			t.Fatalf("expected ftruncate after floor advance: cut1Size=%d afterFloorSize=%d", cut1FileSize, afterFloorSize)
		}
		rclean()
		verifyWALBackedDirFiles(t, crashBeforeFloorDir, "system.vjc", "user.vjc")
	}

	// Phase C: Reopen AFTER floor advance + ftruncate (both clean and with one
	// torn bank in checkpoint.roots).
	{
		_, ru, _, rg, rclean := reopenWALBackedTestGroup(t, crashBeforeFloorDir, 4096)
		if rg.AppliedIndex() != crashIdx || ru.Len() != keepKeys {
			rclean()
			t.Fatalf("crash-after-floor reopen applied=%d len=%d, want %d/%d", rg.AppliedIndex(), ru.Len(), crashIdx, keepKeys)
		}
		for k := 0; k < keepKeys; k++ {
			got, found, err := ru.AppendRaw(nil, []byte(fmt.Sprintf("key-%05d", k)))
			if err != nil || !found || !bytes.Equal(got, walBackedTailDoc(k, payloadBytes)) {
				rclean()
				t.Fatalf("crash-after-floor key-%05d mismatch: found=%v err=%v", k, found, err)
			}
		}
		rclean()
		verifyWALBackedDirFiles(t, crashBeforeFloorDir, "system.vjc", "user.vjc")
	}

	// Phase D: Torn bank 1 in checkpoint.roots after ftruncate -> bank 0 opens cleanly.
	tornDir := t.TempDir()
	copyDirFiles(t, crashBeforeFloorDir, tornDir)
	rvPath := filepath.Join(tornDir, ExactRootVectorFilename)
	rvBytes, err := os.ReadFile(rvPath)
	if err != nil {
		t.Fatalf("read checkpoint.roots: %v", err)
	}
	bankBytes, err := storeio.RootVectorBankBytes(2)
	if err != nil {
		t.Fatalf("RootVectorBankBytes: %v", err)
	}
	rvBytes[bankBytes+storeio.RootVectorBankHeaderBytes] ^= 0xFF
	if err := os.WriteFile(rvPath, rvBytes, 0o600); err != nil {
		t.Fatalf("write torn checkpoint.roots: %v", err)
	}
	{
		_, ru, _, rg, rclean := reopenWALBackedTestGroup(t, tornDir, 4096)
		if rg.AppliedIndex() != crashIdx || ru.Len() != keepKeys {
			rclean()
			t.Fatalf("torn-bank after ftruncate applied=%d len=%d, want %d/%d", rg.AppliedIndex(), ru.Len(), crashIdx, keepKeys)
		}
		rclean()
		verifyWALBackedDirFiles(t, tornDir, "system.vjc", "user.vjc")
	}
}

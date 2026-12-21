package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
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

// TestCheckpointGroupWALBackedBulkDeleteSpaceReused proves a WAL-backed
// member returns the space a bulk delete frees without relocating live
// leaves: deleting most of the table and inserting the same volume again
// leaves the file's allocation no larger than its first peak, and the
// reopened files verify.
func TestCheckpointGroupWALBackedBulkDeleteSpaceReused(t *testing.T) {
	const (
		totalKeys    = 160
		deleteEnd    = 140
		payloadBytes = 16 << 10
	)
	dir := t.TempDir()
	sysColl, userColl, _, group, cleanup := createWALBackedTestGroup(t, dir, 4096)
	defer cleanup()
	members := []NamedTable{{Name: "system", Table: sysColl}, {Name: "user", Table: userColl}}
	limits := TxnLimits{MaxTables: 4, MaxDocuments: 1024, MaxBytes: 16 << 20}
	applied := uint64(0)
	apply := func(first, end int, remove bool) {
		t.Helper()
		for start := first; start < end; start += 20 {
			stop := min(start+20, end)
			applied++
			idx := applied
			if err := group.UpdateConsecutive(idx, idx, members, limits, func(db *DatabaseBatch) error {
				sb, err := db.TableHandle(sysColl)
				if err != nil {
					return err
				}
				ub, err := db.TableHandle(userColl)
				if err != nil {
					return err
				}
				var val [8]byte
				binary.LittleEndian.PutUint64(val[:], idx)
				if err := sb.Put([]byte("applied"), val[:]); err != nil {
					return err
				}
				for k := start; k < stop; k++ {
					key := []byte(fmt.Sprintf("key-%05d", k))
					if remove {
						err = ub.Delete(key)
					} else {
						err = ub.Put(key, walBackedTailDoc(k, payloadBytes))
					}
					if err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("update %d: %v", idx, err)
			}
		}
		if err := group.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint at %d: %v", applied, err)
		}
	}
	userPath := filepath.Join(dir, "user.vjc")
	apply(0, totalKeys, false)
	peakSize, peakAlloc := fileSizeBytes(t, userPath), allocatedBytes(t, userPath)
	apply(0, deleteEnd, true)
	afterDelete := allocatedBytes(t, userPath)
	apply(totalKeys, totalKeys+deleteEnd, false)
	size, alloc := fileSizeBytes(t, userPath), allocatedBytes(t, userPath)
	t.Logf("user.vjc: peak %d B (%d allocated), after delete %d allocated, after reinsert %d B (%d allocated)",
		peakSize, peakAlloc, afterDelete, size, alloc)
	// Freed extents are hole-punched once no durable root names them, so the
	// allocated footprint is what a bulk delete must not grow; the apparent
	// size may stay sparse past it.
	if alloc > peakAlloc+peakAlloc/8 {
		t.Fatalf("reinsert grew user.vjc's allocation past its peak: %d allocated, peak %d",
			alloc, peakAlloc)
	}
	cleanup()

	verifyWALBackedDirFiles(t, dir, "system.vjc", "user.vjc")
	_, ru, _, rg, rclean := reopenWALBackedTestGroup(t, dir, 4096)
	defer rclean()
	if rg.AppliedIndex() != applied {
		t.Fatalf("reopened applied=%d, want %d", rg.AppliedIndex(), applied)
	}
	for k := 0; k < totalKeys+deleteEnd; k++ {
		got, found, err := ru.AppendRaw(nil, []byte(fmt.Sprintf("key-%05d", k)))
		if err != nil {
			t.Fatalf("AppendRaw(key-%05d): %v", k, err)
		}
		if k < deleteEnd {
			if found {
				t.Fatalf("deleted key-%05d reappeared", k)
			}
			continue
		}
		if !found || !bytes.Equal(got, walBackedTailDoc(k, payloadBytes)) {
			t.Fatalf("key-%05d: found=%v len=%d", k, found, len(got))
		}
	}
}

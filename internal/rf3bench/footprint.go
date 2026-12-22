package rf3bench

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
)

// Footprint is a filesystem cut for a set of benchmark storage roots.
// ApparentBytes is the sum of logical file lengths. AllocatedBytes is the
// blocks physically charged by the filesystem when the platform exposes the
// conventional Stat_t.Blocks field; otherwise it conservatively equals the
// apparent length. Directories and symlinks are not counted as data files.
type Footprint struct {
	ApparentBytes  uint64
	AllocatedBytes uint64
	Files          uint64
}

// DiskFootprintSample captures an exact categorized on-disk byte cut across all
// RF3 node data directories (.vjc, .rjournal, Raft WAL segments, checkpoints,
// and snapshots) on a soak sample tick.
type DiskFootprintSample struct {
	TotalBytes           uint64 `json:"total_bytes"`
	AllocatedBytes       uint64 `json:"allocated_bytes"`
	VJCBytes             uint64 `json:"vjc_bytes"`
	VJCFiles             int    `json:"vjc_files"`
	LargestVJCBytes      uint64 `json:"largest_vjc_bytes"`
	RecoveryJournalBytes uint64 `json:"recovery_journal_bytes"`
	RaftWALBytes         uint64 `json:"raft_wal_bytes"`
	CheckpointBytes      uint64 `json:"checkpoint_bytes"`
	SnapshotBytes        uint64 `json:"snapshot_bytes"`
	OtherBytes           uint64 `json:"other_bytes"`
	WALSegmentCount      int    `json:"wal_segment_count"`
	CheckpointFileCount  int    `json:"checkpoint_file_count"`
	FileCount            int    `json:"file_count"`
	LogicalDataBytes     uint64 `json:"logical_data_bytes"`
}

// MeasureClusterDiskFootprint walks each storage root (directory or regular
// file) without following symlinks and categorizes exact on-disk bytes across
// .vjc tables, .rjournal redo logs, Raft WAL segments, checkpoints, and
// snapshots. Transient ENOENT races from live compaction/GC are skipped cleanly.
func MeasureClusterDiskFootprint(roots ...string) (DiskFootprintSample, error) {
	if len(roots) == 0 {
		return DiskFootprintSample{}, errors.New("rf3bench: no storage roots")
	}
	var sample DiskFootprintSample
	addFile := func(path, name string, info fs.FileInfo) {
		if !info.Mode().IsRegular() {
			return
		}
		apparent := uint64(max(info.Size(), 0))
		allocated := allocatedFileBytes(info, apparent)
		sample.TotalBytes += apparent
		sample.AllocatedBytes += allocated
		sample.FileCount++

		switch {
		case strings.HasSuffix(name, ".rjournal"):
			sample.RecoveryJournalBytes += apparent
		case strings.HasSuffix(name, ".vjc"):
			sample.VJCBytes += apparent
			sample.VJCFiles++
			sample.LargestVJCBytes = max(sample.LargestVJCBytes, apparent)
		case (strings.HasPrefix(name, "segment-") && strings.HasSuffix(name, ".dat")) ||
			strings.HasSuffix(name, ".wal"):
			sample.RaftWALBytes += apparent
			sample.WALSegmentCount++
		case strings.HasSuffix(name, ".chk") || strings.HasPrefix(name, "catalog-checkpoint-"):
			sample.CheckpointBytes += apparent
			sample.CheckpointFileCount++
		case strings.HasSuffix(name, ".snap") ||
			strings.Contains(path, string(filepath.Separator)+"snapshots"+string(filepath.Separator)):
			sample.SnapshotBytes += apparent
		default:
			sample.OtherBytes += apparent
		}
	}

	for _, root := range roots {
		if root == "" {
			continue
		}
		rootInfo, err := os.Lstat(root)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return DiskFootprintSample{}, err
		}
		if rootInfo.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if rootInfo.Mode().IsRegular() {
			addFile(root, filepath.Base(root), rootInfo)
			continue
		}
		err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
				return nil
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				if errors.Is(infoErr, os.ErrNotExist) {
					return nil
				}
				return infoErr
			}
			addFile(path, entry.Name(), info)
			return nil
		})
		if err != nil {
			return DiskFootprintSample{}, err
		}
	}
	return sample, nil
}

// MeasureFootprint walks each exact storage root without following symlinks.
// It is intended for detached before/after benchmark cuts, not admission or a
// live storage accounting contract.
func MeasureFootprint(roots ...string) (Footprint, error) {
	if len(roots) == 0 {
		return Footprint{}, errors.New("rf3bench: no storage roots")
	}
	var footprint Footprint
	for _, root := range roots {
		if root == "" {
			return Footprint{}, errors.New("rf3bench: empty storage root")
		}
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			apparent := uint64(max(info.Size(), 0))
			footprint.Files++
			footprint.ApparentBytes += apparent
			footprint.AllocatedBytes += allocatedFileBytes(info, apparent)
			return nil
		})
		if err != nil {
			return Footprint{}, err
		}
	}
	return footprint, nil
}

func allocatedFileBytes(info fs.FileInfo, fallback uint64) uint64 {
	value := reflect.ValueOf(info.Sys())
	if !value.IsValid() {
		return fallback
	}
	if value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return fallback
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return fallback
	}
	blocks := value.FieldByName("Blocks")
	if !blocks.IsValid() {
		return fallback
	}
	var count uint64
	switch blocks.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if blocks.Int() < 0 {
			return fallback
		}
		count = uint64(blocks.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		count = blocks.Uint()
	default:
		return fallback
	}
	// POSIX stat reports st_blocks in 512-byte units, independently of the
	// filesystem's allocation unit or du display block size.
	return count * 512
}

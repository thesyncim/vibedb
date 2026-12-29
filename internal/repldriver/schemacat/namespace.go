package schemacat

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// EnsureTargetDirectory creates (if absent) and syncs TargetsDirectory under
// dataDir and returns its full path.
func EnsureTargetDirectory(dataDir string, catalogImageErr error) (string, error) {
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := EnsureNamespaceDirectory(root, TargetsDirectory, catalogImageErr); err != nil {
		return "", err
	}
	return filepath.Join(dataDir, TargetsDirectory), nil
}

// EnsureNamespaceDirectory creates name under root if absent, validates that it
// is a real directory (not a symlink), and syncs the root directory.
func EnsureNamespaceDirectory(root *os.Root, name string, catalogImageErr error) error {
	if err := root.Mkdir(name, 0o700); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := root.Lstat(name)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.Join(catalogImageErr, err)
	}
	return SyncNamespaceDirectory(root, ".")
}

// SyncNamespaceDirectory opens name under root, fsyncs it, and closes it.
func SyncNamespaceDirectory(root *os.Root, name string) error {
	file, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

type namespaceMove struct {
	from, to string
	info     os.FileInfo
}

// ActivateNamespace archives source relation files into SourcesDirectory and
// then promotes target relation files from TargetsDirectory into the serving
// directory using idempotent link/fence/unlink cuts while holding writer leases.
func ActivateNamespace(
	dataDir string,
	marker StageMarker,
	targets [][32]byte,
	lockWriter func(*os.File) error,
	faultHook func(string) error,
	catalogImageErr error,
) (resultErr error) {
	if len(marker.SourceStorages) == 0 || !slices.Equal(targets, marker.Storages) {
		return catalogImageErr
	}
	seen := make([][32]byte, 0, len(targets)+len(marker.SourceStorages))
	for _, list := range [][][32]byte{targets, marker.SourceStorages} {
		for _, id := range list {
			if id == ([32]byte{}) || slices.Contains(seen, id) {
				return catalogImageErr
			}
			seen = append(seen, id)
		}
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	for _, directory := range []string{TargetsDirectory, SourcesDirectory} {
		if err := EnsureNamespaceDirectory(root, directory, catalogImageErr); err != nil {
			return err
		}
	}
	moves := make([]namespaceMove, 0, 2*(len(targets)+len(marker.SourceStorages)))
	// Resolve the complete target set first. A missing source is allowed only
	// after every target name was promoted, when authorized drain may have run.
	promoted := true
	for _, id := range targets {
		base := hex.EncodeToString(id[:]) + ".vjc"
		for _, name := range []string{base + ".rjournal", base} {
			move, fromFound, toFound, err := inspectNamespaceMove(root,
				filepath.Join(TargetsDirectory, name), name, catalogImageErr)
			if err != nil || !fromFound && !toFound {
				return errors.Join(catalogImageErr, err)
			}
			promoted = promoted && !fromFound && toFound
			moves = append(moves, move)
		}
	}
	targetMoves := len(moves)
	for _, id := range marker.SourceStorages {
		base := hex.EncodeToString(id[:]) + ".vjc"
		for _, name := range []string{base + ".rjournal", base} {
			move, fromFound, toFound, err := inspectNamespaceMove(root,
				name, filepath.Join(SourcesDirectory, name), catalogImageErr)
			if err != nil || !fromFound && !toFound && !promoted {
				return errors.Join(catalogImageErr, err)
			}
			if fromFound || toFound {
				moves = append(moves, move)
			}
		}
	}
	for i := range moves {
		for j := 0; j < i; j++ {
			if os.SameFile(moves[i].info, moves[j].info) {
				return catalogImageErr
			}
		}
	}
	// Acquire the actual writer leases before moving any file. An old engine
	// or snapshot-pinned table must be fully closed, not merely fenced.
	// Keep the leases through all moves so no descriptor-derived journal path
	// can resolve to a different generation during publication.
	locked := make([]*os.File, 0, len(targets)+len(marker.SourceStorages))
	defer func() {
		for i := len(locked) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, storeio.UnlockWriter(locked[i]), locked[i].Close())
		}
	}()
	for _, move := range moves {
		if strings.HasSuffix(move.from, ".rjournal") {
			continue
		}
		name := move.from
		if _, err := root.Lstat(name); os.IsNotExist(err) {
			name = move.to
		}
		file, err := root.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		info, err := file.Stat()
		if err != nil || !os.SameFile(info, move.info) {
			return errors.Join(catalogImageErr, err, file.Close())
		}
		if err := lockWriter(file); err != nil {
			return errors.Join(err, file.Close())
		}
		locked = append(locked, file)
	}
	// Archive first; only then introduce target files into the fixed namespace.
	for _, interval := range [][]namespaceMove{moves[targetMoves:], moves[:targetMoves]} {
		for _, move := range interval {
			if err := moveNamespaceFile(root, move, faultHook, catalogImageErr); err != nil {
				return err
			}
		}
	}
	return nil
}

func inspectNamespaceMove(root *os.Root, from, to string, catalogImageErr error) (namespaceMove, bool, bool, error) {
	source, sourceErr := root.Lstat(from)
	target, targetErr := root.Lstat(to)
	if sourceErr != nil && !os.IsNotExist(sourceErr) || targetErr != nil && !os.IsNotExist(targetErr) {
		return namespaceMove{}, false, false, errors.Join(sourceErr, targetErr)
	}
	sourceFound, targetFound := sourceErr == nil, targetErr == nil
	if sourceFound && !source.Mode().IsRegular() || targetFound && !target.Mode().IsRegular() ||
		sourceFound && targetFound && !os.SameFile(source, target) {
		return namespaceMove{}, false, false, catalogImageErr
	}
	info := source
	if !sourceFound {
		info = target
	}
	return namespaceMove{from: from, to: to, info: info}, sourceFound, targetFound, nil
}

func moveNamespaceFile(root *os.Root, move namespaceMove, faultHook func(string) error, catalogImageErr error) error {
	current, sourceFound, targetFound, err := inspectNamespaceMove(root, move.from, move.to, catalogImageErr)
	if err != nil || current.info == nil || !os.SameFile(current.info, move.info) {
		return errors.Join(catalogImageErr, err)
	}
	if !targetFound {
		if err := root.Link(move.from, move.to); err != nil {
			return err // Link cannot overwrite another generation.
		}
		if faultHook != nil {
			if err := faultHook("linked"); err != nil {
				return errors.Join(durable.ErrCommitOutcomeUnknown, err)
			}
		}
	}
	// Fence even an already-linked retry before deleting its source name.
	if err := SyncNamespaceDirectory(root, filepath.Dir(move.to)); err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	if faultHook != nil {
		if err := faultHook("destination_fenced"); err != nil {
			return errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
	}
	if sourceFound {
		if err := root.Remove(move.from); err != nil {
			return errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
		if faultHook != nil {
			if err := faultHook("unlinked"); err != nil {
				return errors.Join(durable.ErrCommitOutcomeUnknown, err)
			}
		}
	}
	if err := SyncNamespaceDirectory(root, filepath.Dir(move.from)); err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	if faultHook != nil {
		if err := faultHook("source_fenced"); err != nil {
			return errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
	}
	return nil
}

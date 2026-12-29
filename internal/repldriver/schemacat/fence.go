package schemacat

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/store/durable"
)

// SyncDirectory invokes the optional test seam and then syncs path, joining
// durable.ErrCommitOutcomeUnknown on any failure.
func SyncDirectory(path string, syncDir, hook func(string) error) error {
	if hook != nil {
		if err := hook(path); err != nil {
			return errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
	}
	if err := syncDir(path); err != nil {
		return errors.Join(durable.ErrCommitOutcomeUnknown, err)
	}
	return nil
}

// FenceFiles re-fences immutable regular files and their parent directory
// before acknowledging a retry or selecting their authority.
func FenceFiles(directory string, catalogImageErr error, syncDir, hook func(string) error, names ...string) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range names {
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			return errors.Join(catalogImageErr, err)
		}
		file, err := root.Open(name)
		if err != nil {
			return err
		}
		opened, err := file.Stat()
		if err != nil || !os.SameFile(info, opened) {
			return errors.Join(catalogImageErr, err, file.Close())
		}
		err = errors.Join(file.Sync(), file.Close())
		if err != nil {
			return errors.Join(durable.ErrCommitOutcomeUnknown, err)
		}
	}
	return SyncDirectory(directory, syncDir, hook)
}

// FencePublishedCatalog fences the activation, stage-marker, target-catalog,
// and published catalog files unless a drained lineage is already selected.
func FencePublishedCatalog(
	path string,
	catalogImageErr error,
	selected func(string) (bool, error),
	syncDir, hook func(string) error,
) error {
	if isSelected, err := selected(path); err != nil || isSelected {
		return err
	}
	if err := FenceFiles(path+".tables", catalogImageErr, syncDir, hook,
		ActivationName, StageMarkerName, TargetCatalogName); err != nil {
		return err
	}
	return FenceFiles(filepath.Dir(path), catalogImageErr, syncDir, hook, filepath.Base(path))
}

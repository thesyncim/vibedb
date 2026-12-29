package raftstore

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// generationBuildLease is a zero-length per-family coordination inode. It is
// deliberately persistent: deleting a lock name while another process has it
// open can split contenders across two inodes. The full-size stage beside it is
// deterministic and is the only construction image a crashed builder can
// leave behind.
type generationBuildLease = pinnedFileLease

func (builder *GenerationBuilder) stageBase() string {
	return builder.candidateBase + ".stage"
}

func (builder *GenerationBuilder) buildLockBase() string {
	return generationFamilyPrefix(builder.familyID) + ".build.lock"
}

func (builder *GenerationBuilder) acquireBuildLease() (*generationBuildLease, error) {
	_, parentPath, _, root, directoryInfo, err := openNamespace(builder.logicalPath)
	if err != nil {
		return nil, err
	}
	lease := &pinnedFileLease{root: root}
	fail := func(cause error) (*generationBuildLease, error) {
		return nil, errors.Join(cause, lease.close())
	}
	if parentPath != builder.parentPath || builder.directoryInfo == nil ||
		!os.SameFile(builder.directoryInfo, directoryInfo) {
		return fail(ErrNamespaceChanged)
	}
	liveSource, err := root.Lstat(builder.base)
	if err != nil || !liveSource.Mode().IsRegular() ||
		!os.SameFile(liveSource, builder.sourceInfo) {
		return fail(fmt.Errorf("%w: generation source leaf changed", ErrNamespaceChanged))
	}
	file, err := root.OpenFile(builder.buildLockBase(), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fail(err)
	}
	lease.file = file
	if err := storeio.LockWriter(file); err != nil {
		return fail(errors.Join(ErrLocked, err))
	}
	lease.locked = true
	entry, statErr := root.Lstat(builder.buildLockBase())
	fileInfo, fileErr := file.Stat()
	if statErr != nil || fileErr != nil || !entry.Mode().IsRegular() ||
		!os.SameFile(entry, fileInfo) || fileInfo.Size() != 0 {
		return fail(errors.Join(ErrNamespaceChanged, statErr, fileErr))
	}
	return lease, nil
}

func (builder *GenerationBuilder) reclaimAbandonedStage() error {
	_, parentPath, _, root, directoryInfo, err := openNamespace(builder.logicalPath)
	if err != nil {
		return err
	}
	defer root.Close()
	if parentPath != builder.parentPath || builder.directoryInfo == nil ||
		!os.SameFile(builder.directoryInfo, directoryInfo) {
		return ErrNamespaceChanged
	}
	return reclaimPinnedStage(
		root, directoryInfo, builder.stageBase(), ErrGenerationConflict,
		syncPinnedDirectory, "WAL generation stage", false,
	)
}

func (builder *GenerationBuilder) createStage() (*Store, error) {
	options := builder.options
	options.random = rand.Reader
	bootstrap := Bootstrap{
		TopologyRecoveryEpoch: builder.header.topologyRecoveryEpoch,
		Snapshot:              builder.input.Snapshot,
	}
	image, err := prepareInitialWALImage(builder.header.identity, builder.key, bootstrap, options)
	if err != nil {
		return nil, err
	}

	_, parentPath, _, root, directoryInfo, err := openNamespace(builder.logicalPath)
	if err != nil {
		return nil, err
	}
	keepRoot := false
	defer func() {
		if !keepRoot {
			_ = root.Close()
		}
	}()
	if parentPath != builder.parentPath || builder.directoryInfo == nil ||
		!os.SameFile(builder.directoryInfo, directoryInfo) {
		return nil, ErrNamespaceChanged
	}
	liveSource, err := root.Lstat(builder.base)
	if err != nil || !liveSource.Mode().IsRegular() ||
		!os.SameFile(liveSource, builder.sourceInfo) {
		return nil, fmt.Errorf("%w: generation source leaf changed", ErrNamespaceChanged)
	}
	base := builder.stageBase()
	if _, err := root.Lstat(base); err == nil {
		return nil, fmt.Errorf("%w: WAL generation stage already exists", ErrGenerationConflict)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	file, err := root.OpenFile(base, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create WAL generation stage: %w", err)
	}
	createdInfo, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	createdName, err := root.Lstat(base)
	if err != nil || !createdName.Mode().IsRegular() ||
		!os.SameFile(createdName, createdInfo) {
		return nil, errors.Join(ErrNamespaceChanged, err, file.Close())
	}
	locked := false
	cleanup := func(cause error) error {
		if locked {
			cause = errors.Join(cause, storeio.UnlockWriter(file))
			locked = false
		}
		cause = errors.Join(cause, file.Close())
		entry, entryErr := root.Lstat(base)
		switch {
		case errors.Is(entryErr, os.ErrNotExist):
			return cause
		case entryErr != nil:
			return errors.Join(cause, entryErr)
		case !entry.Mode().IsRegular() || !os.SameFile(entry, createdInfo):
			return errors.Join(cause, ErrNamespaceChanged)
		}
		if removeErr := root.Remove(base); removeErr != nil {
			return errors.Join(cause, removeErr)
		}
		return errors.Join(cause, syncPinnedDirectory(root))
	}
	if err := storeio.LockWriter(file); err != nil {
		return nil, cleanup(errors.Join(ErrLocked, err))
	}
	locked = true
	if err := writeInitialWALStage(options.ops, file, image, false); err != nil {
		return nil, cleanup(err)
	}
	if err := proveNamedFile(
		root, builder.parentPath, builder.directoryInfo, base, file, options.maxFileBytes,
	); err != nil {
		return nil, cleanup(persistenceError("prove WAL generation stage", false, err))
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return nil, cleanup(err)
	}
	stage := &Store{
		path: filepath.Join(builder.parentPath, base), logicalPath: filepath.Join(builder.parentPath, base),
		parentPath: builder.parentPath, base: base, logicalBase: base,
		root: root, directoryInfo: directoryInfo, file: file, fileInfo: fileInfo,
		locked: true, options: options, header: image.header, current: image.current,
		image: bootstrapImage(bootstrap.Snapshot),
	}
	keepRoot = true
	return stage, nil
}

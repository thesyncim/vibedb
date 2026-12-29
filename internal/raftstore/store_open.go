package raftstore

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/storeio"
	"google.golang.org/protobuf/proto"
)

// Create builds and syncs a complete preallocated image under a unique sibling
// name, then atomically publishes it at path and syncs the parent directory.
func Create(path string, identity Identity, key Key, bootstrap Bootstrap, options Options) (*Store, error) {
	if !platformSupported() {
		return nil, ErrPlatformUnsupported
	}
	normalized, err := normalizeOptions(options)
	if err != nil {
		return nil, err
	}
	image, err := prepareInitialWALImage(identity, key, bootstrap, normalized)
	if err != nil {
		return nil, err
	}

	absPath, parentPath, base, root, directoryInfo, err := openNamespace(path)
	if err != nil {
		return nil, err
	}
	keepRoot := false
	defer func() {
		if !keepRoot {
			_ = root.Close()
		}
	}()
	familyID := generationFamilyID(base, identity)
	createLease, err := acquireWALCreateLease(
		root, directoryInfo, base,
	)
	if err != nil {
		return nil, err
	}
	defer createLease.close()
	familyBase := familyManifestBase(familyID)
	familyEntry, familyErr := root.Lstat(familyBase)
	if familyErr != nil && !errors.Is(familyErr, os.ErrNotExist) {
		return nil, familyErr
	}
	entry, entryErr := root.Lstat(base)
	if entryErr != nil && !errors.Is(entryErr, os.ErrNotExist) {
		return nil, entryErr
	}
	if familyErr == nil {
		if !familyEntry.Mode().IsRegular() {
			return nil, ErrNamespaceChanged
		}
		// The official manifest has its own lifetime writer lease. Release the
		// path-owned creation lease before entering that lock domain so Create
		// never retains cold namespace coordination while opening live state.
		if err := createLease.close(); err != nil {
			return nil, err
		}
		// Create is deliberately resumable. Once both official names exist,
		// strict Open plus an exact pristine-source check settles an outcome-
		// unknown return without inventing a second creation grammar.
		return openCreatedSource(path, identity, key, bootstrap, options)
	}
	if entryErr == nil {
		if !entry.Mode().IsRegular() {
			return nil, ErrNamespaceChanged
		}
		store, resumeErr := resumeCreatedSource(
			absPath, parentPath, base, root, directoryInfo,
			identity, key, bootstrap, normalized,
		)
		if resumeErr != nil {
			return nil, resumeErr
		}
		keepRoot = true
		return store, nil
	}
	tempName := walCreateStageBase(base)
	if err := reclaimPinnedStage(
		root, directoryInfo, tempName, ErrNamespaceChanged,
		normalized.ops.syncDirectory, "WAL creation stage", true,
	); err != nil {
		return nil, err
	}
	file, err := root.OpenFile(tempName, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create temporary WAL: %w", err)
	}
	locked := false
	published := false
	cleanup := func() {
		if locked {
			_ = storeio.UnlockWriter(file)
		}
		_ = file.Close()
		if !published {
			_ = root.Remove(tempName)
			_ = syncPinnedDirectory(root)
		}
	}
	if err := storeio.LockWriter(file); err != nil {
		cleanup()
		return nil, errors.Join(ErrLocked, err)
	}
	locked = true
	if err := writeInitialWALStage(normalized.ops, file, image, true); err != nil {
		cleanup()
		return nil, err
	}
	if err := proveNamedFile(root, parentPath, directoryInfo, tempName, file, normalized.maxFileBytes); err != nil {
		cleanup()
		return nil, persistenceError("prove temporary WAL namespace", false, err)
	}
	if _, err := root.Lstat(base); err == nil {
		cleanup()
		return nil, fmt.Errorf("%w: WAL path appeared during Create", ErrInvalid)
	} else if !errors.Is(err, os.ErrNotExist) {
		cleanup()
		return nil, err
	}
	published, err = publishPinnedLink(
		root, parentPath, directoryInfo, tempName, base, file, normalized.maxFileBytes,
		root.Link, normalized.ops.syncDirectory, nil, "WAL",
	)
	if err != nil {
		cleanup()
		return nil, err
	}
	fileInfo, err := file.Stat()
	if err != nil {
		cleanup()
		return nil, persistenceError("stat published WAL", true, err)
	}
	family, err := createFamilyManifest(
		root, parentPath, directoryInfo,
		familyState{
			slotGeneration: 1, phase: familyPhaseSource,
			familyID:           familyID,
			identityDigest:     generationIdentityDigest(identity),
			activeFileID:       image.header.fileID,
			activeHeaderDigest: image.header.headerDigest,
		},
		key, normalized,
	)
	if err != nil {
		cleanup()
		return nil, persistenceError("publish WAL family manifest", true, err)
	}
	store := &Store{
		path: absPath, logicalPath: absPath, parentPath: parentPath,
		base: base, logicalBase: base, root: root, directoryInfo: directoryInfo,
		file: file, fileInfo: fileInfo, locked: true, options: normalized, header: image.header,
		current: image.current, image: bootstrapImage(bootstrap.Snapshot), family: family,
		syncCount: 1,
	}
	keepRoot = true
	return store, nil
}

func openCreatedSource(
	path string,
	identity Identity,
	key Key,
	bootstrap Bootstrap,
	options Options,
) (*Store, error) {
	store, err := Open(
		path, identity, bootstrap.TopologyRecoveryEpoch, key, options,
	)
	if err != nil {
		return nil, err
	}
	store.lockMutation()
	exact := store.pristineCreatedSourceLocked(bootstrap)
	if exact {
		err = store.settleCreatedSourceLocked()
	}
	store.publishAdmissionLocked()
	store.publishReadSnapshotLocked()
	store.mu.Unlock()
	if !exact {
		return nil, errors.Join(ErrInvalid, store.Close())
	}
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return store, nil
}

type recoveredWAL struct {
	file          *os.File
	header        headerState
	current       currentState
	image         logImage
	generation    generationRecovery
	recoveredTorn bool
}

func (wal recoveredWAL) release(cause error) error {
	if wal.file == nil {
		return cause
	}
	cause = errors.Join(cause, storeio.UnlockWriter(wal.file))
	return errors.Join(cause, wal.file.Close())
}

func openAndRecoverWAL(
	root *os.Root,
	parentPath string,
	directoryInfo os.FileInfo,
	base string,
	expected Identity,
	key Key,
	options normalizedOptions,
) (recoveredWAL, error) {
	file, err := root.OpenFile(base, os.O_RDWR, 0)
	if err != nil {
		return recoveredWAL{}, err
	}
	wal := recoveredWAL{file: file}
	if err := storeio.LockWriter(file); err != nil {
		return recoveredWAL{}, errors.Join(errors.Join(ErrLocked, err), file.Close())
	}
	if err := proveNamedFile(root, parentPath, directoryInfo, base, file, options.maxFileBytes); err != nil {
		return recoveredWAL{}, wal.release(err)
	}
	staticBytes := make([]byte, StaticHeaderBytes)
	if _, err := file.ReadAt(staticBytes, 0); err != nil {
		return recoveredWAL{}, wal.release(fmt.Errorf("%w: read static header: %v", ErrCorrupt, err))
	}
	header, _, err := unmarshalStaticHeader(staticBytes, expected, key, options)
	if err != nil {
		return recoveredWAL{}, wal.release(err)
	}
	current, recoveredTorn, err := recoverCurrent(file, header, options)
	if err != nil {
		return recoveredWAL{}, wal.release(err)
	}
	image, generation, err := recoverRecords(file, &header, current, options)
	if err != nil {
		return recoveredWAL{}, wal.release(err)
	}
	current, image, err = recoverReadyTail(file, header, current, image, options)
	if err != nil {
		return recoveredWAL{}, wal.release(err)
	}
	wal.header = header
	wal.current = current
	wal.image = image
	wal.generation = generation
	wal.recoveredTorn = recoveredTorn
	return wal, nil
}

func proveFamilyAndWAL(
	root *os.Root,
	parentPath string,
	directoryInfo os.FileInfo,
	family *familyManifest,
	logicalBase string,
	file *os.File,
	maxFileBytes int64,
) error {
	if err := proveNamedSizedFile(
		root, parentPath, directoryInfo,
		family.base, family.file, familyManifestBytes,
	); err != nil {
		return err
	}
	return proveNamedFile(
		root, parentPath, directoryInfo,
		logicalBase, file, maxFileBytes,
	)
}

func resumeCreatedSource(
	absPath string,
	parentPath string,
	base string,
	root *os.Root,
	directoryInfo os.FileInfo,
	identity Identity,
	key Key,
	bootstrap Bootstrap,
	options normalizedOptions,
) (*Store, error) {
	wal, err := openAndRecoverWAL(root, parentPath, directoryInfo, base, identity, key, options)
	if err != nil {
		return nil, err
	}
	fileInfo, err := wal.file.Stat()
	if err != nil {
		return nil, wal.release(err)
	}
	store := &Store{
		path: absPath, logicalPath: absPath, parentPath: parentPath,
		base: base, logicalBase: base, root: root, directoryInfo: directoryInfo,
		file: wal.file, fileInfo: fileInfo, locked: true, options: options, header: wal.header,
		current: wal.current, image: wal.image, generation: wal.generation,
		recoveredTornSlot: wal.recoveredTorn, syncCount: 1,
	}
	if !store.pristineCreatedSourceLocked(bootstrap) {
		return nil, wal.release(ErrInvalid)
	}
	family, err := createFamilyManifest(
		root, parentPath, directoryInfo,
		familyState{
			slotGeneration: 1, phase: familyPhaseSource,
			familyID:           generationFamilyID(base, identity),
			identityDigest:     generationIdentityDigest(identity),
			activeFileID:       wal.header.fileID,
			activeHeaderDigest: wal.header.headerDigest,
		},
		key, options,
	)
	if err != nil {
		return nil, wal.release(persistenceError("resume WAL family manifest", true, err))
	}
	store.family = family
	store.readSnap.Store(nil)
	if err := store.settleCreatedSourceLocked(); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return store, nil
}

func inspectPinnedSameInode(root *os.Root, base string, expected os.FileInfo, conflictErr error) (bool, error) {
	entry, err := root.Lstat(base)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil || !entry.Mode().IsRegular() || expected == nil || !os.SameFile(entry, expected) {
		return false, errors.Join(conflictErr, err)
	}
	return true, nil
}

func (store *Store) settleCreatedSourceLocked() error {
	if store == nil || store.root == nil || store.file == nil || store.family == nil ||
		store.family.file == nil {
		return ErrClosed
	}
	// This barrier is unconditional: Create may be settling an earlier return
	// whose official family link landed but whose directory Sync failed.
	if err := store.options.ops.syncDirectory(store.root); err != nil {
		return persistenceError("settle WAL creation namespace", true, err)
	}
	if err := proveFamilyAndWAL(
		store.root, store.parentPath, store.directoryInfo,
		store.family, store.base, store.file, store.options.maxFileBytes,
	); err != nil {
		return err
	}
	stageBase := store.family.base + ".stage"
	present, err := inspectPinnedSameInode(store.root, stageBase, store.family.fileInfo, ErrNamespaceChanged)
	if err != nil {
		return err
	}
	if present {
		if err := store.root.Remove(stageBase); err != nil {
			return err
		}
		if err := store.options.ops.syncDirectory(store.root); err != nil {
			return persistenceError("settle WAL family stage removal", true, err)
		}
	}
	if err := store.reclaimCreateAliasLocked(); err != nil {
		return err
	}
	return proveFamilyAndWAL(
		store.root, store.parentPath, store.directoryInfo,
		store.family, store.base, store.file, store.options.maxFileBytes,
	)
}

func (store *Store) reclaimCreateAliasLocked() error {
	if store == nil || store.root == nil || store.file == nil || store.fileInfo == nil {
		return ErrClosed
	}
	return settleWALCreateStage(
		store.root, store.parentPath, store.directoryInfo, store.base,
		store.file, store.fileInfo, store.family, store.options,
	)
}

func settleWALCreateStage(
	root *os.Root,
	parentPath string,
	directoryInfo os.FileInfo,
	logicalBase string,
	file *os.File,
	fileInfo os.FileInfo,
	family *familyManifest,
	options normalizedOptions,
) error {
	if root == nil || directoryInfo == nil || file == nil || fileInfo == nil ||
		family == nil || family.file == nil {
		return ErrClosed
	}
	// This barrier is unconditional. A prior attempt may have removed the
	// deterministic alias but returned outcome-unknown from the following
	// directory Sync. Absence is not durable evidence until that barrier is
	// retried by a later source-phase Create/Open.
	if err := options.ops.syncDirectory(root); err != nil {
		return persistenceError("settle WAL creation publication", true, err)
	}
	tempName := walCreateStageBase(logicalBase)
	present, err := inspectPinnedSameInode(root, tempName, fileInfo, ErrNamespaceChanged)
	if err != nil {
		return err
	}
	if !present {
		return proveFamilyAndWAL(root, parentPath, directoryInfo, family, logicalBase, file, options.maxFileBytes)
	}
	// The surviving hard link witnesses an unsettled prior publication or
	// removal. Confirm both official names before dropping that witness.
	if err := proveFamilyAndWAL(root, parentPath, directoryInfo, family, logicalBase, file, options.maxFileBytes); err != nil {
		return err
	}
	if err := root.Remove(tempName); err != nil {
		return err
	}
	if err := options.ops.syncDirectory(root); err != nil {
		return persistenceError("reclaim WAL creation alias", true, err)
	}
	return proveFamilyAndWAL(root, parentPath, directoryInfo, family, logicalBase, file, options.maxFileBytes)
}

// inspectWALCreateStage permits an exact same-inode creation witness while the
// source remains authoritative. Ordinary source Open neither removes it nor
// pays a directory barrier: first-generation selection is the irrevocable
// boundary that must settle it before the source can lose its final link.
func inspectWALCreateStage(
	root *os.Root,
	fileInfo os.FileInfo,
	logicalBase string,
) error {
	if root == nil || fileInfo == nil || logicalBase == "" {
		return ErrClosed
	}
	_, err := inspectPinnedSameInode(root, walCreateStageBase(logicalBase), fileInfo, ErrNamespaceChanged)
	return err
}

func requireWALCreateStageAbsent(root *os.Root, logicalBase string) error {
	if root == nil || logicalBase == "" {
		return ErrClosed
	}
	_, err := root.Lstat(walCreateStageBase(logicalBase))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return errors.Join(ErrNamespaceChanged, err)
}

var walCreateNamespaceDomain = []byte("vibedb/raft-wal/create-namespace/fixed\x00")

func walCreateNamespaceID(logicalBase string) [16]byte {
	h := sha256.New()
	_, _ = h.Write(walCreateNamespaceDomain)
	var width [8]byte
	binary.LittleEndian.PutUint64(width[:], uint64(len(logicalBase)))
	_, _ = h.Write(width[:])
	_, _ = h.Write([]byte(logicalBase))
	var digest [sha256.Size]byte
	_ = h.Sum(digest[:0])
	var id [16]byte
	copy(id[:], digest[:len(id)])
	return id
}

func walCreateStageBase(logicalBase string) string {
	return generationFamilyPrefix(walCreateNamespaceID(logicalBase)) + ".create.stage"
}

func walCreateLockBase(logicalBase string) string {
	return generationFamilyPrefix(walCreateNamespaceID(logicalBase)) + ".create.lock"
}

type initialWALImage struct {
	staticHeader    []byte
	bootstrapRecord []byte
	currentBytes    []byte
	header          headerState
	current         currentState
	maxFileBytes    int64
}

func prepareInitialWALImage(
	identity Identity,
	key Key,
	bootstrap Bootstrap,
	options normalizedOptions,
) (initialWALImage, error) {
	staticHeader, header, err := marshalStaticHeader(identity, key, bootstrap, options)
	if err != nil {
		return initialWALImage{}, err
	}
	bootstrapPayload, _, err := marshalBootstrap(bootstrap, identity.MemberID)
	if err != nil {
		return initialWALImage{}, err
	}
	bootstrapRecord, bootstrapDigest, _, err := marshalRecord(
		recordKindBootstrap, 0, 1, 0, 0, header.headerDigest, bootstrapPayload, header, options,
	)
	if err != nil {
		return initialWALImage{}, err
	}
	if len(bootstrapRecord) > MaxSnapshotBaseRecordBytes {
		return initialWALImage{}, fmt.Errorf("%w: snapshot-base record %d exceeds reserved %d",
			ErrBounds, len(bootstrapRecord), MaxSnapshotBaseRecordBytes)
	}
	current := initialCurrent(header, int64(HeaderBytes+len(bootstrapRecord)), 1, bootstrapDigest)
	currentBytes, _, err := marshalCurrentSlot(current, 0, header)
	if err != nil {
		return initialWALImage{}, err
	}
	return initialWALImage{
		staticHeader: staticHeader, bootstrapRecord: bootstrapRecord, currentBytes: currentBytes,
		header: header, current: current, maxFileBytes: options.maxFileBytes,
	}, nil
}

func writeInitialWALStage(ops fileOps, file *os.File, image initialWALImage, syncFile bool) error {
	if err := ops.preallocate(file, image.maxFileBytes); err != nil {
		return persistenceError("preallocate", false, err)
	}
	if err := writeExactAt(ops, file, image.staticHeader, 0); err != nil {
		return persistenceError("write static header", false, err)
	}
	if err := writeExactAt(ops, file, image.bootstrapRecord, HeaderBytes); err != nil {
		return persistenceError("write bootstrap record", false, err)
	}
	if err := writeExactAt(ops, file, image.currentBytes, StaticHeaderBytes); err != nil {
		return persistenceError("write initial current slot", false, err)
	}
	if syncFile {
		if err := ops.sync(file); err != nil {
			return persistenceError("sync complete temporary WAL", false, err)
		}
	}
	return nil
}

func publishPinnedLink(
	root *os.Root,
	parentPath string,
	directoryInfo os.FileInfo,
	stageBase, finalBase string,
	file *os.File,
	expectedSize int64,
	link func(string, string) error,
	syncDir func(*os.Root) error,
	conflictErr error,
	label string,
) (published bool, err error) {
	if err := link(stageBase, finalBase); err != nil {
		entry, entryErr := root.Lstat(finalBase)
		fileInfo, fileErr := file.Stat()
		switch {
		case entryErr == nil && fileErr == nil && entry.Mode().IsRegular() && os.SameFile(entry, fileInfo):
			// The no-replace link landed despite the reported error.
		case errors.Is(entryErr, os.ErrNotExist) && fileErr == nil:
			return false, persistenceError("publish "+label, false, err)
		case entryErr == nil && fileErr == nil:
			if conflictErr != nil {
				return false, errors.Join(conflictErr, err)
			}
			return false, persistenceError("publish "+label, false, err)
		default:
			return true, persistenceError("settle "+label+" publication", true, errors.Join(err, entryErr, fileErr))
		}
	}
	if err := proveNamedSizedFile(root, parentPath, directoryInfo, finalBase, file, expectedSize); err != nil {
		return true, persistenceError("prove published "+label, true, err)
	}
	if err := syncDir(root); err != nil {
		return true, persistenceError("sync "+label+" directory", true, err)
	}
	if err := root.Remove(stageBase); err != nil {
		return true, persistenceError("remove "+label+" stage", true, err)
	}
	if err := syncDir(root); err != nil {
		return true, persistenceError("sync "+label+" stage removal", true, err)
	}
	if err := proveNamedSizedFile(root, parentPath, directoryInfo, finalBase, file, expectedSize); err != nil {
		return true, persistenceError("re-prove published "+label, true, err)
	}
	return true, nil
}

type pinnedFileLease struct {
	root   *os.Root
	file   *os.File
	locked bool
}

func (lease *pinnedFileLease) Close() error {
	if lease == nil {
		return nil
	}
	var err error
	if lease.locked {
		err = storeio.UnlockWriter(lease.file)
		lease.locked = false
	}
	if lease.file != nil {
		err = errors.Join(err, lease.file.Close())
		lease.file = nil
	}
	if lease.root != nil {
		err = errors.Join(err, lease.root.Close())
		lease.root = nil
	}
	return err
}

func (lease *pinnedFileLease) close() error { return lease.Close() }

func verifyPinnedDir(root *os.Root, directoryInfo os.FileInfo) error {
	info, err := root.Stat(".")
	if err != nil || directoryInfo == nil || !info.IsDir() || !os.SameFile(directoryInfo, info) {
		return errors.Join(ErrNamespaceChanged, err)
	}
	return nil
}

func acquireWALCreateLease(
	root *os.Root,
	directoryInfo os.FileInfo,
	logicalBase string,
) (*pinnedFileLease, error) {
	if root == nil || directoryInfo == nil || logicalBase == "" {
		return nil, ErrInvalid
	}
	base := walCreateLockBase(logicalBase)
	file, err := root.OpenFile(base, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	lease := &pinnedFileLease{file: file}
	fail := func(cause error) (*pinnedFileLease, error) {
		return nil, errors.Join(cause, lease.close())
	}
	if err := storeio.LockWriter(file); err != nil {
		return fail(errors.Join(ErrLocked, err))
	}
	lease.locked = true
	entry, entryErr := root.Lstat(base)
	fileInfo, fileErr := file.Stat()
	parentErr := verifyPinnedDir(root, directoryInfo)
	if entryErr != nil || fileErr != nil || parentErr != nil ||
		!entry.Mode().IsRegular() || !os.SameFile(entry, fileInfo) ||
		fileInfo.Size() != 0 {
		return fail(errors.Join(ErrNamespaceChanged, entryErr, fileErr, parentErr))
	}
	return lease, nil
}

func reclaimPinnedStage(
	root *os.Root,
	directoryInfo os.FileInfo,
	base string,
	conflictErr error,
	syncDir func(*os.Root) error,
	label string,
	preSync bool,
) error {
	if preSync {
		// Absence is reusable authority only after a parent barrier.
		if err := syncDir(root); err != nil {
			return persistenceError("settle "+label+" namespace", true, err)
		}
		if err := verifyPinnedDir(root, directoryInfo); err != nil {
			return err
		}
	}
	entry, err := root.Lstat(base)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		if preSync {
			return errors.Join(conflictErr, err)
		}
		return err
	}
	if !entry.Mode().IsRegular() {
		return conflictErr
	}
	file, err := root.OpenFile(base, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	locked := false
	defer func() {
		if locked {
			_ = storeio.UnlockWriter(file)
		}
		_ = file.Close()
	}()
	if err := storeio.LockWriter(file); err != nil {
		return errors.Join(ErrLocked, err)
	}
	locked = true
	if preSync {
		if err := verifyPinnedDir(root, directoryInfo); err != nil {
			return err
		}
	}
	pinned, entryErr := root.Lstat(base)
	fileInfo, fileErr := file.Stat()
	if entryErr != nil || fileErr != nil || !pinned.Mode().IsRegular() ||
		!os.SameFile(pinned, fileInfo) || (!preSync && !os.SameFile(entry, fileInfo)) {
		return errors.Join(ErrNamespaceChanged, entryErr, fileErr)
	}
	if err := root.Remove(base); err != nil {
		return err
	}
	if err := syncDir(root); err != nil {
		if preSync {
			return persistenceError("reclaim "+label, true, err)
		}
		return err
	}
	return nil
}

func (store *Store) pristineCreatedSourceLocked(bootstrap Bootstrap) bool {
	if store == nil || store.file == nil || store.family != nil &&
		(store.family.recoveredTorn || store.family.state.phase != familyPhaseSource) ||
		store.generation.present || store.recoveredTornSlot || store.begun ||
		store.current.generation != 1 || store.current.recordSequence != 1 ||
		store.current.currentIncarnation != 0 || store.current.retryPresent ||
		store.current.retry != (retryKey{}) || store.current.retryDigest != ([32]byte{}) ||
		store.current.chainDigest == ([32]byte{}) ||
		store.current.first != store.header.reference.index+1 ||
		store.current.last != store.header.reference.index ||
		store.current.snapshotID != store.header.reference.id ||
		store.current.snapshotIndex != store.header.reference.index ||
		store.current.snapshotTerm != store.header.reference.term ||
		store.current.snapshotSize != store.header.reference.size ||
		store.current.snapshotChunks != 1 ||
		store.current.snapshotDigest != store.header.reference.digest ||
		store.current.topologyRecoveryEpoch != bootstrap.TopologyRecoveryEpoch ||
		store.header.topologyRecoveryEpoch != bootstrap.TopologyRecoveryEpoch ||
		!proto.Equal(store.header.snapshot, bootstrap.Snapshot) {
		return false
	}
	want := bootstrapImage(bootstrap.Snapshot)
	return proto.Equal(store.current.hard, want.hard) &&
		proto.Equal(store.image.hard, want.hard) &&
		store.image.first == want.first && store.image.last == want.last &&
		store.image.baseTerm == want.baseTerm && len(store.image.entries) == 0 &&
		store.image.liveBytes == 0
}

// Open locks and recovers one existing WAL. The topology recovery epoch must
// exactly match the caller's independently trusted expectation before a handle
// is returned. Options are sealed into the static header and must exactly match
// those supplied to Create.
func Open(path string, expected Identity, expectedTopologyRecoveryEpoch uint64, key Key, options Options) (*Store, error) {
	if !platformSupported() {
		return nil, ErrPlatformUnsupported
	}
	if expectedTopologyRecoveryEpoch == 0 {
		return nil, fmt.Errorf("%w: zero expected topology recovery epoch", ErrInvalid)
	}
	normalized, err := normalizeOptions(options)
	if err != nil {
		return nil, err
	}
	if err := validateIdentity(expected); err != nil {
		return nil, err
	}
	if err := validateKey(key, false); err != nil {
		return nil, err
	}
	absPath, parentPath, base, root, directoryInfo, err := openNamespace(path)
	if err != nil {
		return nil, err
	}
	keepRoot := false
	defer func() {
		if !keepRoot {
			_ = root.Close()
		}
	}()
	logicalPath := absPath
	logicalBase := base
	family, selectedBase, err := openFamilyManifest(
		root, parentPath, directoryInfo, logicalBase, expected, key, normalized,
	)
	if err != nil {
		return nil, err
	}
	keepFamily := false
	defer func() {
		if !keepFamily && family != nil {
			_ = family.close()
		}
	}()
	store, err := openFamilySelectedStore(root, parentPath, directoryInfo, logicalPath,
		logicalBase, selectedBase, expected, expectedTopologyRecoveryEpoch, key, normalized, family)
	if err != nil {
		return nil, err
	}
	keepRoot = true
	keepFamily = true
	return store, nil
}

// openFamilySelectedStore borrows the already locked family and pinned root.
// Both cold Open and live selection adoption use the identical recovery and
// family authentication path. On failure only the new WAL file is released.
func openFamilySelectedStore(root *os.Root, parentPath string, directoryInfo os.FileInfo,
	logicalPath, logicalBase, base string, expected Identity, expectedTopologyRecoveryEpoch uint64,
	key Key, normalized normalizedOptions, family *familyManifest,
) (*Store, error) {
	absPath := filepath.Join(parentPath, base)
	entryInfo, err := root.Lstat(base)
	if err != nil {
		return nil, err
	}
	if !entryInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: WAL leaf is not a regular file", ErrNamespaceChanged)
	}
	wal, err := openAndRecoverWAL(root, parentPath, directoryInfo, base, expected, key, normalized)
	if err != nil {
		return nil, err
	}
	file, header, current, image, generation, recoveredTorn := wal.file, wal.header, wal.current, wal.image, wal.generation, wal.recoveredTorn
	cleanup := func(cause error) (*Store, error) {
		return nil, wal.release(cause)
	}
	if header.topologyRecoveryEpoch != expectedTopologyRecoveryEpoch {
		return cleanup(fmt.Errorf("%w: expected topology recovery epoch %d, sealed %d", ErrIdentityMismatch, expectedTopologyRecoveryEpoch, header.topologyRecoveryEpoch))
	}
	state := family.state
	switch state.phase {
	case familyPhaseSource:
		if generation.present || base != logicalBase || header.fileID != state.activeFileID ||
			header.headerDigest != state.activeHeaderDigest {
			return cleanup(fmt.Errorf("%w: WAL family source mismatch", ErrCorrupt))
		}
	case familyPhaseSelecting, familyPhaseActive:
		if !generation.present || generation.seal.familyID != state.familyID ||
			generation.seal.generation != state.activeGeneration ||
			generation.seal.bindingDigest != state.activeBindingDigest ||
			generation.seal.parentBindingDigest != state.parentBindingDigest ||
			header.fileID != state.activeFileID ||
			header.headerDigest != state.activeHeaderDigest ||
			generation.seal.sourceFileID != state.sourceFileID ||
			generation.seal.sourceChainDigest != state.sourceCutDigest ||
			generation.seal.snapshotBaseDigest != state.snapshotBaseDigest ||
			generation.seal.retentionCommitment != state.retentionCommitment ||
			(state.phase == familyPhaseActive && base != logicalBase) {
			return cleanup(fmt.Errorf("%w: WAL family selection mismatch", ErrCorrupt))
		}
	default:
		return cleanup(ErrCorrupt)
	}
	if state.phase == familyPhaseSource {
		if err := inspectWALCreateStage(root, entryInfo, logicalBase); err != nil {
			return cleanup(err)
		}
	} else if err := requireWALCreateStageAbsent(root, logicalBase); err != nil {
		return cleanup(err)
	}
	if err := normalized.ops.ensureAllocated(file, normalized.maxFileBytes); err != nil {
		return cleanup(persistenceError("restore physical WAL allocation", false, err))
	}
	if err := normalized.ops.sync(file); err != nil {
		return cleanup(persistenceError("sync restored WAL allocation", false, err))
	}
	if err := proveNamedFile(root, parentPath, directoryInfo, base, file, normalized.maxFileBytes); err != nil {
		return cleanup(err)
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return cleanup(err)
	}
	store := &Store{
		path: absPath, logicalPath: logicalPath, parentPath: parentPath,
		base: base, logicalBase: logicalBase, root: root, directoryInfo: directoryInfo,
		file: file, fileInfo: fileInfo, locked: true, options: normalized, header: header,
		current: current, image: image, generation: generation, recoveredTornSlot: recoveredTorn,
		family: family, activationPending: family != nil && family.state.phase == familyPhaseSelecting,
	}
	store.publishReadSnapshotLocked()
	return store, nil
}

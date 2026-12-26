package storeio

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"github.com/thesyncim/vibedb/internal/pageio"
)

// CreateTxnMarker mints a fresh decision log at path and returns it open only
// after the complete creation fence is durable.
func CreateTxnMarker(path string, opts TxnMarkerOptions) (*TxnMarker, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty decision log path", ErrInvalidWrite)
	}
	sourceDir, err := canonicalTxnMarkerDir(path)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(sourceDir)
	if err != nil {
		return nil, err
	}
	return createTxnMarkerInRoot(
		root, path, filepath.Base(path), sourceDir, opts, nil,
	)
}

// CreateTxnMarkerAt mints name through a child handle of root. The returned
// marker owns that child handle; the caller retains ownership of root.
func CreateTxnMarkerAt(
	root *os.Root, name string, opts TxnMarkerOptions,
) (*TxnMarker, error) {
	if root == nil || !validTxnMarkerName(name) {
		return nil, fmt.Errorf("%w: invalid decision log root or name", ErrInvalidWrite)
	}
	child, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	sourceDir := filepath.Clean(root.Name())
	return createTxnMarkerInRoot(
		child, filepath.Join(sourceDir, name), name, sourceDir, opts, nil,
	)
}

// CreateTxnMarkerAtRecoveryAnchor creates a clean marker through the ordinary
// exclusive-create and durability fence while retaining an authenticated
// logical marker identity. The caller must prove the anchor from an external
// recovery authority before this call.
func CreateTxnMarkerAtRecoveryAnchor(
	root *os.Root,
	name string,
	opts TxnMarkerOptions,
	anchor TxnMarkerRecoveryAnchor,
) (*TxnMarker, error) {
	if root == nil || !validTxnMarkerName(name) {
		return nil, fmt.Errorf("%w: invalid decision log root or name", ErrInvalidWrite)
	}
	if anchor.Epoch <= 1 {
		return nil, fmt.Errorf(
			"%w: recovery anchor epoch must exceed one", ErrInvalidWrite,
		)
	}
	child, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	sourceDir := filepath.Clean(root.Name())
	return createTxnMarkerInRoot(
		child, filepath.Join(sourceDir, name), name, sourceDir, opts, &anchor,
	)
}

func createTxnMarkerInRoot(
	root *os.Root,
	path string,
	name string,
	sourceDir string,
	opts TxnMarkerOptions,
	recoveryAnchor *TxnMarkerRecoveryAnchor,
) (*TxnMarker, error) {
	cleanupRoot := true
	defer func() {
		if cleanupRoot {
			_ = root.Close()
		}
	}()
	capacity, err := normalizeTxnMarkerOptionCapacity(opts, true)
	if err != nil {
		return nil, err
	}
	var header TxnMarkerHeader
	if recoveryAnchor != nil {
		header = TxnMarkerHeader{
			Format: TxnMarkerFormat, MarkerID: recoveryAnchor.MarkerID,
			Epoch: recoveryAnchor.Epoch, BaseSequence: recoveryAnchor.BaseSequence,
			Capacity: capacity, SealedCapacity: opts.SealedCapacity,
			PortableCapacity: opts.PortableCapacity, RecycleCount: 1,
		}
		if err := validateTxnMarkerHeader(header); err != nil {
			return nil, err
		}
	}

	file, sourceDirInfo, fileIdentity, err := openTxnMarkerEntry(
		root, name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600,
	)
	if err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
		}
	}()
	if recoveryAnchor == nil {
		if _, err := rand.Read(header.MarkerID[:]); err != nil {
			return nil, err
		}
		header.Format = TxnMarkerFormat
		header.Epoch = 1
		header.Capacity = capacity
		header.SealedCapacity = opts.SealedCapacity
		header.PortableCapacity = opts.PortableCapacity
		header.RecycleCount = 1
		if err := validateTxnMarkerHeader(header); err != nil {
			return nil, err
		}
	}

	total := int64(txnMarkerRegionStart) + int64(capacity)
	if opts.SealedCapacity {
		info, statErr := file.Stat()
		if statErr != nil {
			return nil, statErr
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, fmt.Errorf(
				"%w: sealed transaction marker create requires an empty regular file",
				ErrSealedCapacityMismatch,
			)
		}
		if err := allocateSealedFile(file, total, header.PortableCapacity); err != nil {
			return nil, fmt.Errorf("%w: allocate sealed transaction marker: %w", ErrSealedCapacityMismatch, err)
		}
	} else if err := txnMarkerPreallocate(file, total); err != nil {
		return nil, err
	}

	m, err := newTxnMarkerManager(
		file, root, path, sourceDir, sourceDirInfo, fileIdentity, header,
	)
	if err != nil {
		return nil, err
	}
	if err := m.writeHeaderFaultable(0, header); err != nil {
		return nil, err
	}
	if err := m.writeHeaderFaultable(1, header); err != nil {
		return nil, err
	}
	if err := runTxnMarkerCreateFileSync(file); err != nil {
		return nil, err
	}
	if err := runTxnMarkerCreateParentDirSync(root); err != nil {
		return nil, err
	}
	if header.SealedCapacity {
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, fmt.Errorf("%w: transaction marker after create sync: %w", ErrSealedCapacityMismatch, err)
		}
	}

	m.headerSlot = 0
	m.cursor = 0
	m.nextSequence = header.BaseSequence + 1
	m.directory = markerDirectory(root)
	cleanup = false
	cleanupRoot = false
	return m, nil
}

// OpenTxnMarker opens an existing decision log, selects the semantically valid
// header with the greatest recycle count, scans the live record prefix into
// TxnDecisions, and positions the append cursor at the first truncatable tail.
// A checksum-authenticated invalid header slot fails closed rather than falling
// back to an older epoch.
func OpenTxnMarker(path string, opts TxnMarkerOptions) (*TxnMarker, *TxnDecisions, error) {
	if path == "" {
		return nil, nil, fmt.Errorf("%w: empty decision log path", ErrInvalidWrite)
	}
	sourceDir, err := canonicalTxnMarkerDir(path)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(sourceDir)
	if err != nil {
		return nil, nil, err
	}
	return openTxnMarkerInRoot(
		root, path, filepath.Base(path), sourceDir, opts,
	)
}

// InspectTxnMarker scans a decision log without changing or qualifying its
// physical allocation. The returned inspection cannot mutate the marker.
func InspectTxnMarker(
	path string,
) (*TxnMarkerInspection, *TxnDecisions, error) {
	if path == "" {
		return nil, nil, fmt.Errorf("%w: empty decision log path", ErrInvalidWrite)
	}
	sourceDir, err := canonicalTxnMarkerDir(path)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(sourceDir)
	if err != nil {
		return nil, nil, err
	}
	file, sourceDirInfo, fileIdentity, err := openTxnMarkerEntry(
		root, filepath.Base(path), os.O_RDONLY, 0,
	)
	if err != nil {
		_ = root.Close()
		return nil, nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = root.Close()
		}
	}()
	header, selected, err := selectTxnMarkerHeader(file)
	if err != nil {
		return nil, nil, err
	}
	if header.SealedCapacity {
		total := int64(txnMarkerRegionStart) + int64(header.Capacity)
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, nil, fmt.Errorf("%w: transaction marker inspection: %w", ErrSealedCapacityMismatch, err)
		}
	}
	marker, err := newTxnMarkerManager(
		file, root, path, sourceDir, sourceDirInfo, fileIdentity, header,
	)
	if err != nil {
		return nil, nil, err
	}
	marker.headerSlot = uint32(selected)
	decisions := &TxnDecisions{}
	if err := marker.scanDecisions(decisions); err != nil {
		return nil, nil, err
	}
	cleanup = false
	return &TxnMarkerInspection{marker: marker}, decisions, nil
}

// OpenTxnMarkerAt opens name through a child handle of root. The returned
// marker owns that child handle; the caller retains ownership of root.
func OpenTxnMarkerAt(
	root *os.Root, name string, opts TxnMarkerOptions,
) (*TxnMarker, *TxnDecisions, error) {
	if root == nil || !validTxnMarkerName(name) {
		return nil, nil, fmt.Errorf(
			"%w: invalid decision log root or name", ErrInvalidWrite,
		)
	}
	child, err := root.OpenRoot(".")
	if err != nil {
		return nil, nil, err
	}
	sourceDir := filepath.Clean(root.Name())
	return openTxnMarkerInRoot(
		child, filepath.Join(sourceDir, name), name, sourceDir, opts,
	)
}

func openTxnMarkerInRoot(
	root *os.Root,
	path string,
	name string,
	sourceDir string,
	opts TxnMarkerOptions,
) (*TxnMarker, *TxnDecisions, error) {
	expectedCapacity, err := normalizeTxnMarkerOptionCapacity(opts, false)
	if err != nil {
		_ = root.Close()
		return nil, nil, err
	}
	file, sourceDirInfo, fileIdentity, err := openTxnMarkerEntry(
		root, name, os.O_RDWR, 0o600,
	)
	if err != nil {
		_ = root.Close()
		return nil, nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = root.Close()
		}
	}()

	header, selected, err := selectTxnMarkerHeader(file)
	if err != nil {
		return nil, nil, err
	}
	if (header.PortableCapacity && !opts.PortableCapacity) ||
		header.SealedCapacity != opts.SealedCapacity ||
		expectedCapacity != 0 && header.Capacity != expectedCapacity {
		return nil, nil, fmt.Errorf(
			"%w: transaction marker expected=%d sealed=%t actual=%d sealed=%t portable=%t allow-portable=%t",
			ErrSealedCapacityMismatch, expectedCapacity, opts.SealedCapacity,
			header.Capacity, header.SealedCapacity, header.PortableCapacity, opts.PortableCapacity,
		)
	}
	if header.SealedCapacity {
		total := int64(txnMarkerRegionStart) + int64(header.Capacity)
		info, statErr := file.Stat()
		if statErr != nil {
			return nil, nil, statErr
		}
		if !info.Mode().IsRegular() || info.Size() != total {
			return nil, nil, fmt.Errorf(
				"%w: transaction marker size=%d want=%d",
				ErrSealedCapacityMismatch, info.Size(), total,
			)
		}
		// The portable contract requires only the exact geometry checked above.
		// Reopen does not modify that file, so there is no new durability fence.
		if !header.PortableCapacity {
			if err := StrictlyAllocateFile(file, total); err != nil {
				return nil, nil, fmt.Errorf("%w: reprove transaction marker: %w", ErrSealedCapacityMismatch, err)
			}
			if err := strictAllocationDataSync(file); err != nil {
				return nil, nil, fmt.Errorf("%w: sync transaction marker allocation: %w", ErrSealedCapacityMismatch, err)
			}
			if err := requireExactRegularFileSize(file, total); err != nil {
				return nil, nil, fmt.Errorf("%w: transaction marker after allocation sync: %w", ErrSealedCapacityMismatch, err)
			}
		}
	}

	m, err := newTxnMarkerManager(
		file, root, path, sourceDir, sourceDirInfo, fileIdentity, header,
	)
	if err != nil {
		return nil, nil, err
	}
	m.headerSlot = uint32(selected)
	decisions := &TxnDecisions{}
	if err := m.scanDecisions(decisions); err != nil {
		return nil, nil, err
	}
	m.directory = markerDirectory(root)
	cleanup = false
	return m, decisions, nil
}

func selectTxnMarkerHeader(file *os.File) (TxnMarkerHeader, int, error) {
	var slots [txnMarkerHeaderSlots][TxnMarkerHeaderSize]byte
	selected := -1
	var header TxnMarkerHeader
	for slot := 0; slot < txnMarkerHeaderSlots; slot++ {
		off := int64(slot) * TxnMarkerHeaderSize
		if _, err := readFullAt(file, slots[slot][:], off); err != nil {
			return TxnMarkerHeader{}, -1, err
		}
		h, err := DecodeTxnMarkerHeader(slots[slot][:])
		if err != nil {
			if txnMarkerHeaderAuthenticated(slots[slot][:]) {
				return TxnMarkerHeader{}, -1, fmt.Errorf(
					"%w: authenticated invalid header slot %d: %v",
					ErrTxnMarkerCorrupt, slot, err,
				)
			}
			continue
		}
		if selected >= 0 && h.RecycleCount == header.RecycleCount && h != header {
			return TxnMarkerHeader{}, -1, fmt.Errorf(
				"%w: conflicting equal-count header slots",
				ErrTxnMarkerCorrupt,
			)
		}
		if selected < 0 || h.RecycleCount > header.RecycleCount {
			selected = slot
			header = h
		}
	}
	if selected < 0 {
		return TxnMarkerHeader{}, -1, ErrTxnMarkerNoValidHeader
	}
	return header, selected, nil
}

func normalizeTxnMarkerOptionCapacity(
	opts TxnMarkerOptions,
	creating bool,
) (uint64, error) {
	if opts.PortableCapacity && !opts.SealedCapacity {
		return 0, fmt.Errorf("%w: portable capacity requires sealed geometry", ErrSealedCapacityMismatch)
	}
	capacity := opts.Capacity
	if opts.SealedCapacity && capacity == 0 {
		return 0, fmt.Errorf("%w: sealed transaction marker requires an exact capacity", ErrSealedCapacityMismatch)
	}
	if capacity == 0 {
		if creating {
			return txnMarkerDefaultCapacityBytes, nil
		}
		return 0, nil
	}
	if capacity > TxnMarkerMaxCapacityBytes {
		return 0, fmt.Errorf("%w: capacity", ErrTxnMarkerCorrupt)
	}
	sector := uint64(TxnMarkerMinSectorSize)
	if remainder := capacity % sector; remainder != 0 {
		if opts.SealedCapacity {
			return 0, fmt.Errorf("%w: transaction marker capacity is not sector aligned", ErrSealedCapacityMismatch)
		}
		rounded, ok := checkedSizeAdd(
			capacity, sector-remainder, TxnMarkerMaxCapacityBytes,
		)
		if !ok {
			return 0, fmt.Errorf("%w: capacity", ErrTxnMarkerCorrupt)
		}
		capacity = rounded
	}
	return capacity, nil
}

func newTxnMarkerManager(
	file *os.File,
	root *os.Root,
	path string,
	sourceDir string,
	sourceDirInfo os.FileInfo,
	fileIdentity os.FileInfo,
	h TxnMarkerHeader,
) (*TxnMarker, error) {
	if file == nil || root == nil || fileIdentity == nil ||
		!fileIdentity.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: invalid transaction marker handle identity", ErrInvalidWrite)
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return nil, err
	}
	m := &TxnMarker{
		file:          file,
		root:          root,
		path:          path,
		fileIdentity:  fileIdentity,
		rawConn:       rawConn,
		sourceDir:     sourceDir,
		sourceDirInfo: sourceDirInfo,
		header:        h,
		scratch:       make([]byte, TxnMarkerHeaderSize),
		markerSync:    dataSync,
	}
	m.writeAt = file.WriteAt
	return m, nil
}

func openTxnMarkerEntry(
	root *os.Root, name string, flag int, perm os.FileMode,
) (*os.File, os.FileInfo, os.FileInfo, error) {
	dirInfo, err := root.Stat(".")
	if err != nil {
		return nil, nil, nil, err
	}
	creating := flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0
	var before os.FileInfo
	if !creating {
		before, err = root.Lstat(name)
		if err != nil {
			return nil, nil, nil, err
		}
		if !before.Mode().IsRegular() {
			return nil, nil, nil, fmt.Errorf(
				"%w: transaction log entry is not a regular non-symlink file",
				ErrInvalidWrite,
			)
		}
	}
	file, err := root.OpenFile(name, flag, perm)
	if err != nil {
		return nil, nil, nil, err
	}
	fileInfo, fileErr := file.Stat()
	entryInfo, entryErr := root.Lstat(name)
	stable := fileErr == nil && entryErr == nil &&
		fileInfo.Mode().IsRegular() && entryInfo.Mode().IsRegular() &&
		os.SameFile(fileInfo, entryInfo)
	if before != nil {
		stable = stable && os.SameFile(before, entryInfo)
	}
	if !stable {
		_ = file.Close()
		if fileErr != nil {
			return nil, nil, nil, fileErr
		}
		if entryErr != nil {
			return nil, nil, nil, entryErr
		}
		return nil, nil, nil, fmt.Errorf(
			"%w: transaction log entry is not a stable regular file",
			ErrInvalidWrite,
		)
	}
	return file, dirInfo, fileInfo, nil
}

func validTxnMarkerName(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name
}

func canonicalTxnMarkerDir(path string) (string, error) {
	dir, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return "", fmt.Errorf("vibedb: resolve transaction log directory: %w", err)
	}
	dir = filepath.Clean(dir)
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", fmt.Errorf("vibedb: resolve transaction log directory: %w", err)
	}
	return filepath.Clean(resolved), nil
}

// Header returns the value-only decision-log identity and geometry.
func (m *TxnMarker) Header() TxnMarkerHeader { return m.header }

// Path returns the filesystem path of the decision log.
func (m *TxnMarker) Path() string { return m.path }

// MatchesFileDirectory proves that file is still an entry in the same pinned
// physical directory as the open decision log.
func (m *TxnMarker) MatchesFileDirectory(file *os.File) (bool, error) {
	if m == nil || m.sourceDirInfo == nil || file == nil {
		return false, ErrInvalidWrite
	}
	if m.root != nil {
		if m.matchesTable(file) {
			return true, nil
		}
		fileName := file.Name()
		dirInfo, err := os.Stat(filepath.Dir(fileName))
		if err != nil {
			return false, err
		}
		if !os.SameFile(m.sourceDirInfo, dirInfo) {
			return false, nil
		}
		entryInfo, err := m.root.Lstat(filepath.Base(fileName))
		if err != nil {
			return false, err
		}
		if !entryInfo.Mode().IsRegular() {
			return false, nil
		}
		fileInfo, err := file.Stat()
		if err != nil {
			return false, err
		}
		return os.SameFile(fileInfo, entryInfo), nil
	}
	return matchesTxnMarkerDirectory(m.sourceDirInfo, file)
}

// SameFile reports whether other is another live handle to this exact marker
// entry. Directory identity alone is insufficient for a rescan because a
// different valid txn.vtm could be swapped into the same directory.
func (m *TxnMarker) SameFile(other *TxnMarker) (bool, error) {
	if m == nil || other == nil || m.file == nil || other.file == nil {
		return false, ErrInvalidWrite
	}
	left, err := m.file.Stat()
	if err != nil {
		return false, err
	}
	right, err := other.file.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(left, right), nil
}

// EntryCurrent proves that the live marker descriptor is still the exact
// regular, non-symlink txn.vtm entry under its pinned root.
func (m *TxnMarker) EntryCurrent() (bool, error) {
	if m == nil || m.file == nil || m.root == nil ||
		m.fileIdentity == nil || m.rawConn == nil {
		return false, ErrInvalidWrite
	}
	if err := m.rawConn.Control(txnMarkerRawConnControl); err != nil {
		return false, fmt.Errorf(
			"vibedb: transaction marker descriptor is closed: %w",
			errors.Join(os.ErrClosed, err),
		)
	}
	if m.matchesEntry(nil, filepath.Base(m.path)) {
		return true, nil
	}
	entryInfo, err := m.root.Lstat(filepath.Base(m.path))
	if err != nil {
		return false, err
	}
	return entryInfo.Mode().IsRegular() &&
		os.SameFile(m.fileIdentity, entryInfo), nil
}

func txnMarkerRawConnControl(uintptr) {}

// NextSequence reports the DCSN the next appended record will carry.
func (m *TxnMarker) NextSequence() uint64 { return m.nextSequence }

// Cursor reports the in-region byte offset of the next append.
func (m *TxnMarker) Cursor() uint64 { return m.cursor }

// FitsRetirement reports whether one target-retirement record can consume
// the next sequence and fit at the current cursor without recycling. It is a
// pure preflight used by catalog drop barriers so ordinary pressure remains a
// definite capacity condition rather than being misclassified as a failed
// positional append.
func (m *TxnMarker) FitsRetirement() bool {
	if m == nil || m.nextSequence == 0 {
		return false
	}
	padded, ok := checkedTxnRetirementPaddedSize()
	if !ok {
		return false
	}
	end, ok := checkedSizeAdd(m.cursor, uint64(padded), ^uint64(0))
	return ok && end <= m.header.Capacity
}

// Close closes the underlying decision-log file and its pinned directory.
func (m *TxnMarker) Close() error {
	if m == nil {
		return nil
	}
	var flushErr error
	if m.file != nil {
		flushErr = m.Flush()
	}
	file := m.file
	root := m.root
	m.file = nil
	m.fileIdentity = nil
	m.rawConn = nil
	m.root = nil
	var fileErr, rootErr error
	if file != nil {
		fileErr = file.Close()
	}
	if root != nil {
		rootErr = root.Close()
	}
	if m.directory != nil {
		rootErr = errors.Join(rootErr, m.directory.Close())
		m.directory = nil
	}
	return errors.Join(flushErr, fileErr, rootErr)
}

// Remove verifies the reserved entry against the open descriptor, closes the
// descriptor, unlinks through the retained root, and persists that unlink
// before releasing the root. It is the namespace-safe L4 residue-removal path.
func (m *TxnMarker) Remove() (err error) {
	if m == nil || m.file == nil || m.root == nil {
		return ErrInvalidWrite
	}
	defer func() {
		err = errors.Join(err, m.Close())
	}()
	current, err := m.EntryCurrent()
	if err != nil {
		return err
	}
	if !current {
		return fmt.Errorf(
			"%w: transaction log entry changed before removal", ErrInvalidWrite,
		)
	}
	name := filepath.Base(m.path)
	closeErr := m.closeFileHandle()
	if closeErr != nil {
		return closeErr
	}
	removeErr := m.root.Remove(name)
	var syncErr error
	if removeErr == nil {
		syncErr = syncTxnMarkerParentDir(m.root)
	}
	return errors.Join(removeErr, syncErr)
}

func (m *TxnMarker) closeFileHandle() error {
	if m == nil {
		return nil
	}
	file := m.file
	m.file = nil
	m.fileIdentity = nil
	m.rawConn = nil
	if file == nil {
		return nil
	}
	return file.Close()
}

func syncTxnMarkerParentDir(root *os.Root) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if root == nil {
		return ErrInvalidWrite
	}
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	syncErr := pageio.DataSync(directory)
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

package durable

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/scratchlease"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/pageio"
)

// ExactRootVectorFilename is the opt-in exact-root recovery sidecar.  The
// existing checkpoint.vgc certificate remains authoritative for production
// journal-backed apply; this file is only consulted by callers that explicitly
// select exact-root recovery.
const ExactRootVectorFilename = "checkpoint.roots"

// These aliases keep the durable owner API usable without making callers
// import the storage codec package merely to describe a cut or member image.
type RootVectorCut = storeio.RootVectorCut
type RootVectorSeed = storeio.RootVectorSeed
type RootVectorMember = storeio.RootVectorMember
type RootVector = storeio.RootVector
type RootVectorMemberFloor = storeio.RootVectorMemberFloor

var (
	ErrExactRootVectorClosed = errors.New("vibedb: exact-root vector checkpoint is closed")
	ErrExactRootVectorPath   = errors.New("vibedb: invalid exact-root vector path")
)

// ExactRootVectorCheckpoint owns the bounded two-bank sidecar.  Its mutex is
// process-local; the file's complete-bank checksum and independent Sync calls
// are the cross-crash authority.
type ExactRootVectorCheckpoint struct {
	mu           sync.Mutex
	file         *os.File
	fileInfo     os.FileInfo
	path         string
	memberCount  int
	bankBytes    int
	parentDirty  bool
	writerLocked bool
	closed       bool
	// bank and scratch are publish's own buffers, reused under mu, so a
	// checkpoint allocates nothing at any membership size. Banks up to an
	// image block encode into a pooled block instead of bank.
	bank    []byte
	scratch ExactRootVectorScratch
}

// OpenExactRootVectorCheckpoint opens or creates an exact-root sidecar.  A
// zero member count is allowed only for a new empty file; existing files always
// prove their member count from a complete bank before returning.
func OpenExactRootVectorCheckpoint(path string, memberCount int) (*ExactRootVectorCheckpoint, error) {
	return openExactRootVectorCheckpoint(path, memberCount, false)
}

func openExactRootVectorCheckpoint(path string, memberCount int, exclusive bool) (*ExactRootVectorCheckpoint, error) {
	if path == "" || filepath.Base(path) == "." || filepath.Base(path) == ".." {
		return nil, ErrExactRootVectorPath
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	path = absolute
	if memberCount < 0 || memberCount > storeio.RootVectorMaxMembers {
		return nil, fmt.Errorf("%w: member count %d", storeio.ErrRootVectorMember, memberCount)
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	created := err == nil
	if !exclusive && errors.Is(err, os.ErrExist) {
		file, err = os.OpenFile(path, os.O_RDWR, 0)
	}
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	entry, entryErr := os.Lstat(path)
	if entryErr != nil || !info.Mode().IsRegular() || !entry.Mode().IsRegular() ||
		!os.SameFile(info, entry) {
		_ = file.Close()
		if entryErr != nil {
			return nil, entryErr
		}
		return nil, fmt.Errorf("%w: sidecar entry identity", storeio.ErrRootVectorCorrupt)
	}
	if err := storeio.LockWriter(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	closeFile := func() {
		_ = storeio.UnlockWriter(file)
		_ = file.Close()
	}
	checkpoint := &ExactRootVectorCheckpoint{
		file: file, fileInfo: info, path: path, memberCount: memberCount,
		parentDirty: created || info.Size() == 0, writerLocked: true,
	}
	if info.Size() == 0 {
		return checkpoint, nil
	}
	minimumBank, _ := storeio.RootVectorBankBytes(1)
	maximumBank, _ := storeio.RootVectorBankBytes(storeio.RootVectorMaxMembers)
	if info.Size()%2 != 0 || info.Size() < 2*int64(minimumBank) ||
		info.Size() > 2*int64(maximumBank) {
		closeFile()
		return nil, fmt.Errorf("%w: file size %d", storeio.ErrRootVectorCorrupt, info.Size())
	}
	checkpoint.bankBytes = int(info.Size() / 2)
	if checkpoint.bankBytes%storeio.InlineSuperblockSize != 0 {
		closeFile()
		return nil, fmt.Errorf("%w: bank size %d", storeio.ErrRootVectorCorrupt, checkpoint.bankBytes)
	}
	if checkpoint.bankBytes < minimumBank || checkpoint.bankBytes > maximumBank {
		closeFile()
		return nil, fmt.Errorf("%w: bank size %d", storeio.ErrRootVectorCorrupt, checkpoint.bankBytes)
	}
	if memberCount != 0 {
		wantV1, sizeErr := storeio.RootVectorBankBytes(memberCount)
		wantV2, seedSizeErr := storeio.RootVectorSeedBankBytes(memberCount)
		if (sizeErr != nil || wantV1 != checkpoint.bankBytes) &&
			(seedSizeErr != nil || wantV2 != checkpoint.bankBytes) {
			closeFile()
			return nil, fmt.Errorf("%w: member count or bank size", storeio.ErrRootVectorMember)
		}
	} else {
		// Accept any geometry matching either format 1 or format 2; bank
		// decoding verifies the exact header format and member count.
		for _, headerBytes := range []int{storeio.RootVectorBankHeaderBytes, storeio.RootVectorSeedBankHeaderBytes} {
			candidate := (checkpoint.bankBytes - headerBytes) /
				(storeio.RootVectorMemberBytes + storeio.RootVectorRootBytes)
			if candidate <= 0 {
				continue
			}
			var candidateBytes int
			var sizeErr error
			if headerBytes == storeio.RootVectorSeedBankHeaderBytes {
				candidateBytes, sizeErr = storeio.RootVectorSeedBankBytes(candidate)
			} else {
				candidateBytes, sizeErr = storeio.RootVectorBankBytes(candidate)
			}
			if sizeErr == nil && candidateBytes == checkpoint.bankBytes {
				checkpoint.memberCount = 0
				return checkpoint, nil
			}
		}
		closeFile()
		return nil, fmt.Errorf("%w: unrecognized bank geometry", storeio.ErrRootVectorCorrupt)
	}
	return checkpoint, nil
}

// ReadExactRootVector returns the newest complete vector of an existing
// exact-root sidecar without claiming its writer lock, so a process that owns
// the sidecar through a live checkpoint group can still validate against it.
// Publish writes each bank whole and selection is by checksum, so a read that
// overlaps a publish selects the previous or the next complete vector.
func ReadExactRootVector(path string) (RootVector, error) {
	if path == "" || filepath.Base(path) == "." || filepath.Base(path) == ".." {
		return RootVector{}, ErrExactRootVectorPath
	}
	file, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return RootVector{}, err
	}
	defer file.Close()
	size, err := verifyRootVectorEntry(file, path, nil)
	if err != nil {
		return RootVector{}, err
	}
	if size == 0 {
		return RootVector{}, storeio.ErrRootVectorMissing
	}
	minimumBank, _ := storeio.RootVectorBankBytes(1)
	maximumBank, _ := storeio.RootVectorBankBytes(storeio.RootVectorMaxMembers)
	bankBytes := size / 2
	if size%2 != 0 || bankBytes < int64(minimumBank) || bankBytes > int64(maximumBank) ||
		bankBytes%storeio.InlineSuperblockSize != 0 {
		return RootVector{}, fmt.Errorf("%w: file size %d", storeio.ErrRootVectorCorrupt, size)
	}
	scratch := borrowRootReader()
	defer scratch.release()
	vector, _, _, _, err := scratch.readPair(file, int(bankBytes), false)
	vector.Members = slices.Clone(vector.Members)
	return vector, err
}

// ExactRootVectorScratch reuses bank bytes and decoded roots. Its zero value
// is ready to use. Do not copy it after first use or use it concurrently.
type ExactRootVectorScratch struct {
	banks    []byte
	decoded  storeio.RootVectorScratch
	outgoing []RootVectorMember
}

var rootReaders scratchlease.Pool[ExactRootVectorScratch]

func borrowRootReader() *ExactRootVectorScratch {
	if s := rootReaders.Get(); s != nil {
		return s
	}
	return new(ExactRootVectorScratch)
}

func (s *ExactRootVectorScratch) release() {
	// Keep the shared pool bounded to small memberships. Explicit callers
	// can reuse storage up to the format maximum without involving the pool.
	if cap(s.banks) <= imageblock.Size && cap(s.outgoing) < imageblock.Size/(2*storeio.RootVectorRootBytes) {
		rootReaders.Put(s)
	}
}

// Keep the read contiguous for observers racing a checkpoint.
func (s *ExactRootVectorScratch) readPair(file *os.File, bankBytes int, inspect bool) (RootVector, []RootVectorMemberFloor, int, bool, error) {
	size := 2 * bankBytes
	if cap(s.banks) < size {
		s.banks = make([]byte, size)
	}
	banks := s.banks[:size]
	if err := readFullAt(file, banks, 0); err != nil {
		return RootVector{}, nil, -1, false, err
	}
	if inspect {
		return s.decoded.Inspect(banks[:bankBytes], banks[bankBytes:])
	}
	vector, slot, err := s.decoded.Select(banks[:bankBytes], banks[bankBytes:])
	return vector, nil, slot, false, err
}

// Path returns the sidecar path.

// Close releases the sidecar descriptor. It is safe to call repeatedly.
func (c *ExactRootVectorCheckpoint) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.file == nil {
		return nil
	}
	var unlockErr error
	if c.writerLocked {
		unlockErr = storeio.UnlockWriter(c.file)
		c.writerLocked = false
	}
	err := errors.Join(unlockErr, c.file.Close())
	c.file = nil
	c.fileInfo = nil
	return err
}

// Read selects the newest complete compatible bank and returns the retained
// generation floor for every member across all still-selectable banks.
func (c *ExactRootVectorCheckpoint) Read() (RootVector, []RootVectorMemberFloor, error) {
	scratch := borrowRootReader()
	defer scratch.release()
	v, floors, err := c.ReadInto(scratch)
	v.Members = slices.Clone(v.Members)
	return v, slices.Clone(floors), err
}

// ReadInto validates the same banks as Read. The returned members and floors
// are valid until scratch is reused. Use Read for independently owned results.
func (c *ExactRootVectorCheckpoint) ReadInto(scratch *ExactRootVectorScratch) (RootVector, []RootVectorMemberFloor, error) {
	if c == nil {
		return RootVector{}, nil, ErrExactRootVectorClosed
	}
	if scratch == nil {
		return RootVector{}, nil, errors.New("vibedb: nil exact-root scratch")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v, floors, _, _, err := c.readSelectedLocked(scratch)
	return v, floors, err
}

// Publish captures a complete vector in both banks. The first write leaves the
// previous complete bank untouched; the second write is the same vector at the
// next sequence. If power fails after either write, SelectRootVectorBanks still
// returns one complete coherent vector and floors remain conservative.
func (c *ExactRootVectorCheckpoint) Publish(vector RootVector) error {
	return c.publish(vector, 1, false)
}

// A replacement file continues the sequence of the checkpoint it supersedes.
// Only a new checkpoint lineage starts at one.
func (c *ExactRootVectorCheckpoint) publish(vector RootVector, initialSequence uint64, staging bool) error {
	if c == nil {
		return ErrExactRootVectorClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.file == nil {
		return ErrExactRootVectorClosed
	}
	if initialSequence == 0 || initialSequence == ^uint64(0) {
		return storeio.ErrRootVectorSequence
	}
	bankBytes, err := storeio.RootVectorBankBytesForVector(vector)
	if err != nil {
		return err
	}
	// Validate before touching the file. Reuse this buffer for both synchronous
	// writes, including the first bank of a new or replacement checkpoint.
	vector.Sequence = initialSequence
	var buf []byte
	if bankBytes <= imageblock.Size {
		block := imageblock.Borrow()
		defer block.Release()
		buf = block[:bankBytes]
	} else {
		if cap(c.bank) < bankBytes {
			c.bank = make([]byte, bankBytes)
		}
		buf = c.bank[:bankBytes]
	}
	buf, err = storeio.EncodeRootVectorBank(buf, vector)
	if err != nil {
		return err
	}
	if c.memberCount != 0 && c.memberCount != len(vector.Members) {
		return fmt.Errorf("%w: expected=%d got=%d", storeio.ErrRootVectorMember, c.memberCount, len(vector.Members))
	}
	if c.bankBytes != 0 && c.bankBytes != bankBytes {
		return fmt.Errorf("%w: bank geometry", storeio.ErrRootVectorMember)
	}
	if staging {
		return c.stageReplacementLocked(vector, buf)
	}
	if c.bankBytes == 0 {
		return c.writeInitialBanksLocked(vector, buf)
	}
	current, _, currentSlot, converged, err := c.readSelectedLocked(&c.scratch)
	if err != nil {
		if !errors.Is(err, storeio.ErrRootVectorMissing) {
			return err
		}
		empty, emptyErr := c.zeroFilledLocked()
		if emptyErr != nil {
			return emptyErr
		}
		if !empty {
			return err
		}
		c.parentDirty = true
		return c.writeInitialBanksLocked(vector, buf)
	}
	if !storeio.RootVectorSameIdentity(current, vector) {
		return storeio.ErrRootVectorIdentity
	}
	if storeio.RootVectorSameContent(current, vector) && converged {
		return nil
	}
	if err := storeio.ValidateRootVectorSuccessor(current, vector); err != nil {
		return err
	}
	if current.Sequence > ^uint64(0)-2 {
		return storeio.ErrRootVectorSequence
	}
	first := vector
	first.Sequence = current.Sequence + 1
	// Always write the older bank first. This leaves the currently selected
	// complete bank untouched until the successor is durable, so a crash after
	// either write still leaves two consecutive selectable sequences.
	firstSlot := currentSlot ^ 1
	if _, err := storeio.EncodeRootVectorBank(buf, first); err != nil {
		return err
	}
	if err := c.writeBankLocked(buf, firstSlot); err != nil {
		return err
	}
	second := vector
	second.Sequence = first.Sequence + 1
	if _, err := storeio.EncodeRootVectorBank(buf, second); err != nil {
		return err
	}
	return c.writeBankLocked(buf, currentSlot)
}

func (c *Table) exactRootImageLocked() (storeio.InlineSuperblock, error) {
	if c == nil {
		return storeio.InlineSuperblock{}, ErrCheckpointGroupCorrupt
	}
	state := c.durableState.Load()
	if state == nil || state.root.Generation == 0 {
		return storeio.InlineSuperblock{}, fmt.Errorf(
			"%w: member has no durable root", ErrCheckpointGroupCorrupt,
		)
	}
	return storeio.InlineSuperblock{
		StoreID:    c.storeID,
		Generation: state.root.Generation,
		FileEnd:    state.fileEnd,
		PageSize:   state.root.PageSize,
		State:      state.root,
		FreeDelta:  c.inlineFree,
	}, nil
}

func (c *ExactRootVectorCheckpoint) readSelectedLocked(scratch *ExactRootVectorScratch) (RootVector, []RootVectorMemberFloor, int, bool, error) {
	if c.closed || c.file == nil {
		return RootVector{}, nil, -1, false, ErrExactRootVectorClosed
	}
	fileSize, err := c.proveEntryLocked()
	if err != nil {
		return RootVector{}, nil, -1, false, err
	}
	if fileSize == 0 {
		return RootVector{}, nil, -1, false, storeio.ErrRootVectorMissing
	}
	if c.bankBytes == 0 {
		if err := c.setBankGeometryLocked(fileSize); err != nil {
			return RootVector{}, nil, -1, false, err
		}
	}
	if fileSize != int64(c.bankBytes*2) {
		return RootVector{}, nil, -1, false, fmt.Errorf("%w: file changed size", storeio.ErrRootVectorCorrupt)
	}
	vector, floors, slot, converged, err := scratch.readPair(c.file, c.bankBytes, true)
	if err != nil {
		return RootVector{}, nil, -1, false, err
	}
	if c.memberCount != 0 && len(vector.Members) != c.memberCount {
		return RootVector{}, nil, -1, false, fmt.Errorf("%w: member count", storeio.ErrRootVectorMember)
	}
	return vector, floors, slot, converged, nil
}

func (c *ExactRootVectorCheckpoint) writeBankLocked(encoded []byte, slot int) error {
	if slot < 0 || slot > 1 || c.bankBytes == 0 || len(encoded) != c.bankBytes {
		return storeio.ErrRootVectorCorrupt
	}
	fileSize, err := c.proveEntryLocked()
	if err != nil {
		return err
	}
	if fileSize != int64(c.bankBytes*2) {
		return fmt.Errorf("%w: file changed size", storeio.ErrRootVectorCorrupt)
	}
	if err := writeFullAt(c.file, encoded, int64(slot*c.bankBytes)); err != nil {
		return journalCommitOutcomeUnknown(fmt.Errorf("write exact-root bank: %w", err))
	}
	if err := pageio.DataSync(c.file); err != nil {
		return journalCommitOutcomeUnknown(fmt.Errorf("sync exact-root bank: %w", err))
	}
	if _, err := c.proveEntryLocked(); err != nil {
		return journalCommitOutcomeUnknown(fmt.Errorf("prove exact-root bank entry: %w", err))
	}
	return nil
}

// stageReplacementLocked writes an exclusively created, unpublished inode.
// Recovery ignores this temporary name. Both banks must be durable before
// rename, so one file sync suffices. The caller syncs the directory after
// rename. In-place updates still fence each bank separately.
func (c *ExactRootVectorCheckpoint) stageReplacementLocked(vector RootVector, buf []byte) error {
	if c.bankBytes != 0 || !c.parentDirty {
		return storeio.ErrRootVectorCorrupt
	}
	slot := int((vector.Sequence - 1) & 1)
	if err := writeFullAt(c.file, buf, int64(slot*len(buf))); err != nil {
		return err
	}
	vector.Sequence++
	if _, err := storeio.EncodeRootVectorBank(buf, vector); err != nil {
		return err
	}
	if err := writeFullAt(c.file, buf, int64((slot^1)*len(buf))); err != nil {
		return err
	}
	if err := pageio.DataSync(c.file); err != nil {
		return err
	}
	fileSize, err := c.proveEntryLocked()
	if err != nil {
		return err
	}
	if fileSize != int64(2*len(buf)) {
		return storeio.ErrRootVectorCorrupt
	}
	c.bankBytes = len(buf)
	c.parentDirty = false
	return nil
}

func (c *ExactRootVectorCheckpoint) writeInitialBanksLocked(vector RootVector, buf []byte) error {
	bankBytes := len(buf)
	fileSize, err := c.proveEntryLocked()
	if err != nil {
		return err
	}
	c.memberCount = len(vector.Members)
	c.bankBytes = bankBytes
	wantSize := int64(bankBytes * 2)
	if fileSize == 0 {
		if err := c.file.Truncate(wantSize); err != nil {
			return err
		}
		if err := pageio.DataSync(c.file); err != nil {
			return err
		}
	} else if fileSize != wantSize {
		return fmt.Errorf("%w: initial file size", storeio.ErrRootVectorCorrupt)
	}
	if c.parentDirty {
		if err := syncRecoveryJournalParent(c.path); err != nil {
			return fmt.Errorf("sync exact-root parent directory: %w", err)
		}
		c.parentDirty = false
	}
	// Recovery can select the odd sequence when the second bank tore.
	// Keep sequence parity even when the replacement starts on slot one.
	firstSlot := int((vector.Sequence - 1) & 1)
	if err := c.writeBankLocked(buf, firstSlot); err != nil {
		return err
	}
	vector.Sequence++
	if _, err := storeio.EncodeRootVectorBank(buf, vector); err != nil {
		return err
	}
	return c.writeBankLocked(buf, firstSlot^1)
}

func (c *ExactRootVectorCheckpoint) proveEntryLocked() (int64, error) {
	if c == nil || c.file == nil || c.fileInfo == nil {
		return 0, ErrExactRootVectorClosed
	}
	return verifyRootVectorEntry(c.file, c.path, c.fileInfo)
}

func (c *ExactRootVectorCheckpoint) setBankGeometryLocked(fileBytes int64) error {
	minimumBank, _ := storeio.RootVectorBankBytes(1)
	maximumBank, _ := storeio.RootVectorBankBytes(storeio.RootVectorMaxMembers)
	if fileBytes%2 != 0 || fileBytes < 2*int64(minimumBank) ||
		fileBytes > 2*int64(maximumBank) {
		return fmt.Errorf("%w: file size %d", storeio.ErrRootVectorCorrupt, fileBytes)
	}
	bankBytes := int(fileBytes / 2)
	if bankBytes%storeio.InlineSuperblockSize != 0 {
		return fmt.Errorf("%w: bank size %d", storeio.ErrRootVectorCorrupt, bankBytes)
	}
	c.bankBytes = bankBytes
	return nil
}

func (c *ExactRootVectorCheckpoint) zeroFilledLocked() (bool, error) {
	fileSize, err := c.proveEntryLocked()
	if err != nil {
		return false, err
	}
	if c.bankBytes == 0 || fileSize != int64(c.bankBytes*2) {
		return false, fmt.Errorf("%w: zero-bank geometry", storeio.ErrRootVectorCorrupt)
	}
	var scratch [storeio.InlineSuperblockSize]byte
	for offset := int64(0); offset < fileSize; {
		chunk := scratch[:]
		if remaining := fileSize - offset; remaining < int64(len(chunk)) {
			chunk = chunk[:int(remaining)]
		}
		if err := readFullAt(c.file, chunk, offset); err != nil {
			return false, err
		}
		for _, value := range chunk {
			if value != 0 {
				return false, nil
			}
		}
		offset += int64(len(chunk))
	}
	return true, nil
}

func readFullAt(file *os.File, dst []byte, offset int64) error {
	read := 0
	for read < len(dst) {
		n, err := file.ReadAt(dst[read:], offset+int64(read))
		read += n
		if err != nil {
			if errors.Is(err, io.EOF) && read == len(dst) {
				return nil
			}
			return err
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func writeFullAt(file *os.File, src []byte, offset int64) error {
	written := 0
	for written < len(src) {
		n, err := file.WriteAt(src[written:], offset+int64(written))
		written += n
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

package driver

import (
	"bufio"
	"context"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Staged commits.
//
// A durable table publishes one Update atomically only when every page the
// batch dirties fits the table's page cache, which bounds a single batch to a
// few hundred rows. A SQL transaction is not bounded that way. When a
// transaction's write set exceeds the single-publication bounds, COMMIT writes
// the complete final write set to one redo file beside the catalog, makes it
// durable with a trailing commit record, and only then applies it to the
// tables in bounded chunks. The commit record is the decision: a crash before
// it leaves no trace of the transaction, a crash after it rolls the whole
// write set forward on the next open before the database serves anything.
//
// The whole commit runs under db.mu. Every new table snapshot is taken under
// db.mu.RLock, so no statement can observe a partly applied write set; open
// snapshots keep the cut they had. Apply replays final row images only, which
// makes a repeated replay idempotent. Tables with a unique index are applied in
// two passes, first removing every existing row the transaction rewrites and
// then writing the final images, so no intermediate chunk can hold two rows
// with the same unique value when the final state does not.
//
// Layout (little endian):
//
//	header: magic[8] format u32 reserved u32
//	record: length u32 | kind u8 | body[length-1] | crc32c(length|kind|body) u32
//
// The commit record carries the record count and the CRC-32C of every byte
// before it, so a torn write that persisted the commit record without some
// earlier page reads as uncommitted.

const (
	stagedCommitSuffix   = ".txstage"
	stagedCommitMagic    = "VDBTXSTG"
	stagedCommitFormat   = uint32(0)
	stagedCommitHeader   = 16
	stagedCommitBuffer   = 1 << 20
	stagedRecordOverhead = 4 + 1 + 4

	stagedKindTable   = byte(1)
	stagedKindPut     = byte(2)
	stagedKindDelete  = byte(3)
	stagedKindBarrier = byte(4)
	stagedKindCommit  = byte(5)

	// stagedMaxRecordBytes rejects a corrupt length before it can size a
	// buffer. One record holds one key and one document.
	stagedMaxRecordBytes = 1 << 30

	// stagedTransactionMaxDocuments and stagedTransactionMaxBytes are the
	// per-table transaction admission bounds for tables that commit through
	// staging on platforms without a spill file (txSpillSupported), where
	// the write set stays on the heap. They replace the single-publication
	// batch bounds. Where write sets spill, staging tables have no bound.
	stagedTransactionMaxDocuments = math.MaxInt32
	stagedTransactionMaxBytes     = 1 << 30
)

var stagedCRCTable = crc32c.Table

// stagedChunkAppliedHook is a test seam called after each applied chunk.
// Production leaves it nil.
var stagedChunkAppliedHook func() error

// errStagedCommitCorrupt reports a staging file whose committed contents do not
// decode. It is never produced by a torn tail: those read as uncommitted.
var errStagedCommitCorrupt = errors.New("vibedb: corrupt staged transaction")

// stagedCommitEligible reports whether t commits through a staging file when
// its write set exceeds the single-publication bounds. Columnar and
// replicated tables keep their native bounds.
func (t *table) stagedCommitEligible() bool {
	return t != nil && t.meta != nil && !t.meta.Columnar &&
		t.meta.SealedRecoveryJournalBytes == 0
}

// stagedTransactionLimits widens a table's per-statement admission bounds for
// a transaction that can commit through staging.
func (t *table) stagedTransactionLimits(limits durable.Options) durable.Options {
	if !t.stagedCommitEligible() {
		return limits
	}
	if txSpillSupported {
		// The write set moves to disk past txSpillThreshold, so only disk
		// bounds it.
		limits.MaxBatchDocuments, limits.MaxBatchBytes = maxInt, maxInt
		return limits
	}
	limits.MaxBatchDocuments = max(limits.MaxBatchDocuments, stagedTransactionMaxDocuments)
	limits.MaxBatchBytes = max(limits.MaxBatchBytes, stagedTransactionMaxBytes)
	return limits
}

func (d *database) stagedCommitPath() string { return d.path + stagedCommitSuffix }

// stagedFailureError reports a staged commit whose outcome is decided but not
// fully applied in this process. Every later statement fails until a reopen
// rolls the transaction forward.
func (d *database) stagedFailureError() error {
	if d == nil {
		return nil
	}
	if failure := d.stagedFailure.Load(); failure != nil {
		return *failure
	}
	return nil
}

func (d *database) failStagedCommit(err error) error {
	err = fmt.Errorf(
		"%w: staged transaction is committed but not fully applied; reopen the database to finish it: %w",
		durable.ErrCommitOutcomeUnknown, err,
	)
	d.stagedFailure.CompareAndSwap(nil, &err)
	return err
}

// stagedFits reports whether dirty commits within one Update per table and
// the database's multi-table bounds.
func (t *tx) stagedFits(dirty []commitDirtyTable) bool {
	documents, bytes := 0, int64(0)
	for i := range dirty {
		collection := dirty[i].table.collection
		state := dirty[i].state
		n, b := 0, 0
		for wi := range state.writes.count() {
			key, entry := state.writes.at(wi)
			if !entry.existed && entry.remove {
				continue
			}
			n++
			b += len(key)
			if !entry.remove {
				b += len(entry.document())
			}
		}
		if n > collection.MaxBatchDocuments() || b > collection.MaxBatchBytes() {
			return false
		}
		documents += n
		bytes += int64(b)
	}
	if len(dirty) <= 1 {
		return true
	}
	limits := t.conn.db.txnLimits
	return len(dirty) <= limits.MaxTables && documents <= limits.MaxDocuments &&
		bytes <= limits.MaxBytes
}

// stagedCommitAllowed reports whether every dirty table can commit through
// staging.
func (t *tx) stagedCommitAllowed(dirty []commitDirtyTable) bool {
	if t.distributedTarget != nil {
		return false
	}
	for i := range dirty {
		if !dirty[i].table.stagedCommitEligible() || dirty[i].table.collection == nil {
			return false
		}
	}
	return true
}

// commitStaged writes, decides, and applies dirty through the staging file.
// The caller holds db.mu and has validated the write set.
func (t *tx) commitStaged(dirty []commitDirtyTable) error {
	if t.spill != nil {
		// The rows are already on disk: the spill file becomes the stage.
		return t.commitSpillStage(dirty)
	}
	d := t.conn.db
	path := d.stagedCommitPath()
	if err := d.writeStagedCommit(path, dirty); err != nil {
		return err
	}
	// The decision is durable. From here the transaction is committed and
	// every failure is an unknown outcome until a reopen rolls it forward.
	applyErr := d.applyStagedCommitLocked(path)
	for i := range dirty {
		state, table := dirty[i].state, dirty[i].table
		table.conflicts.recordTransaction(state)
		d.hnswOnTxTableCommitLocked(dirty[i].name, table, state)
		d.sidecarsOnTxTableCommitLocked(dirty[i].name, table, state)
	}
	if applyErr != nil {
		return d.failStagedCommit(applyErr)
	}
	if err := d.removeStagedCommitLocked(path); err != nil {
		return d.failStagedCommit(err)
	}
	return nil
}

func (d *database) writeStagedCommit(path string, dirty []commitDirtyTable) (err error) {
	return d.writeStage(path, stagedCommitBuffer, func(w *stagedWriter) error {
		for i := range dirty {
			state, meta := dirty[i].state, dirty[i].table.meta
			w.table(dirty[i].name, meta.Storage)
			index := uint32(i)
			// Decide from the table as it is now: a unique index created after
			// BEGIN constrains this apply too.
			if meta.hasUniqueIndex() {
				for wi := range state.writes.count() {
					if key, m := state.writes.at(wi); m.existed {
						w.delete(index, byteview.Bytes(key))
					}
				}
				w.barrier()
				for wi := range state.writes.count() {
					if key, entry := state.writes.at(wi); !entry.remove {
						w.put(index, byteview.Bytes(key), entry.document())
					}
				}
				continue
			}
			for wi := range state.writes.count() {
				key, entry := state.writes.at(wi)
				switch {
				case !entry.existed && entry.remove:
				case entry.remove:
					w.delete(index, byteview.Bytes(key))
				default:
					w.put(index, byteview.Bytes(key), entry.document())
				}
			}
		}
		return nil
	})
}

func (d *database) writeStage(path string, size int, emit func(*stagedWriter) error) (err error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("vibedb: create staged transaction: %w", err)
	}
	written := false
	defer func() {
		closeErr := file.Close()
		if err == nil && closeErr != nil {
			err = d.failStagedCommit(closeErr)
		}
		if err != nil && !written {
			// Nothing durable names this file as committed: its commit
			// record, if any, was never fenced. Remove it so the next commit
			// can create its own; a failure here leaves a file whose decision
			// recovery evaluates on open.
			if removeErr := os.Remove(path); removeErr != nil {
				err = d.failStagedCommit(errors.Join(err, removeErr))
			}
		}
	}()
	w := stagedWriter{buffer: bufio.NewWriterSize(file, size)}
	w.header()
	if err := emit(&w); err != nil {
		return err
	}
	w.commit()
	if w.err == nil {
		w.err = w.buffer.Flush()
	}
	if w.err != nil {
		return fmt.Errorf("vibedb: write staged transaction: %w", w.err)
	}
	if err := storeio.DataSync(file); err != nil {
		return fmt.Errorf("vibedb: sync staged transaction: %w", err)
	}
	// The directory entry makes the decision reachable after a crash.
	if err := d.directorySync(filepath.Dir(path)); err != nil {
		written = true
		return d.failStagedCommit(fmt.Errorf("sync staged transaction directory: %w", err))
	}
	written = true
	return nil
}

type stagedWriter struct {
	buffer  *bufio.Writer
	crc     uint32
	records uint64
	// Frame scratch lives in the writer: a stack array handed to the
	// buffered writer escapes.
	scratch [16]byte
	frame   [5]byte
	trailer [4]byte
	err     error
}

func (w *stagedWriter) write(b []byte) {
	if w.err != nil {
		return
	}
	w.crc = crc32.Update(w.crc, stagedCRCTable, b)
	_, w.err = w.buffer.Write(b)
}

func (w *stagedWriter) header() {
	var header [stagedCommitHeader]byte
	copy(header[:8], stagedCommitMagic)
	binary.LittleEndian.PutUint32(header[8:], stagedCommitFormat)
	w.write(header[:])
}

// record frames one record from up to three body segments.
func (w *stagedWriter) record(kind byte, prefix, a, b []byte) {
	length := 1 + len(prefix) + len(a) + len(b)
	if length > stagedMaxRecordBytes {
		if w.err == nil {
			w.err = fmt.Errorf("%w: record of %d bytes", ErrTransactionTooLarge, length)
		}
		return
	}
	frame := w.frame[:]
	binary.LittleEndian.PutUint32(frame[:4], uint32(length))
	frame[4] = kind
	recordCRC := crc32.Update(0, stagedCRCTable, frame)
	recordCRC = crc32.Update(recordCRC, stagedCRCTable, prefix)
	recordCRC = crc32.Update(recordCRC, stagedCRCTable, a)
	recordCRC = crc32.Update(recordCRC, stagedCRCTable, b)
	w.write(frame)
	w.write(prefix)
	w.write(a)
	w.write(b)
	binary.LittleEndian.PutUint32(w.trailer[:], recordCRC)
	w.write(w.trailer[:])
	w.records++
}

func (w *stagedWriter) table(name, storage string) {
	if len(name) > math.MaxUint16 || len(storage) > math.MaxUint16 {
		if w.err == nil {
			w.err = fmt.Errorf("staged table name of %d bytes or storage of %d bytes", len(name), len(storage))
		}
		return
	}
	prefix := w.scratch[:4]
	binary.LittleEndian.PutUint16(prefix[:2], uint16(len(name)))
	binary.LittleEndian.PutUint16(prefix[2:], uint16(len(storage)))
	w.record(stagedKindTable, prefix, byteview.Bytes(name), byteview.Bytes(storage))
}

func (w *stagedWriter) put(table uint32, key, document []byte) {
	if uint64(len(key)) > math.MaxUint32 {
		if w.err == nil {
			w.err = fmt.Errorf("%w: key of %d bytes", ErrTransactionTooLarge, len(key))
		}
		return
	}
	prefix := w.scratch[:8]
	binary.LittleEndian.PutUint32(prefix[:4], table)
	binary.LittleEndian.PutUint32(prefix[4:], uint32(len(key)))
	w.record(stagedKindPut, prefix, key, document)
}

func (w *stagedWriter) delete(table uint32, key []byte) {
	prefix := w.scratch[:4]
	binary.LittleEndian.PutUint32(prefix, table)
	w.record(stagedKindDelete, prefix, key, nil)
}

func (w *stagedWriter) barrier() { w.record(stagedKindBarrier, nil, nil, nil) }

func (w *stagedWriter) commit() {
	body := w.scratch[:12]
	binary.LittleEndian.PutUint64(body[:8], w.records)
	binary.LittleEndian.PutUint32(body[8:], w.crc)
	w.record(stagedKindCommit, body, nil, nil)
}

// stagedFileFormat returns the format named by a staging file's header.
func stagedFileFormat(file *os.File) (uint32, bool) {
	var header [stagedCommitHeader]byte
	if _, err := file.ReadAt(header[:], 0); err != nil || string(header[:8]) != stagedCommitMagic {
		return 0, false
	}
	return binary.LittleEndian.Uint32(header[8:]), true
}

// stagedReader iterates the records of one staging file.
type stagedReader struct {
	file    *os.File
	buffer  *bufio.Reader
	body    []byte
	crc     uint32
	records uint64
	frame   [5]byte
	header  [stagedCommitHeader]byte
}

func openStagedReader(path string) (*stagedReader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	size := stagedCommitBuffer
	if info, err := file.Stat(); err == nil && info.Size() < int64(size) {
		size = int(info.Size())
	}
	return &stagedReader{file: file, buffer: bufio.NewReaderSize(file, size)}, nil
}

func (r *stagedReader) close() error { return r.file.Close() }

func (r *stagedReader) rewind() error {
	if _, err := r.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r.buffer.Reset(r.file)
	r.crc, r.records = 0, 0
	return nil
}

// header validates the file header. ok is false for a torn or foreign header.
func (r *stagedReader) readHeader() (bool, error) {
	header := r.header[:]
	if _, err := io.ReadFull(r.buffer, header); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	if string(header[:8]) != stagedCommitMagic {
		return false, nil
	}
	if binary.LittleEndian.Uint32(header[8:]) != stagedCommitFormat {
		return false, fmt.Errorf("%w: unsupported format", errStagedCommitCorrupt)
	}
	r.crc = crc32.Update(0, stagedCRCTable, header)
	return true, nil
}

// next returns the next record. ok is false at a torn or checksum-invalid
// tail. The body is valid until the following call.
func (r *stagedReader) next() (kind byte, body []byte, ok bool, err error) {
	frame := r.frame[:]
	if _, err := io.ReadFull(r.buffer, frame); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	length := binary.LittleEndian.Uint32(frame[:4])
	if length == 0 || length > stagedMaxRecordBytes {
		return 0, nil, false, nil
	}
	size := int(length) - 1 + 4
	if cap(r.body) < size {
		r.body = make([]byte, size)
	}
	r.body = r.body[:size]
	if _, err := io.ReadFull(r.buffer, r.body); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return 0, nil, false, nil
		}
		return 0, nil, false, err
	}
	body = r.body[:size-4]
	recordCRC := crc32.Update(0, stagedCRCTable, frame)
	recordCRC = crc32.Update(recordCRC, stagedCRCTable, body)
	if recordCRC != binary.LittleEndian.Uint32(r.body[size-4:]) {
		return 0, nil, false, nil
	}
	if frame[4] == stagedKindCommit {
		// The running CRC covers every byte before the commit record.
		return frame[4], body, true, nil
	}
	r.crc = crc32.Update(r.crc, stagedCRCTable, frame)
	r.crc = crc32.Update(r.crc, stagedCRCTable, r.body)
	r.records++
	return frame[4], body, true, nil
}

// committed scans the whole file and reports whether it ends in a commit
// record that covers every earlier byte.
func (r *stagedReader) committed() (bool, error) {
	ok, err := r.readHeader()
	if !ok || err != nil {
		return false, err
	}
	for {
		kind, body, ok, err := r.next()
		if err != nil || !ok {
			return false, err
		}
		if kind != stagedKindCommit {
			continue
		}
		if len(body) != 12 {
			return false, nil
		}
		return binary.LittleEndian.Uint64(body[:8]) == r.records &&
			binary.LittleEndian.Uint32(body[8:]) == r.crc, nil
	}
}

// stagedChunk accumulates consecutive mutations for one table.
type stagedChunk struct {
	keys     []byte
	values   []byte
	entries  []stagedChunkEntry
	table    *table
	pending  int
	maxDocs  int
	maxBytes int
}

type stagedChunkEntry struct {
	keyEnd, valueEnd int
	remove           bool
}

func (c *stagedChunk) reset(table *table) {
	c.keys, c.values, c.entries = c.keys[:0], c.values[:0], c.entries[:0]
	c.table, c.pending = table, 0
	if table != nil {
		c.maxDocs = table.collection.MaxBatchDocuments()
		c.maxBytes = table.collection.MaxBatchBytes()
	}
}

func (c *stagedChunk) full(key, value []byte) bool {
	return len(c.entries) != 0 && (len(c.entries) >= c.maxDocs ||
		c.pending+len(key)+len(value) > c.maxBytes)
}

func (c *stagedChunk) add(key, value []byte, remove bool) {
	c.keys = append(c.keys, key...)
	c.values = append(c.values, value...)
	c.entries = append(c.entries, stagedChunkEntry{
		keyEnd: len(c.keys), valueEnd: len(c.values), remove: remove,
	})
	c.pending += len(key) + len(value)
}

// flush publishes the accumulated mutations as one durable batch. A batch the table's
// reservation refuses is split in halves; one mutation always fits because
// its key and document passed the table's bounds at admission.
func (c *stagedChunk) flush() error {
	if len(c.entries) == 0 {
		return nil
	}
	err := c.apply(0, len(c.entries))
	if err == nil && c.table.isColumnar() {
		c.table.columnarStagedThrough = c.table.collection.Generation()
	}
	c.reset(c.table)
	if err == nil && stagedChunkAppliedHook != nil {
		err = stagedChunkAppliedHook()
	}
	return err
}

func (c *stagedChunk) apply(from, to int) error {
	err := c.table.collection.Update(func(batch *durable.WriteBatch) error {
		for i := from; i < to; i++ {
			key, value, remove := c.entry(i)
			var err error
			if remove {
				err = batch.Delete(key)
			} else {
				err = batch.Put(key, value)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, durable.ErrBatchTooLarge) && to-from > 1 &&
		c.table.collection.PersistenceError() == nil {
		mid := from + (to-from)/2
		if err := c.apply(from, mid); err != nil {
			return err
		}
		return c.apply(mid, to)
	}
	if errors.Is(err, store.ErrUniqueIndexViolation) {
		return fmt.Errorf("%w: %w", errStagedCommitCorrupt, err)
	}
	return err
}

func (c *stagedChunk) entry(i int) (key, value []byte, remove bool) {
	keyStart, valueStart := 0, 0
	if i > 0 {
		keyStart, valueStart = c.entries[i-1].keyEnd, c.entries[i-1].valueEnd
	}
	entry := c.entries[i]
	return c.keys[keyStart:entry.keyEnd], c.values[valueStart:entry.valueEnd], entry.remove
}

// applyStagedCommitLocked replays a committed staging file in chunks. The
// caller holds db.mu (or owns the database during open).
func (d *database) applyStagedCommitLocked(path string) (err error) {
	reader, err := openStagedReader(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := reader.close(); err == nil {
			err = closeErr
		}
	}()
	committed, err := reader.committed()
	if err != nil {
		return err
	}
	if !committed {
		return fmt.Errorf("%w: staged transaction has no commit record", errStagedCommitCorrupt)
	}
	if err := reader.rewind(); err != nil {
		return err
	}
	if _, err := reader.readHeader(); err != nil {
		return err
	}
	var tables []*table
	var chunk stagedChunk
	// The staging file is the redo: chunks publish without journal syncs,
	// and every table is made durable before the file is removed. A crash
	// leaves each table at a whole-chunk prefix, which replay from the start
	// rewrites idempotently.
	var owned []*table
	defer func() {
		for _, table := range owned {
			if endErr := table.collection.EndRedoOwned(); err == nil {
				err = endErr
			}
		}
	}()
	for {
		kind, body, ok, err := reader.next()
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("%w: staged transaction changed while it was applied", errStagedCommitCorrupt)
		}
		switch kind {
		case stagedKindCommit:
			return chunk.flush()
		case stagedKindBarrier:
			if err := chunk.flush(); err != nil {
				return err
			}
		case stagedKindTable:
			if len(body) < 4 {
				return errStagedCommitCorrupt
			}
			nameLength := int(binary.LittleEndian.Uint16(body[:2]))
			storageLength := int(binary.LittleEndian.Uint16(body[2:4]))
			if len(body) != 4+nameLength+storageLength {
				return errStagedCommitCorrupt
			}
			name := string(body[4 : 4+nameLength])
			storage := string(body[4+nameLength:])
			table := d.tables.get(name)
			if table == nil || table.collection == nil || table.meta == nil ||
				table.meta.Storage != storage {
				return fmt.Errorf("%w: table %q is not the staged incarnation", errStagedCommitCorrupt, name)
			}
			tables = append(tables, table)
		case stagedKindPut, stagedKindDelete:
			if len(body) < 4 {
				return errStagedCommitCorrupt
			}
			index := binary.LittleEndian.Uint32(body[:4])
			if uint64(index) >= uint64(len(tables)) {
				return errStagedCommitCorrupt
			}
			var key, value []byte
			if kind == stagedKindPut {
				if len(body) < 8 {
					return errStagedCommitCorrupt
				}
				keyLength := binary.LittleEndian.Uint32(body[4:8])
				if uint64(keyLength) > uint64(len(body)-8) {
					return errStagedCommitCorrupt
				}
				key, value = body[8:8+keyLength], body[8+keyLength:]
			} else {
				key = body[4:]
			}
			table := tables[index]
			if chunk.table != table {
				if err := chunk.flush(); err != nil {
					return err
				}
				// Columnar streaming needs every chunk in the table journal.
				// The catalog write lock hides intermediate generations and
				// the cursor reads the entire cut as one frame.
				if !table.isColumnar() && !slices.Contains(owned, table) {
					if err := table.collection.BeginRedoOwned(); err != nil {
						return err
					}
					owned = append(owned, table)
				}
				chunk.reset(table)
			}
			if chunk.full(key, value) {
				if err := chunk.flush(); err != nil {
					return err
				}
			}
			chunk.add(key, value, kind == stagedKindDelete)
		default:
			return fmt.Errorf("%w: record kind %d", errStagedCommitCorrupt, kind)
		}
	}
}

func (d *database) removeStagedCommitLocked(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove staged transaction: %w", err)
	}
	if err := d.directorySync(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync staged transaction removal: %w", err)
	}
	return nil
}

// recoverStagedCommitLocked finishes or discards a staged transaction a crash
// interrupted. It runs during open, after every table is open and before any
// statement or derived index can observe them.
func (d *database) recoverStagedCommitLocked() error {
	path := d.stagedCommitPath()
	reader, err := openStagedReader(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("vibedb: open staged transaction: %w", err)
	}
	if format, ok := stagedFileFormat(reader.file); ok && format == stagedCommitFormatSpill {
		if err := reader.close(); err != nil {
			return fmt.Errorf("vibedb: read staged transaction: %w", err)
		}
		return d.recoverTxStageLocked(path)
	}
	committed, err := reader.committed()
	closeErr := reader.close()
	if err != nil || closeErr != nil {
		return fmt.Errorf("vibedb: read staged transaction: %w", errors.Join(err, closeErr))
	}
	if committed {
		if err := d.applyStagedCommitLocked(path); err != nil {
			return fmt.Errorf("vibedb: roll forward staged transaction: %w", err)
		}
	}
	if err := d.removeStagedCommitLocked(path); err != nil {
		return fmt.Errorf("vibedb: %w", err)
	}
	return nil
}

// stagedAutocommitRetries bounds how often an oversized autocommit statement
// reruns after an optimistic conflict with a concurrent commit. Nothing is
// published before the conflict is detected, so a rerun is safe.
const stagedAutocommitRetries = 8

// stagedAutocommitEligible reports whether an autocommit DML statement that a
// file-backed table refused as larger than one durable batch may rerun as a
// staged implicit transaction. A batch refusal publishes nothing: admission
// rejects before Update, and Update itself publishes no logical change when
// it refuses a batch.
func (s *stmt) stagedAutocommitEligible(catalogJobID uint64) bool {
	if s.mutation == nil || s.conn.db == nil || s.conn.memory != nil || catalogJobID != 0 {
		return false
	}
	switch s.mutation.Kind() {
	case query.DMLInsert, query.DMLUpdate, query.DMLDelete:
	default:
		return false
	}
	d := s.conn.db
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.tables.get(s.mutation.Table()).stagedCommitEligible()
}

// execStagedAutocommit reruns one autocommit statement that exceeds a durable
// batch as an implicit transaction, which commits through staging when it
// must. It is atomic exactly as the single-batch statement is.
func (s *stmt) execStagedAutocommit(ctx context.Context, args []any) (sqldriver.Result, error) {
	for attempt := 0; ; attempt++ {
		res, err := s.execImplicitTransaction(ctx, args)
		if errors.Is(err, ErrTransactionConflict) && attempt < stagedAutocommitRetries {
			continue
		}
		return res, err
	}
}

func (s *stmt) execImplicitTransaction(ctx context.Context, args []any) (sqldriver.Result, error) {
	transaction, err := s.conn.beginTx(ctx, sqldriver.TxOptions{}, nil)
	if err != nil {
		return nil, err
	}
	s.conn.tx = transaction
	res, err := s.execInTransaction(ctx, transaction, args)
	if err != nil {
		return nil, errors.Join(err, transaction.Rollback())
	}
	if err := transaction.Commit(); err != nil {
		return nil, err
	}
	return res, nil
}

// queryStagedAutocommit is execStagedAutocommit for a mutation with
// RETURNING: the returned rows are produced by the implicit transaction and
// surface only once it has committed.
func (s *stmt) queryStagedAutocommit(ctx context.Context, args []any) (query.Cursor, error) {
	for attempt := 0; ; attempt++ {
		cursor, err := s.queryImplicitTransaction(ctx, args)
		if errors.Is(err, ErrTransactionConflict) && attempt < stagedAutocommitRetries {
			continue
		}
		return cursor, err
	}
}

func (s *stmt) queryImplicitTransaction(ctx context.Context, args []any) (query.Cursor, error) {
	transaction, err := s.conn.beginTx(ctx, sqldriver.TxOptions{}, nil)
	if err != nil {
		return query.Cursor{}, err
	}
	s.conn.tx = transaction
	var cursor query.Cursor
	if handled, cur, txErr := transaction.tryExecExtendedMutationReturningContext(ctx, s, args); handled {
		cursor, err = cur, txErr
	} else {
		cursor, err = transaction.execPreparedMutationReturningContext(ctx, s, args)
	}
	if err != nil {
		return query.Cursor{}, errors.Join(err, transaction.Rollback())
	}
	if err := transaction.Commit(); err != nil {
		return query.Cursor{}, err
	}
	return cursor, nil
}

func (s *stmt) execInTransaction(ctx context.Context, transaction *tx, args []any) (sqldriver.Result, error) {
	if handled, res, err := transaction.tryExecExtendedMutationNoReturningContext(ctx, s, args); handled {
		return res, err
	}
	return transaction.execPreparedMutationContext(ctx, s, args)
}

func (meta *tableMeta) hasUniqueIndex() bool {
	for i := range meta.Indexes {
		if meta.Indexes[i].Unique {
			return true
		}
	}
	return false
}

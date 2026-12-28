package driver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"os"
	"path/filepath"
	"syscall"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Spill stages (staging file format 1).
//
// A transaction whose write set spilled commits by turning its spill file into
// the staging file. Committing writes nothing twice: the rows already sit in
// the spill's data log and entry arrays, so commit appends a small footer
// that describes them, makes the file durable, writes the commit record into
// the reserved header page, and renames the file to <catalog>.txstage. Apply
// then streams the entry arrays into the tables in bounded chunks, exactly as
// a format-0 stage does, and records its progress so that a crash resumes from
// the last durable fence instead of from the start. Each fence releases the
// data and entry regions apply has finished with, so the stage shrinks while
// the tables grow and a commit needs little more free space than the data it
// adds.
//
// Layout (little endian, every offset and count u64 or uvarint):
//
//	[0, 48)        commit record: magic[8] format u32 reserved u32
//	               footer offset u64 footer length u64 footer crc32c u32
//	               reserved u32 record crc32c u32 (over bytes [0, 40))
//	               reserved u32
//	[4096, 4136)   fence slot A, and [8192, 8232) fence slot B:
//	               sequence u64 table u64 pass u64 ordinal u64
//	               crc32c u32 (over bytes [0, 32)) reserved u32
//	[64 KiB, ...)  spill regions: data logs, entry arrays, footer
//
//	footer: tables uvarint, then per table
//	  name length uvarint, name, storage length uvarint, storage,
//	  flags uvarint (1 = unique: deletes pass, then puts pass),
//	  entries uvarint,
//	  data regions uvarint, then per region: offset, length,
//	    one past the last ordinal written into it (uvarints),
//	  entry regions uvarint, then per region: offset uvarint
//	    (region k holds txSpillEntryBase<<k entries)
//
// Ordering is what makes the file trustworthy without a checksum over every
// byte. Every row, entry and the footer are fsynced before the commit record
// is written, the commit record is fsynced before the rename, and the
// directory is synced after it, so the file can carry the stage name only
// once all of its contents are durable. A crash before the rename leaves a
// spill file, which open removes. Each entry also carries a CRC-32C over its
// key, document, lengths and flags. Apply checks it, so a damaged record or a
// damaged entry fails as errStagedCommitCorrupt and is never applied.
//
// A fence slot records the first operation not yet known to be applied: all
// tables before table, all passes of table before pass, and ordinals before
// ordinal in that pass. Slots alternate, so a torn fence write leaves the
// previous fence readable. A fence is written only after the chunks it covers
// are durable in their tables, and regions are released only after the fence
// that covers them is durable. Apply writes final row images only, so replay
// from a fence is idempotent.

const (
	stagedCommitFormatSpill = uint32(1)

	txStageRecordBytes = 48
	txStageSlotA       = 4096
	txStageSlotB       = 8192
	txStageSlotBytes   = 40

	txStageFlagUnique = 1
	// txStageFlagIngest applies the table with sorted ingest in key order;
	// txStageFlagOrdered adds an order region (its offset follows the flags)
	// holding that order as u64 entry ordinals.
	txStageFlagIngest  = 2
	txStageFlagOrdered = 4
)

// txStageIndexTermBytes bounds the term bytes one row adds to one index.
const txStageIndexTermBytes = 512

// txStageSortedIngestMinRows avoids external-sorting and bottom-up leaf
// rewriting on small incremental batches (such as 100-row multi-row INSERT
// statements). Smaller batches apply through bounded Update chunks so
// primaryUnifiedOverlay absorbs them across commits instead of flushing on
// every batch.
const txStageSortedIngestMinRows = 256

// txStageFenceBytes is the applied volume between fences: the most a crash
// replays, and how often space is released. Tests lower it.
var txStageFenceBytes uint64 = 1 << 30

// txStageRowGrowth is the space one applied row may take in its table. An
// inline row lives in a leaf that splits at half full, so it may take twice
// its bytes plus a slot. An out-of-line document takes whole pages: its chain
// rounds up to the page quantum (a 600-byte document over a 512-byte inline
// limit takes a 4 KiB page), plus its key and slot in the leaf.
func txStageRowGrowth(keyLen, docLen uint64, inline, page, maxPage int) uint64 {
	const slot = 64
	if inline <= 0 || page <= 0 || maxPage <= slot || docLen <= uint64(inline) {
		return satAdd(satMul(satAdd(keyLen, docLen), 2), slot)
	}
	perPage := uint64(maxPage - slot)
	pages := (docLen + perPage - 1) / perPage
	chain := satAdd(docLen, satMul(pages, slot))
	if chain > ^uint64(0)-uint64(page) {
		return ^uint64(0)
	}
	q := uint64(page)
	chain = satMul((satAdd(chain, q-1))/q, q)
	return satAdd(chain, satAdd(satMul(keyLen, 2), 2*slot))
}

func satAdd(a, b uint64) uint64 {
	s, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return ^uint64(0)
	}
	return s
}

func satMul(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return ^uint64(0)
	}
	return lo
}

// txStageDiskAvailable reports free bytes on the stage's file system. Tests
// replace it.
var txStageDiskAvailable = diskAvailable

// txStageTable is one table of a stage.
type txStageTable struct {
	name, storage string
	unique        bool
	set           *txSpillSet
	table         *table
	// reclaim allows releasing this table's regions as apply passes them.
	// A live commit keeps the regions of a table whose derived indexes read
	// the write set after apply.
	reclaim    bool
	dataFreed  []bool
	entryFreed []bool
	// ingest applies the table through durable.Table.IngestSorted in key
	// order. ordered means the order region holds that order; otherwise
	// first-write order is key order.
	ingest, ordered bool
	order           txSpillRegion
	orderFreed      bool
}

type txStageMark struct {
	table, pass, ordinal uint64
}

// txStage is a committed spill stage being applied.
type txStage struct {
	sp      *txSpill
	tables  []txStageTable
	mark    txStageMark
	markSeq uint64
	// punch is false once the file system refused to deallocate a range.
	punch bool
}

// stageHasDerivedIndexesLocked reports whether a table's commit hooks read the
// write set's documents after apply.
func (d *database) stageHasDerivedIndexesLocked(name string) bool {
	return (d.hnsw != nil && d.hnsw.hasTableIndexes(name)) ||
		(d.rangeIdx != nil && d.rangeIdx.hasTableEntries(name)) ||
		(d.trgmIdx != nil && d.trgmIdx.hasTableIndexes(name)) ||
		(d.sparseIdx != nil && d.sparseIdx.hasTableIndexes(name)) ||
		(d.pgftsIdx != nil && d.pgftsIdx.hasTableIndexes(name))
}

// sealHeapWriteSet copies a heap write set into a new spilled set of sp, so a
// stage holds every table of a transaction in one file.
func (sp *txSpill) sealHeapWriteSet(writes *txWriteSet) (*txSpillSet, error) {
	set, err := newTxSpillSet(sp)
	if err != nil {
		return nil, err
	}
	for i := range writes.count() {
		key, m := writes.at(i)
		if _, _, err := set.put(key, m.bytes, m.remove, m.existed, m.conflictRevision); err != nil {
			return nil, err
		}
	}
	return set, nil
}

// commitSpillStage commits dirty through t's spill file. The caller holds
// db.mu and has validated the write set.
func (t *tx) commitSpillStage(dirty []commitDirtyTable) error {
	d := t.conn.db
	sp := t.spill
	stage := &txStage{sp: sp, punch: true}
	var growth, dataBytes uint64
	for i := range dirty {
		state, meta := dirty[i].state, dirty[i].table.meta
		set := state.writes.spill
		if set == nil {
			var err error
			if set, err = sp.sealHeapWriteSet(&state.writes); err != nil {
				return err
			}
		}
		// The stage describes and reads the file itself: write the
		// set's buffered appends before anything else looks at it.
		if err := set.flush(); err != nil {
			return err
		}
		inline, page, maxPage := dirty[i].table.collection.ValueGeometry()
		indexes := uint64(len(meta.Indexes))
		for wi := range set.count {
			e := set.entry(wi)
			if e.flags&txSpillFlagRemove == 0 {
				growth = satAdd(growth, txStageRowGrowth(uint64(e.keyLen), e.docLen, inline, page, maxPage))
				// Each index entry holds at most a bounded term of the
				// document plus its posting, in leaves cut at half full.
				growth = satAdd(growth, satMul(indexes, 2*(min(e.docLen, txStageIndexTermBytes)+32)))
			}
		}
		// Derived-index hooks read the write set after apply; a set
		// sealed from the heap keeps its heap copy for them.
		reclaim := state.writes.spill == nil || !d.stageHasDerivedIndexesLocked(dirty[i].name)
		// Sorted ingest applies large validated final images in one merge,
		// unique indexes included; small batches use bounded Update chunks to
		// avoid external-sorting and flushing primaryUnifiedOverlay per commit.
		// On the chunk path, unique tables must free every moved unique value
		// before it is written again.
		ingest := txStageSortedIngest &&
			set.count > txStageSortedIngestMinRows &&
			dirty[i].table.collection.CanIngestSorted()
		unique := !ingest && meta.hasUniqueIndex()
		if ingest && !set.ascending {
			// The external sort's runs and the order region. Sorted rows
			// come from every data region until the last fence, so none of
			// them is given back early.
			growth = satAdd(growth, satMul(set.count, txStageSortRecordBytes+8))
		} else {
			for _, region := range set.data {
				dataBytes += uint64(len(region.mem))
			}
		}
		stage.tables = append(stage.tables, txStageTable{
			name: dirty[i].name, storage: meta.Storage, unique: unique,
			set: set, table: dirty[i].table, reclaim: reclaim, ingest: ingest,
		})
	}
	// The hash indexes are not needed past this point; releasing them first
	// also tells whether the file system can deallocate ranges.
	for i := range stage.tables {
		set := stage.tables[i].set
		if len(set.table.mem) == 0 {
			continue
		}
		if !sp.releaseTable(set.table.off, set.table.mem) {
			stage.punch = false
		}
		set.table = txSpillRegion{}
	}
	if err := stage.checkDiskSpace(filepath.Dir(d.path), growth, dataBytes); err != nil {
		return err
	}
	for i := range stage.tables {
		if st := &stage.tables[i]; st.ingest {
			if err := stage.orderStageTable(st); err != nil {
				return err
			}
		}
	}
	if err := stage.seal(d); err != nil {
		return err
	}
	// The decision is durable. From here the transaction is committed and
	// every failure is an unknown outcome until a reopen rolls it forward.
	for i := range dirty {
		dirty[i].table.conflicts.recordTransaction(dirty[i].state)
	}
	applyErr := d.applyStageLocked(stage)
	for i := range dirty {
		state, table := dirty[i].state, dirty[i].table
		d.hnswOnTxTableCommitLocked(dirty[i].name, table, state)
		d.sidecarsOnTxTableCommitLocked(dirty[i].name, table, state)
	}
	if applyErr != nil {
		return d.failStagedCommit(applyErr)
	}
	if err := d.removeStagedCommitLocked(sp.path); err != nil {
		return d.failStagedCommit(err)
	}
	return nil
}

// checkDiskSpace refuses, before the decision, a commit the file system
// cannot hold. When ranges can be released, the stage gives back its data
// regions as apply consumes them, so only the growth beyond them, plus one
// fence of slack, must be free up front.
func (s *txStage) checkDiskSpace(dir string, growth, dataBytes uint64) error {
	need := growth
	if s.punch {
		if dataBytes >= need {
			need = 0
		} else {
			need -= dataBytes
		}
		slack := txStageFenceBytes + 2*txSpillDataMax
		if need, _ = bits.Add64(need, slack, 0); need < slack {
			need = ^uint64(0)
		}
	}
	available, err := txStageDiskAvailable(dir)
	if err != nil {
		// No measurement is no prediction; apply still fails cleanly on a
		// write error and recovery resumes it.
		return nil
	}
	if available < need {
		return fmt.Errorf("vibedb: transaction needs about %d bytes of free disk to commit, %d available: %w",
			need, available, syscall.ENOSPC)
	}
	return nil
}

// seal appends the footer, writes the commit record, and renames the spill
// file to the staging path.
func (s *txStage) seal(d *database) error {
	sp := s.sp
	footer := s.encodeFooter()
	footerOff := sp.end
	if err := sp.writeAt(footer, footerOff); err != nil {
		return err
	}
	sp.end += uint64(len(footer))
	if err := storeio.DataSync(sp.file); err != nil {
		return sp.fail(fmt.Errorf("sync stage: %w", err))
	}
	var record [txStageRecordBytes]byte
	copy(record[:8], stagedCommitMagic)
	binary.LittleEndian.PutUint32(record[8:], stagedCommitFormatSpill)
	binary.LittleEndian.PutUint64(record[16:], footerOff)
	binary.LittleEndian.PutUint64(record[24:], uint64(len(footer)))
	binary.LittleEndian.PutUint32(record[32:], crc32.Checksum(footer, stagedCRCTable))
	binary.LittleEndian.PutUint32(record[40:], crc32.Checksum(record[:40], stagedCRCTable))
	if err := sp.writeAt(record[:], 0); err != nil {
		return err
	}
	if err := storeio.DataSync(sp.file); err != nil {
		return sp.fail(fmt.Errorf("sync stage commit record: %w", err))
	}
	path := d.stagedCommitPath()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return fmt.Errorf("vibedb: staged transaction %s already exists", path)
	}
	// Until the rename lands the file is a spill file: a crash removes it
	// and the transaction never happened.
	if err := os.Rename(sp.path, path); err != nil {
		return fmt.Errorf("vibedb: publish staged transaction: %w", err)
	}
	sp.path, sp.keep = path, true
	if err := d.directorySync(filepath.Dir(path)); err != nil {
		return d.failStagedCommit(fmt.Errorf("sync staged transaction directory: %w", err))
	}
	return nil
}

func (s *txStage) encodeFooter() []byte {
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(s.tables)))
	for i := range s.tables {
		st := &s.tables[i]
		b = binary.AppendUvarint(b, uint64(len(st.name)))
		b = append(b, st.name...)
		b = binary.AppendUvarint(b, uint64(len(st.storage)))
		b = append(b, st.storage...)
		flags := uint64(0)
		if st.unique {
			flags |= txStageFlagUnique
		}
		if st.ingest {
			flags |= txStageFlagIngest
		}
		if st.ordered {
			flags |= txStageFlagOrdered
		}
		b = binary.AppendUvarint(b, flags)
		if st.ordered {
			b = binary.AppendUvarint(b, st.order.off)
		}
		set := st.set
		b = binary.AppendUvarint(b, set.count)
		b = binary.AppendUvarint(b, uint64(len(set.data)))
		for r, region := range set.data {
			b = binary.AppendUvarint(b, region.off)
			b = binary.AppendUvarint(b, uint64(len(region.mem)))
			b = binary.AppendUvarint(b, set.dataLast[r])
		}
		b = binary.AppendUvarint(b, uint64(len(set.entries)))
		for _, region := range set.entries {
			b = binary.AppendUvarint(b, region.off)
		}
	}
	return b
}

// txStageFooterTable is one decoded footer table, before its regions are
// mapped.
type txStageFooterTable struct {
	name, storage string
	flags         uint64
	count         uint64
	order         uint64
	data          []txStageFooterRegion
	entries       []uint64
}

type txStageFooterRegion struct {
	off, length, last uint64
}

// decodeTxStageFooter parses a footer and checks every region against size,
// the stage file's length. It never trusts a count to size an allocation
// beyond what the footer's own length can hold.
func decodeTxStageFooter(b []byte, size uint64) ([]txStageFooterTable, error) {
	corrupt := func(what string) error {
		return fmt.Errorf("%w: stage footer %s", errStagedCommitCorrupt, what)
	}
	next := func() (uint64, error) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, corrupt("varint")
		}
		b = b[n:]
		return v, nil
	}
	bytesOf := func() (string, error) {
		n, err := next()
		if err != nil {
			return "", err
		}
		if n > uint64(len(b)) {
			return "", corrupt("string length")
		}
		s := string(b[:n])
		b = b[n:]
		return s, nil
	}
	region := func(off, length uint64) error {
		end, carry := bits.Add64(off, length, 0)
		if length == 0 || off%txSpillAlign != 0 || length%txSpillAlign != 0 ||
			off < txSpillAlign || carry != 0 || end > size || length > uint64(maxInt) {
			return corrupt("region")
		}
		return nil
	}
	tables, err := next()
	if err != nil {
		return nil, err
	}
	// Every table takes at least seven footer bytes.
	if tables > uint64(len(b))/7 {
		return nil, corrupt("table count")
	}
	out := make([]txStageFooterTable, 0, tables)
	for range tables {
		var t txStageFooterTable
		if t.name, err = bytesOf(); err != nil {
			return nil, err
		}
		if t.storage, err = bytesOf(); err != nil {
			return nil, err
		}
		if t.flags, err = next(); err != nil {
			return nil, err
		}
		if t.flags&^(txStageFlagUnique|txStageFlagIngest|txStageFlagOrdered) != 0 ||
			t.flags&txStageFlagIngest != 0 && t.flags&txStageFlagUnique != 0 ||
			t.flags&txStageFlagOrdered != 0 && t.flags&txStageFlagIngest == 0 {
			return nil, corrupt("flags")
		}
		if t.flags&txStageFlagOrdered != 0 {
			if t.order, err = next(); err != nil {
				return nil, err
			}
		}
		if t.count, err = next(); err != nil {
			return nil, err
		}
		if t.flags&txStageFlagOrdered != 0 {
			if t.count > maxInt64/8 || t.count < 2 {
				return nil, corrupt("order count")
			}
			if err := region(t.order, alignSpill(t.count*8)); err != nil {
				return nil, err
			}
		}
		dataRegions, err := next()
		if err != nil {
			return nil, err
		}
		if dataRegions > uint64(len(b))/3 {
			return nil, corrupt("data region count")
		}
		t.data = make([]txStageFooterRegion, dataRegions)
		for r := range t.data {
			reg := &t.data[r]
			if reg.off, err = next(); err != nil {
				return nil, err
			}
			if reg.length, err = next(); err != nil {
				return nil, err
			}
			if reg.last, err = next(); err != nil {
				return nil, err
			}
			if err := region(reg.off, reg.length); err != nil {
				return nil, err
			}
		}
		entryRegions, err := next()
		if err != nil {
			return nil, err
		}
		if entryRegions > uint64(len(b)) || entryRegions > uint64(64-bits.Len64(txSpillEntryBase)) {
			return nil, corrupt("entry region count")
		}
		t.entries = make([]uint64, entryRegions)
		capacity := uint64(0)
		for k := range t.entries {
			if t.entries[k], err = next(); err != nil {
				return nil, err
			}
			entries := uint64(txSpillEntryBase) << k
			carry, length := bits.Mul64(entries, txSpillEntryBytes)
			if carry != 0 {
				return nil, corrupt("entry region size")
			}
			if err := region(t.entries[k], length); err != nil {
				return nil, err
			}
			capacity += entries
		}
		if t.count > capacity {
			return nil, corrupt("entry count")
		}
		out = append(out, t)
	}
	if len(b) != 0 {
		return nil, corrupt("trailing bytes")
	}
	return out, nil
}

// readTxStageRecord reads and checks the commit record of a format-1 stage.
// ok is false when the record is torn or absent.
func readTxStageRecord(file *os.File) (footerOff, footerLen uint64, footerSum uint32, ok bool, err error) {
	var record [txStageRecordBytes]byte
	if _, err := file.ReadAt(record[:], 0); err != nil {
		return 0, 0, 0, false, nil
	}
	if string(record[:8]) != stagedCommitMagic ||
		binary.LittleEndian.Uint32(record[8:]) != stagedCommitFormatSpill ||
		crc32.Checksum(record[:40], stagedCRCTable) != binary.LittleEndian.Uint32(record[40:]) {
		return 0, 0, 0, false, nil
	}
	return binary.LittleEndian.Uint64(record[16:]), binary.LittleEndian.Uint64(record[24:]),
		binary.LittleEndian.Uint32(record[32:]), true, nil
}

// openTxStage maps a committed format-1 stage for recovery. committed is
// false for a stage whose commit record or footer does not check out; such a
// file never passed its decision.
func (d *database) openTxStage(path string) (stage *txStage, committed bool, err error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, false, err
	}
	sp := &txSpill{path: path, file: file, keep: true}
	defer func() {
		if stage == nil {
			_ = sp.close()
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, false, err
	}
	size := uint64(info.Size())
	footerOff, footerLen, footerSum, ok, err := readTxStageRecord(file)
	if err != nil || !ok {
		return nil, false, err
	}
	end, carry := bits.Add64(footerOff, footerLen, 0)
	if carry != 0 || end > size || footerLen > uint64(maxInt) {
		return nil, false, nil
	}
	footer := make([]byte, footerLen)
	if _, err := file.ReadAt(footer, int64(footerOff)); err != nil {
		return nil, false, err
	}
	if crc32.Checksum(footer, stagedCRCTable) != footerSum {
		return nil, false, nil
	}
	// The commit record and footer are intact: the stage is committed, and
	// anything wrong from here on is corruption, not a torn decision.
	decoded, err := decodeTxStageFooter(footer, footerOff)
	if err != nil {
		return nil, true, err
	}
	stage = &txStage{sp: sp, punch: true}
	for _, ft := range decoded {
		table := d.tables.get(ft.name)
		if table == nil || table.collection == nil || table.meta == nil ||
			table.meta.Storage != ft.storage {
			stage = nil
			return nil, true, fmt.Errorf("%w: table %q is not the staged incarnation", errStagedCommitCorrupt, ft.name)
		}
		set := &txSpillSet{sp: sp, count: ft.count}
		for _, reg := range ft.data {
			mem, err := sp.mapExisting(reg.off, reg.length)
			if err != nil {
				stage = nil
				return nil, true, err
			}
			set.data = append(set.data, txSpillRegion{off: reg.off, mem: mem})
			set.dataLast = append(set.dataLast, reg.last)
		}
		for k, off := range ft.entries {
			mem, err := sp.mapExisting(off, uint64(txSpillEntryBase)<<k*txSpillEntryBytes)
			if err != nil {
				stage = nil
				return nil, true, err
			}
			set.entries = append(set.entries, txSpillRegion{off: off, mem: mem})
		}
		st := txStageTable{
			name: ft.name, storage: ft.storage, unique: ft.flags&txStageFlagUnique != 0,
			set: set, table: table, reclaim: true,
			ingest: ft.flags&txStageFlagIngest != 0, ordered: ft.flags&txStageFlagOrdered != 0,
		}
		if st.ordered {
			mem, err := sp.mapExisting(ft.order, alignSpill(ft.count*8))
			if err != nil {
				stage = nil
				return nil, true, err
			}
			st.order = txSpillRegion{off: ft.order, mem: mem}
		}
		stage.tables = append(stage.tables, st)
	}
	stage.mark, stage.markSeq = readTxStageFence(file)
	return stage, true, nil
}

// readTxStageFence returns the newest intact fence, or the zero mark.
func readTxStageFence(file *os.File) (txStageMark, uint64) {
	var best txStageMark
	var bestSeq uint64
	for _, off := range [...]int64{txStageSlotA, txStageSlotB} {
		var slot [txStageSlotBytes]byte
		if _, err := file.ReadAt(slot[:], off); err != nil {
			continue
		}
		if crc32.Checksum(slot[:32], stagedCRCTable) != binary.LittleEndian.Uint32(slot[32:]) {
			continue
		}
		seq := binary.LittleEndian.Uint64(slot[0:])
		if seq == 0 || seq <= bestSeq {
			continue
		}
		bestSeq = seq
		best = txStageMark{
			table:   binary.LittleEndian.Uint64(slot[8:]),
			pass:    binary.LittleEndian.Uint64(slot[16:]),
			ordinal: binary.LittleEndian.Uint64(slot[24:]),
		}
	}
	return best, bestSeq
}

// fence makes mark durable and then releases every region apply no longer
// needs. The caller has made every chunk before mark durable in its table.
func (s *txStage) fence(mark txStageMark) error {
	seq := s.markSeq + 1
	var slot [txStageSlotBytes]byte
	binary.LittleEndian.PutUint64(slot[0:], seq)
	binary.LittleEndian.PutUint64(slot[8:], mark.table)
	binary.LittleEndian.PutUint64(slot[16:], mark.pass)
	binary.LittleEndian.PutUint64(slot[24:], mark.ordinal)
	binary.LittleEndian.PutUint32(slot[32:], crc32.Checksum(slot[:32], stagedCRCTable))
	off := uint64(txStageSlotA)
	if seq%2 == 0 {
		off = txStageSlotB
	}
	if err := s.sp.writeAt(slot[:], off); err != nil {
		return err
	}
	if err := storeio.DataSync(s.sp.file); err != nil {
		return s.sp.fail(fmt.Errorf("sync stage fence: %w", err))
	}
	s.mark, s.markSeq = mark, seq
	if s.punch {
		s.release(mark)
	}
	return nil
}

// release deallocates the regions every operation before mark has finished
// with. A refusal turns releasing off; the space returns when the stage is
// removed.
func (s *txStage) release(mark txStageMark) {
	for ti := range s.tables {
		st := &s.tables[ti]
		if !st.reclaim || uint64(ti) > mark.table {
			continue
		}
		done := uint64(ti) < mark.table
		// Keys and documents are read again by the final pass, so only its
		// progress frees them.
		var below uint64
		switch {
		case done:
			below = st.set.count
		case mark.pass == st.finalPass():
			below = min(mark.ordinal, st.set.count)
		default:
			continue
		}
		set := st.set
		if st.dataFreed == nil {
			st.dataFreed = make([]bool, len(set.data))
			st.entryFreed = make([]bool, len(set.entries))
		}
		for r := range set.data {
			last := min(set.dataLast[r], set.count)
			if st.dataFreed[r] || (!done && last > below) {
				continue
			}
			if !s.punchRegion(set.data[r]) {
				return
			}
			st.dataFreed[r] = true
		}
		if st.ordered {
			// Sorted apply reads entries at random until the table is done.
			if !done {
				continue
			}
			if !st.orderFreed {
				if !s.punchRegion(st.order) {
					return
				}
				st.orderFreed = true
			}
		}
		for k := range set.entries {
			first := uint64(txSpillEntryBase) * ((uint64(1) << k) - 1)
			end := first + uint64(txSpillEntryBase)<<k
			if st.entryFreed[k] || (!done && end > below) {
				continue
			}
			if !s.punchRegion(set.entries[k]) {
				return
			}
			st.entryFreed[k] = true
		}
	}
}

func (s *txStage) punchRegion(region txSpillRegion) bool {
	if err := punchSpill(s.sp.file, region.off, uint64(len(region.mem))); err != nil {
		s.punch = false
		return false
	}
	return true
}

func (st *txStageTable) finalPass() uint64 { return 1 }

func (st *txStageTable) firstPass() uint64 {
	if st.unique {
		return 0
	}
	return 1
}

// applyStageLocked replays a committed stage from its newest fence. The
// caller holds db.mu (or owns the database during open).
func (d *database) applyStageLocked(s *txStage) error {
	var chunk stagedChunk
	var sinceFence uint64
	encoder := typedRowEncoders.Get().(*typedRowEncoder)
	defer encoder.release()
	for ti := s.mark.table; ti < uint64(len(s.tables)); ti++ {
		st := &s.tables[ti]
		set := st.set
		// The stage is the redo: chunks publish without journal syncs, and
		// a checkpoint makes them durable before each fence records them.
		// Small non-unique, non-columnar batches apply directly through
		// durable.Table.Update without BeginRedoOwned/EndRedoOwned so each
		// bounded chunk is synced to the WAL journal and absorbed into
		// primaryUnifiedOverlay instead of forcing checkpointBufferedLocked
		// to fold the overlay after every commit. The sealed stage file still
		// guarantees whole-statement crash atomicity until removed.
		collection := st.table.collection
		redoOwned := st.ingest || st.unique || st.table.isColumnar() || set.count > txStageSortedIngestMinRows
		if redoOwned {
			if err := collection.BeginRedoOwned(); err != nil {
				return err
			}
		}
		if st.ingest {
			if err := s.applyIngestTable(ti); err != nil {
				return err
			}
			sinceFence = 0
			continue
		}
		vrtSchema := collection.TypedTupleSchema()
		var vrtBuf []byte
		chunk.reset(st.table)
		for pass := st.firstPass(); pass <= st.finalPass(); pass++ {
			start := uint64(0)
			if ti == s.mark.table {
				if pass < s.mark.pass {
					continue
				}
				if pass == s.mark.pass {
					start = s.mark.ordinal
				}
			}
			for i := start; i < set.count; i++ {
				key, doc, remove, existed, err := set.stageEntry(i)
				if err != nil {
					return err
				}
				var del bool
				switch {
				case st.unique && pass == 0:
					if !existed {
						continue
					}
					del, doc = true, nil
				case st.unique:
					if remove {
						continue
					}
				case remove && !existed:
					continue
				default:
					del = remove
				}
				if !del && vrtSchema != nil {
					if enc, ok := encoder.append(vrtBuf[:0], vrtSchema, doc); ok {
						vrtBuf = enc
						doc = enc
					}
				}
				if chunk.full(key, doc) {
					if err := chunk.flush(); err != nil {
						return err
					}
				}
				chunk.add(key, doc, del)
				sinceFence += uint64(len(key) + len(doc))
				if sinceFence >= txStageFenceBytes {
					if err := chunk.flush(); err != nil {
						return err
					}
					if redoOwned {
						if err := collection.CheckpointRedoOwned(); err != nil {
							return err
						}
					}
					if err := s.fence(txStageMark{ti, pass, i + 1}); err != nil {
						return err
					}
					sinceFence = 0
				}
			}
			if err := chunk.flush(); err != nil {
				return err
			}
		}
		if redoOwned {
			if err := collection.EndRedoOwned(); err != nil {
				return err
			}
		}
		if err := s.fence(txStageMark{ti + 1, 0, 0}); err != nil {
			return err
		}
		sinceFence = 0
	}
	return nil
}

// stageEntry returns entry i for apply after checking it against its region
// and its checksum. key and doc point into the mapping.
func (w *txSpillSet) stageEntry(i uint64) (key, doc []byte, remove, existed bool, err error) {
	e := w.entry(i)
	if e.region >= uint64(len(w.data)) {
		return nil, nil, false, false, fmt.Errorf("%w: entry %d names data region %d", errStagedCommitCorrupt, i, e.region)
	}
	mem := w.data[e.region].mem
	keyEnd, c1 := bits.Add64(e.off, uint64(e.keyLen), 0)
	docEnd, c2 := bits.Add64(keyEnd, e.docLen, 0)
	if c1 != 0 || c2 != 0 || docEnd > uint64(len(mem)) {
		return nil, nil, false, false, fmt.Errorf("%w: entry %d lies outside its region", errStagedCommitCorrupt, i)
	}
	key, doc = mem[e.off:keyEnd:keyEnd], mem[keyEnd:docEnd:docEnd]
	w.sp.touch(uint64(e.keyLen) + e.docLen)
	if w.spillImageSum(byteview.String(key), doc, e.flags) != e.sum {
		return nil, nil, false, false, fmt.Errorf("%w: entry %d checksum", errStagedCommitCorrupt, i)
	}
	return key, doc, e.flags&txSpillFlagRemove != 0, e.flags&txSpillFlagExisted != 0, nil
}

// recoverTxStageLocked rolls a format-1 stage forward from its newest fence,
// or discards it when it never committed.
func (d *database) recoverTxStageLocked(path string) error {
	stage, committed, err := d.openTxStage(path)
	if err != nil {
		return fmt.Errorf("vibedb: roll forward staged transaction: %w", err)
	}
	if committed {
		applyErr := d.applyStageLocked(stage)
		closeErr := stage.sp.close()
		if applyErr != nil || closeErr != nil {
			return fmt.Errorf("vibedb: roll forward staged transaction: %w", errors.Join(applyErr, closeErr))
		}
	}
	if err := d.removeStagedCommitLocked(path); err != nil {
		return fmt.Errorf("vibedb: %w", err)
	}
	return nil
}

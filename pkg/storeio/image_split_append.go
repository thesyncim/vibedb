package storeio

import (
	"encoding/binary"
	"os"

	"github.com/thesyncim/vibemem/spill"
)

func sameImageWindow(a, b RecoveryJournalHeader) bool {
	a.Capacity, a.InitialCapacity, a.RecycleCount = b.Capacity, b.InitialCapacity, b.RecycleCount
	return a == b
}

// growImage emits the two destination header slots before any record that
// exceeds its current capacity. The source may grow at a different cut.
func (dst *RecoveryPosition) growImage(d *ImageDelta, name string, n uint64) error {
	if dst.Offset > ReplicaJournalMaxBytes || n > ReplicaJournalMaxBytes-dst.Offset || n > RecoveryJournalMaxCapacityBytes {
		return ErrJournalGap
	}
	h := &dst.Header
	if dst.Offset+n > h.Capacity {
		if !h.AdaptiveCapacity || h.RecycleCount == ^uint64(0) {
			return ErrJournalGap
		}
		need := dst.Offset + n
		if need <= h.MaxCapacity {
			h.Capacity = min(h.MaxCapacity, max(h.Capacity*2, need))
		} else {
			// The source can recycle repeatedly while the replica retains
			// its original base. Grow the restore file in bounded increments
			// without changing the table's ordinary working capacity.
			const step = 1 << 20
			h.Capacity = min(ReplicaJournalMaxBytes, (need+step-1)&^(step-1))
		}
		h.RecycleCount++
		hdr, err := d.reserve(name, 0, recoveryJournalRegionStart+h.Capacity, recoveryJournalRegionStart)
		if err != nil {
			return err
		}
		if _, err = EncodeRecoveryJournalHeader(hdr, *h); err != nil {
			return err
		}
		copy(hdr[RecoveryJournalHeaderSize:], hdr[:RecoveryJournalHeaderSize])
	}
	return nil
}

// TranslateCommit consumes the private bytes returned by ReadCommit. It
// advances a copy of the replica position, published only after WAL sync.
// Source header growth is local to the source. Only the final record is
// portable across a checkpoint or structural split.
func (dst RecoveryPosition) TranslateCommit(d *ImageDelta, name string, from, to RecoveryPosition, raw []byte) (RecoveryPosition, []byte, error) {
	if from.Sequence != dst.Sequence || to.Sequence != from.Sequence+1 || to.Generation != from.Generation+1 || to.Offset <= from.Offset ||
		dst.Header.StoreID != from.Header.StoreID || dst.Header.JournalID != from.Header.JournalID || dst.Header.SectorSize != from.Header.SectorSize {
		return dst, nil, ErrJournalGap
	}
	n := to.Offset - from.Offset
	if n > uint64(len(raw)) {
		return dst, nil, ErrJournalGap
	}
	record := raw[len(raw)-int(n):]
	if dst.Offset > dst.Header.Capacity {
		return dst, nil, ErrJournalGap
	}
	*d = (*d)[:0]
	if n > dst.Header.Capacity-dst.Offset {
		if err := d.stageGrowth(name, record); err != nil {
			return dst, nil, err
		}
		if err := dst.growImage(d, name, n); err != nil {
			return dst, nil, err
		}
		data, err := d.reserve(name, dst.FileOffset(), 0, n)
		if err != nil {
			return dst, nil, err
		}
		record = data
	}
	if err := appendImageBatches(record, from.Generation, to, &dst, nil); err != nil {
		return dst, nil, err
	}
	if len(*d) > 0 {
		return dst, *d, nil
	}
	return dst, record, nil
}

// Append produces ordinary batch records for the replica's unchanged
// physical base. Structural generations carry no row mutation. Keep the
// source sequence numbers but count only actual batches on the replica.
// Conditional prepares require a matching decision in this same cut.
func (s *ImageSplit) Append(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader) (RecoveryPosition, error) {
	return s.AppendTo(d, r, name, p, dst, marker, nil)
}

// AppendTo can emit a translated cut in record-aligned entries. The caller
// keeps all entries private until the complete frame has been verified.
func (s *ImageSplit) AppendTo(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader, output *SplitOutput) (RecoveryPosition, error) {
	end := r.Position()
	if r == nil || r.hasBufferedBytes.Load() || dst.Sequence != p.Sequence || end.Sequence < p.Sequence {
		return dst, ErrJournalGap
	}
	return s.appendWindow(d, r, name, p, dst, marker, output, end, nil)
}

func (s *ImageSplit) appendWindow(d *ImageDelta, r *RecoveryJournal, name string, p, dst RecoveryPosition, marker TxnMarkerHeader, output *SplitOutput, end RecoveryPosition, pin *splitLease) (RecoveryPosition, error) {
	if dst.Header.StoreID != end.Header.StoreID || dst.Header.JournalID != end.Header.JournalID || dst.Header.SectorSize != end.Header.SectorSize {
		return dst, ErrJournalGap
	}
	var retained, head int
	var windows []splitWindow
	var file *spill.Scratch
	if pin != nil {
		retained, head, windows, file = pin.tail-pin.head, pin.head, pin.windows, &pin.file
		p.Offset = 0
	} else if !sameImageWindow(p.Header, end.Header) {
		s.mu.Lock()
		defer s.mu.Unlock()
		var ok bool
		retained, ok = s.retainedLocked(p, end)
		if !ok {
			return dst, ErrJournalGap
		}
		head, windows, file = s.head, s.windows, s.file
		p.Offset = 0
	}
	if p.Offset > end.Offset {
		return dst, ErrJournalGap
	}
	n := uint64(retained) + end.Offset - p.Offset
	// A confirmed chain can contain only structural changes. Validate
	// every boundary below, without reserving a replica entry.
	if (n == 0) != (end.Sequence == p.Sequence) || (n == 0 && len(windows) == 0) {
		return dst, ErrJournalGap
	}
	var data []byte
	var err error
	var packed packedAppend
	frame := *d
	if output != nil && n != 0 {
		if len(name) > 255 {
			return dst, ErrJournalGap
		}
		packed.borrowBlocks()
		defer packed.release()
		packed.out = frame
		packed.name = name
		// Match buffered replay's final capacity and recycle count. A
		// larger backlog still grows one journal window at a time.
		if n <= RecoveryJournalMaxCapacityBytes {
			if err := packed.streamGrowth(output, &dst, n); err != nil {
				return dst, err
			}
		}
	} else if n > RecoveryJournalMaxCapacityBytes {
		return dst, ErrImageOverflow
	} else if n != 0 {
		if err := dst.growImage(d, name, n); err != nil {
			return dst, err
		}
		data, err = d.reserve(name, dst.FileOffset(), 0, n)
		frame = *d
		if err == ErrJournalGap {
			if err = packed.begin(*d, name, dst.FileOffset(), n); err != nil {
				return dst, err
			}
			defer packed.release()
			frame = packed.out[:packed.start]
		} else if err != nil {
			return dst, err
		} else {
			if retained != 0 {
				if file != nil {
					if err := readImageSpill(file, data[:retained], int64(head)); err != nil {
						return dst, ErrJournalGap
					}
				} else {
					copy(data, s.raw)
				}
			}
			if _, err = r.file.ReadAt(data[retained:], int64(p.FileOffset())); err != nil {
				return dst, err
			}
		}
	}
	// Resolve the marker after reserve, which can move the backing array.
	var bindings splitBindings
	if n != 0 && marker.MarkerID != ([16]byte{}) && len(frame) > 0 {
		frameSize := len(frame)
		entry, off, _, raw, err := frame.Take()
		if err != nil {
			return dst, err
		}
		if string(entry) == "txn.vtm" {
			if off == 0 {
				if len(raw) < txnMarkerRegionStart {
					return dst, ErrJournalGap
				}
				raw = raw[txnMarkerRegionStart:]
			}
			bindings.marker = marker
			bindings.offset = frameSize - len(frame) - len(raw)
			bindings.decisions.Reset(raw)
		}
	}
	at := 0
	for i, w := range windows {
		if i > 0 && (w.base != p.Generation || w.baseSequence()+1 != dst.Sequence || w.start != 0) {
			return dst, ErrJournalGap
		}
		stop := at + int(w.end-w.start)
		if stop > retained {
			return dst, ErrJournalGap
		}
		limit := RecoveryPosition{Generation: w.generation, Sequence: w.sequence}
		if packed.read != nil {
			var memory []byte
			if file == nil {
				memory = s.raw[at:stop]
			}
			err = packed.splitWindow(output, nil, file, int64(head+at), memory, stop-at, p.Generation, limit, &dst, &bindings)
		} else {
			err = appendImageBatches(data[at:stop], p.Generation, limit, &dst, &bindings)
		}
		if err != nil {
			if output != nil || err == ErrImageOverflow {
				return dst, err
			}
			// A retained range may have moved back from disk.
			return dst, ErrJournalGap
		}
		p.Generation = end.Header.BaseGeneration
		if i+1 < len(windows) {
			p.Generation = windows[i+1].base
		}
		if p.Generation != w.generation && p.Generation != w.generation+1 {
			return dst, ErrJournalGap
		}
		at = stop
	}
	if at != retained {
		return dst, ErrJournalGap
	}
	if packed.read != nil {
		if pin != nil {
			err = packed.splitWindow(output, nil, file, int64(pin.suffix), nil, int(n)-retained, p.Generation, end, &dst, &bindings)
		} else {
			err = packed.splitWindow(output, r.file, nil, int64(p.FileOffset()), nil, int(n)-retained, p.Generation, end, &dst, &bindings)
		}
		if err != nil {
			return dst, err
		}
		if output != nil {
			return dst, nil
		}
		return dst, packed.finish(d)
	}
	if err := appendImageBatches(data[retained:], p.Generation, end, &dst, &bindings); err != nil {
		return dst, err
	}
	return dst, nil
}

// splitWindow translates one record at a time in private read scratch.
// In-memory retention must remain byte-identical for a retry.
func (a *packedAppend) splitWindow(output *SplitOutput, file *os.File, scratch *spill.Scratch, base int64, memory []byte, length int, source uint64, end RecoveryPosition, dst *RecoveryPosition, b *splitBindings) error {
	stream := recoveryRecordStream{file: file, scratch: scratch, capacity: uint64(length), buffer: a.read[:0]}
	if file == nil && scratch == nil {
		stream.buffer = memory
	}
	individual := false
	if output != nil && length > 0 {
		if err := a.streamGrowth(output, dst, uint64(length)); err != nil {
			return err
		}
		a.buf = a.raw[:0]
		count := end.Sequence - dst.Sequence
		if end.Sequence <= dst.Sequence || end.Generation < source || end.Generation-source != count ||
			count > uint64(length)/max(uint64(dst.Header.SectorSize), RecoveryJournalRecordPrefixSize+RecoveryJournalRecordTrailerSize) || dst.Generation > ^uint64(0)-count {
			return ErrJournalGap
		}
		// Small windows fit one entry. A minimum-sized window with whole
		// sectors has exactly one per record. For wide rows, use individual
		// entries so sizing never needs to inspect record boundaries.
		header := uint64(21 + len(a.name))
		room := uint64(cap(a.buf)) - header
		var entries uint64
		if b.decisions.raw == nil {
			switch n := uint64(length); {
			case n <= room:
				entries = 1
			case dst.Header.SectorSize == RecoveryJournalMinSectorSize && n == count*RecoveryJournalMinSectorSize:
				per := room / RecoveryJournalMinSectorSize
				entries = (count + per - 1) / per
			case n > count*(room/2):
				entries, individual = count, true
			}
		}
		if output.Write == nil {
			if entries == 0 {
				var err error
				entries, err = stream.countImageEntries(base, dst, room, count, source, b)
				if err != nil {
					return err
				}
			}
			output.Size += uint64(length) + entries*header
			dst.Offset += uint64(length)
			dst.Generation += count
			dst.Sequence = end.Sequence
			return nil
		}
	}
	// One private buffer serves all wide records in the window. File
	// reads and retained-memory translation never share a source.
	var wide splitRecordBuffer
	defer wide.release()
	for at := uint64(0); at < stream.capacity; {
		n, err := stream.imageRecordLength(at, dst.Header.SectorSize, base)
		if err != nil {
			return err
		}
		if output != nil && n > imageBlock && (file != nil || scratch != nil) {
			prefix := stream.buffer[at-stream.start:]
			kind := binary.LittleEndian.Uint16(prefix[4:])
			if kind == RecoveryRecordKindBatch || kind == RecoveryRecordKindConditionalBatch {
				if err := a.streamLargeBatch(output, &stream, at, base, n, source, dst, b); err != nil {
					return err
				}
				source++
				at += uint64(n)
				continue
			}
		}
		raw, err := stream.imageRecordBody(at, base, n, &wide)
		if err != nil {
			return err
		}
		if file == nil && scratch == nil && (source != dst.Generation || (output != nil && len(raw) > imageBlock-21-len(a.name))) {
			// Translation writes the generation and checksum. Also isolate
			// oversized bodies passed directly to the sink.
			buf := a.read[:]
			if len(raw) > len(buf) {
				buf = wide.reserve(len(raw))
			}
			raw = append(buf[:0], raw...)
		}
		// Appending the previous block may have moved the marker.
		if b.decisions.raw != nil {
			b.decisions.raw = a.out[b.offset : b.offset+len(b.decisions.raw)]
		}
		limit := RecoveryPosition{Generation: source + 1, Sequence: dst.Sequence + 1}
		if err = appendImageBatches(raw, source, limit, dst, b); err != nil {
			return err
		}
		if output != nil {
			err = a.streamRecord(output, raw, dst.FileOffset()-uint64(len(raw)))
			if err == nil && individual && len(a.buf) != 0 {
				err = a.flushRecords(output)
			}
		} else {
			err = a.write(raw)
		}
		if err != nil {
			return err
		}
		at += uint64(len(raw))
		source++
	}
	if dst.Sequence != end.Sequence || source != end.Generation {
		return ErrJournalGap
	}
	if output != nil && len(a.buf) > 0 {
		return a.flushRecords(output)
	}
	return nil
}

// Verify every original checksum and boundary before translating the
// generation in private output scratch. Never modify the source bytes.
func appendImageBatches(data []byte, source uint64, end RecoveryPosition, dst *RecoveryPosition, bindings *splitBindings) error {
	for len(data) > 0 {
		rec, k, e := scanRecoveryRecord(data, dst.Header.SectorSize, dst.Sequence, nil, true)
		if e != nil {
			return e
		}
		if rec.Generation != source+1 || k <= 0 || k > len(data) {
			return ErrJournalGap
		}
		switch rec.Kind {
		case RecoveryRecordKindPut, RecoveryRecordKindDelete:
			// A row checkpoint preserves logical generations. A structural
			// translation would require rewriting the keyed record checksum.
			if source != dst.Generation {
				return ErrJournalGap
			}
		case RecoveryRecordKindBatch:
		case RecoveryRecordKindConditionalBatch:
			if bindings == nil || !bindings.translate(dst.Header, rec, dst.Generation+1) {
				return ErrJournalGap
			}
		default:
			return ErrJournalGap
		}
		source++
		dst.Generation++
		dst.Sequence++
		dst.Offset += uint64(k)
		if source == dst.Generation {
			data = data[k:]
			continue
		}
		rewriteBatchGeneration(data, dst.Generation)
		data = data[k:]
	}
	if dst.Sequence != end.Sequence || source != end.Generation {
		return ErrJournalGap
	}
	return nil
}

// rewriteBatchGeneration updates a verified batch in private scratch. Both
// publication and restart use the same checksum boundary in either direction.
func rewriteBatchGeneration(data []byte, generation uint64) {
	binary.LittleEndian.PutUint64(data[16:], generation)
	body := RecoveryJournalRecordPrefixSize + int(binary.LittleEndian.Uint32(data[28:]))
	sum := PageChecksum(data[:body])
	binary.LittleEndian.PutUint32(data[body:], sum)
	binary.LittleEndian.PutUint32(data[body+4:], ^sum)
}

// splitBindings borrows one verified decision suffix for a single table.
// A missing decision must never turn a skipped prepare into a commit.
type splitBindings struct {
	marker       TxnMarkerHeader
	decisions    ImageDecisions
	next, offset int
}

func (b *splitBindings) translate(h RecoveryJournalHeader, rec RecoveryRecord, generation uint64) bool {
	d := &b.decisions
	if ok, err := d.committed(h, rec, b.marker, &b.next); err != nil || !ok || generation == 0 {
		return false
	}
	if generation == rec.Generation {
		return true
	}
	for i := range d.refs[:d.count] {
		ref := &d.refs[i]
		if ref.StoreID == h.StoreID && ref.JournalID == h.JournalID && ref.PreparedGeneration == rec.Generation {
			ref.PreparedGeneration = generation
			raw := d.raw[d.offset : d.offset+d.length]
			// committed already checked every identity and the original
			// checksum. Only the last word of this reference changes.
			at := TxnMarkerRecordPrefixSize + (i+1)*TxnTableRefSize - 8
			binary.LittleEndian.PutUint64(raw[at:], generation)
			body := TxnMarkerRecordPrefixSize + d.count*TxnTableRefSize
			sum := PageChecksum(raw[:body])
			binary.LittleEndian.PutUint32(raw[body:], sum)
			binary.LittleEndian.PutUint32(raw[body+4:], ^sum)
			return true
		}
	}
	return false
}

// splitRecordBuffer borrows the existing large split slot. Exceptional
// records above the retention budget live only for this replay window.
type splitRecordBuffer []byte

func (b *splitRecordBuffer) reserve(n int) []byte {
	if cap(*b) < n {
		if n > splitRetentionBytes {
			*b = make([]byte, n)
		} else {
			*b = borrowSplit(n, n, splitRetentionBytes)
		}
	}
	return (*b)[:n]
}

func (b *splitRecordBuffer) release() {
	if cap(*b) > 0 && cap(*b) <= splitRetentionBytes {
		releaseSplit(*b)
	}
}

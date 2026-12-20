package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"unsafe"
)

// One file holds up to maxSpillFanIn sorted runs. Once full, merge
// them into a single run at the next level and retire the whole file.
// Each sort order needs only logarithmically many files.
type groupBatch struct {
	idleBytes  int64
	file       portalFile
	used, live int
	sections   [maxSpillFanIn]*groupSection
	runs       [maxSpillFanIn]spillRun
	next       *groupBatch
	heads      [maxSpillFanIn]*groupCursor
	heap       groupHeap
	frame, num []byte
	spare      fileGroup
	carry      []byte
}

type groupSection struct {
	batch           *groupBatch
	cursor          groupCursor
	start, end, pos int64
}

func (s *groupSection) Read(p []byte) (int, error) {
	if s.pos >= s.end {
		return 0, io.EOF
	}
	p = p[:min(int64(len(p)), s.end-s.pos)]
	n, err := s.batch.file.f.ReadAt(p, s.pos)
	s.pos += int64(n)
	if err == io.EOF && s.pos < s.end {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *groupPageStream) beginBatch() {
	m := &r.manager
	b := takeGroupBatch(m.phase)
	if b == nil {
		b = new(groupBatch)
	}
	// Group keys determine equality in phase zero. After reduction, each
	// group has a unique ordinal and the result comparator may order it.
	if m.phase == 1 {
		b.heap.order = r.order
	}
	m.batch[m.phase] = b
}

func clearDecoded(g fileGroup, buf []byte) (fileGroup, []byte) {
	if cap(buf) > 1024 {
		buf = nil
	}
	if cap(g.scalars) > 4 || cap(g.accs) > 8 {
		return fileGroup{}, buf
	}
	clear(g.accs)
	clear(g.scalars)
	return fileGroup{scalars: g.scalars, accs: g.accs}, buf
}

func (b *groupBatch) release(phase int) error {
	err := b.file.close()
	if next := b.next; next != nil {
		b.next = nil
		if e := next.release(2); e != nil {
			err = errors.Join(err, e)
		}
	}
	b.file = portalFile{}
	b.idleBytes = int64(unsafe.Sizeof(*b))
	for _, s := range b.sections {
		if s == nil {
			break
		}
		c := &s.cursor
		g, buf := clearDecoded(c.group, c.fr.buf)
		rd := c.fr.r
		rd.Reset(nil)
		b.idleBytes += decodedBytes(g, buf) + int64(rd.Size()) + int64(unsafe.Sizeof(*s)+unsafe.Sizeof(*rd))
		*c = groupCursor{group: g, fr: spillFrameReader{r: rd, buf: buf}}
	}
	b.spare, b.carry = clearDecoded(b.spare, b.carry)
	b.used, b.live = 0, 0
	clear(b.runs[:])
	clear(b.heads[:])
	b.heap = groupHeap{}
	if cap(b.frame) > 4096 {
		b.frame = nil
	}
	b.num = nil
	if err == nil {
		b.idleBytes += decodedBytes(b.spare, b.carry) + int64(cap(b.frame))
		putGroupBatch(phase, b)
	}
	return err
}

func (b *groupBatch) writeGroup(m *spillManager, g fileGroup) error {
	b.frame = append(b.frame[:0], 0, 0, 0, 0)
	b.frame = appendSpillGroup(b.frame, g, &b.num)
	if uint64(len(b.frame)-4) > 1<<32-1 {
		return errors.New("query: group frame exceeds 4 GiB")
	}
	binary.LittleEndian.PutUint32(b.frame, uint32(len(b.frame)-4))
	n := int64(len(b.frame))
	if m.limit >= 0 && n > m.limit-m.live {
		return &SpillBudgetError{Bytes: saturatedBytes(m.live, n), Limit: m.limit}
	}
	if err := b.file.write(b.frame); err != nil {
		return err
	}
	m.live = saturatedBytes(m.live, n)
	return nil
}

func (b *groupBatch) write(m *spillManager, groups []fileGroup) (spillRun, error) {
	if err := b.prepare(m.dir); err != nil {
		return spillRun{}, err
	}
	start := b.file.offset
	for i, g := range groups {
		if err := cancellationCheckpoint(m.cancel, i); err != nil {
			return spillRun{}, err
		}
		if err := b.writeGroup(m, g); err != nil {
			return spillRun{}, err
		}
	}
	return b.finish(m, start)
}

func (b *groupBatch) finish(m *spillManager, start int64) (spillRun, error) {
	if err := b.file.flush(); err != nil {
		return spillRun{}, err
	}
	s := b.sections[b.used]
	if s == nil {
		s = &groupSection{batch: b}
		s.cursor.fr.r = bufio.NewReaderSize(s, 512)
		b.sections[b.used] = s
	}
	b.used++
	b.live++
	s.start, s.end = start, b.file.offset
	run := spillRun{section: s, size: s.end - start}
	b.runs[b.used-1] = run
	m.runs++
	m.size = saturatedBytes(m.size, run.size)
	return run, nil
}

func (s *groupSection) open(budget *aggregateBudget, cols []planColumn, scalars int) (*groupCursor, error) {
	c := &s.cursor
	s.pos = s.start
	c.fr.r.Reset(s)
	c.fr.remaining = s.end - s.start
	c.borrow = true
	c.budget, c.columns, c.groupScalars = budget, cols, scalars
	if err := c.next(); err != nil {
		return nil, err
	}
	return c, nil
}

// A complete run is flushed before any reader starts. At most one
// writer owns a window across levels, including nested ordinal merges.
func (b *groupBatch) prepare(dir string) error {
	if b.file.f == nil {
		return b.file.openIn(dir)
	}
	if b.file.window == nil {
		b.file.startBlock()
	}
	return nil
}

func (b *groupBatch) stopWriting() {
	if b.file.window != nil {
		putPortalBlock(b.file.window)
		b.file.window = nil
		b.file.first = nil
		b.file.buf = nil
	}
}

func (b *groupBatch) promote(m *spillManager) error {
	b.stopWriting()
	if b.next == nil {
		b.next = takeGroupBatch(2)
		if b.next == nil {
			b.next = new(groupBatch)
		}
	}
	next := b.next
	next.heap.order = b.heap.order
	if err := next.prepare(m.dir); err != nil {
		return err
	}
	start := next.file.offset
	err := m.mergeGroups(b.runs[:b.used], func(g fileGroup) error {
		err := next.writeGroup(m, g)
		releasePageGroup(m.budget, g)
		return err
	})
	if err != nil {
		return err
	}
	if _, err = next.finish(m, start); err != nil {
		return err
	}
	next.stopWriting()
	for _, run := range b.runs[:b.used] {
		if err = m.remove(run); err != nil {
			return err
		}
	}
	b.file = portalFile{}
	b.used = 0
	if next.used == maxSpillFanIn {
		return next.promote(m)
	}
	return nil
}

// Fold partial lower levels only if the final heap cannot read them
// all directly. Distinct phases own separate heaps and run directories.
func (r *groupPageStream) finalRuns() ([]spillRun, error) {
	m := &r.manager
	root := m.batch[m.phase]
	if root == nil {
		return nil, nil
	}
	for {
		n := 0
		var first *groupBatch
		for b := root; b != nil; b = b.next {
			b.stopWriting()
			if b.used > 0 && first == nil {
				first = b
			}
			n += b.used
		}
		if n <= maxSpillFanIn {
			runs := root.runs[:root.used]
			for b := root.next; b != nil; b = b.next {
				runs = append(runs, b.runs[:b.used]...)
			}
			return runs, nil
		}
		if err := first.promote(m); err != nil {
			return nil, err
		}
	}
}

package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"sync/atomic"
)

// Pack the first merge frontier into one file per sort order. These
// runs are retired together, so no holes or free list are needed. Larger
// frontiers continue through the ordinary leveled run merger.
type groupBatch struct {
	file       portalFile
	used, live int
	sections   [maxSpillFanIn]*groupSection
	runs       [maxSpillFanIn]spillRun
	levels     [maxSpillFanIn]uint8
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

var idleGroupBatches [2]atomic.Pointer[groupBatch]

func (r *groupPageStream) beginBatch() error {
	m := &r.manager
	// Caller-selected directories use the manager's ordinary file lifecycle.
	if m.dir != "" {
		return nil
	}
	b := idleGroupBatches[m.phase].Swap(nil)
	if b == nil {
		b = new(groupBatch)
	}
	m.batch[m.phase] = b
	r.runs = b.runs[:0]
	r.levels = b.levels[:0]
	return b.file.open()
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
	b.file = portalFile{}
	for _, s := range b.sections[:b.used] {
		c := &s.cursor
		g, buf := clearDecoded(c.group, c.fr.buf)
		rd := c.fr.r
		rd.Reset(nil)
		*c = groupCursor{group: g, fr: spillFrameReader{r: rd, buf: buf}}
	}
	b.spare, b.carry = clearDecoded(b.spare, b.carry)
	b.used, b.live = 0, 0
	clear(b.runs[:])
	clear(b.heads[:])
	b.heap.items = nil
	if cap(b.frame) > 4096 {
		b.frame = nil
	}
	b.num = nil
	if err == nil {
		idleGroupBatches[phase].CompareAndSwap(nil, b)
	}
	return err
}

func (b *groupBatch) write(m *spillManager, groups []fileGroup) (spillRun, error) {
	start := b.file.offset
	for i, g := range groups {
		if err := cancellationCheckpoint(m.cancel, i); err != nil {
			return spillRun{}, err
		}
		b.frame = append(b.frame[:0], 0, 0, 0, 0)
		b.frame = appendSpillGroup(b.frame, g, &b.num)
		if uint64(len(b.frame)-4) > 1<<32-1 {
			return spillRun{}, errors.New("query: group frame exceeds 4 GiB")
		}
		binary.LittleEndian.PutUint32(b.frame, uint32(len(b.frame)-4))
		n := int64(len(b.frame))
		if m.limit >= 0 && n > m.limit-m.live {
			return spillRun{}, &SpillBudgetError{Bytes: saturatedBytes(m.live, n), Limit: m.limit}
		}
		if err := b.file.write(b.frame); err != nil {
			return spillRun{}, err
		}
		m.live = saturatedBytes(m.live, n)
	}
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
	m.runs++
	m.size = saturatedBytes(m.size, run.size)
	return run, nil
}

func (s *groupSection) open(budget *aggregateBudget, cols []planColumn, scalars int) (*groupCursor, error) {
	c := &s.cursor
	s.pos = s.start
	c.fr.r.Reset(s)
	c.fr.remaining = s.end - s.start
	c.borrow, c.managed = true, true
	c.budget, c.columns, c.groupScalars = budget, cols, scalars
	if err := c.next(); err != nil {
		return nil, err
	}
	return c, nil
}

package query

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"reflect"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	groupWriteBufBytes = 256 << 10
	groupWriteBufMax   = 1 << 20
	groupReadBufBytes  = 256 << 10
	groupReadBufMax    = 1 << 20
)

var (
	groupWriteBufPool = memlife.NewBytePool(groupWriteBufBytes, groupWriteBufMax)
	groupReadBufPool  = memlife.NewBytePool(groupReadBufBytes, groupReadBufMax)
)

// One file holds up to maxSpillFanIn sorted runs. Once full, merge
// them into a single run at the next level and retire the whole file.
// Each sort order needs only logarithmically many files.
// Writes are coalesced into a pooled 256 KiB buffer and only open the backing
// file once a batch exceeds the buffer; disk-backed sections read through
// pooled 256 KiB read buffers.
type groupBatch struct {
	idleBytes  int64
	file       portalFile
	wbuf       *[]byte
	flushed    int64
	dir        string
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
	rbuf            *[]byte
	rpos, rlen      int
}

func (s *groupSection) releaseReadBuf() {
	if s.rbuf != nil {
		groupReadBufPool.Put(s.rbuf)
		s.rbuf = nil
	}
	s.rpos, s.rlen = 0, 0
}

func (s *groupSection) Read(p []byte) (int, error) {
	if s.pos >= s.end {
		return 0, io.EOF
	}
	if s.batch.flushed == 0 {
		n := copy(p, (*s.batch.wbuf)[s.pos:s.end])
		s.pos += int64(n)
		return n, nil
	}
	if s.rpos >= s.rlen {
		if s.rbuf == nil {
			s.rbuf = groupReadBufPool.Get(groupReadBufBytes)
		}
		want := int(min(s.end-s.pos, int64(groupReadBufBytes)))
		n, err := s.batch.file.f.ReadAt((*s.rbuf)[:want], s.pos)
		if n > 0 {
			s.rpos, s.rlen = 0, n
			if err != nil && err != io.EOF {
				copied := copy(p, (*s.rbuf)[:n])
				s.rpos += copied
				s.pos += int64(copied)
				return copied, err
			}
		} else {
			if err == io.EOF && s.pos < s.end {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
	}
	n := copy(p, (*s.rbuf)[s.rpos:s.rlen])
	s.rpos += n
	s.pos += int64(n)
	return n, nil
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

func (b *groupBatch) releaseReadBufs() {
	for _, s := range b.sections {
		if s == nil {
			break
		}
		s.releaseReadBuf()
	}
}

func (b *groupBatch) release(phase int) error {
	b.releaseReadBufs()
	if b.wbuf != nil {
		groupWriteBufPool.Put(b.wbuf)
		b.wbuf = nil
	}
	b.flushed = 0
	b.dir = ""
	err := b.file.close()
	if next := b.next; next != nil {
		b.next = nil
		if e := next.release(2); e != nil {
			err = errors.Join(err, e)
		}
	}
	b.file = portalFile{}
	b.idleBytes = int64(reflect.TypeFor[groupBatch]().Size())
	for _, s := range b.sections {
		if s == nil {
			break
		}
		c := &s.cursor
		g, buf := clearDecoded(c.group, c.fr.buf)
		rd := c.fr.r
		rd.Reset(nil)
		b.idleBytes += decodedBytes(g, buf) + int64(rd.Size()) + int64(reflect.TypeFor[groupSection]().Size()+reflect.TypeFor[bufio.Reader]().Size())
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

func (b *groupBatch) ensureDiskFile() error {
	if b.file.f != nil {
		return nil
	}
	b.file.offset = 0
	if err := b.file.openIn(b.dir); err != nil {
		return err
	}
	if b.file.window != nil {
		b.file.window.put()
		b.file.window = nil
		b.file.first = nil
		b.file.buf = nil
	}
	return nil
}

func (b *groupBatch) flushToDisk() error {
	if b.wbuf == nil || len(*b.wbuf) == 0 {
		return nil
	}
	if err := b.ensureDiskFile(); err != nil {
		return err
	}
	n, err := b.file.f.Write(*b.wbuf)
	if err != nil {
		return err
	}
	b.flushed += int64(n)
	b.file.offset = b.flushed
	*b.wbuf = (*b.wbuf)[:0]
	return nil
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
	if len(*b.wbuf)+len(b.frame) > groupWriteBufBytes {
		if err := b.flushToDisk(); err != nil {
			return err
		}
		if len(b.frame) >= groupWriteBufBytes {
			if err := b.ensureDiskFile(); err != nil {
				return err
			}
			written, err := b.file.f.Write(b.frame)
			if err != nil {
				return err
			}
			b.flushed += int64(written)
			b.file.offset = b.flushed
			m.live = saturatedBytes(m.live, n)
			return nil
		}
	}
	*b.wbuf = append(*b.wbuf, b.frame...)
	m.live = saturatedBytes(m.live, n)
	return nil
}

func (b *groupBatch) write(m *spillManager, groups []fileGroup) (spillRun, error) {
	if err := b.prepare(m.dir); err != nil {
		return spillRun{}, err
	}
	start := b.flushed + int64(len(*b.wbuf))
	for i, g := range groups {
		if err := m.cancel.checkpoint(i); err != nil {
			return spillRun{}, err
		}
		if err := b.writeGroup(m, g); err != nil {
			return spillRun{}, err
		}
	}
	return b.finish(m, start)
}

func (b *groupBatch) finish(m *spillManager, start int64) (spillRun, error) {
	s := b.sections[b.used]
	if s == nil {
		s = &groupSection{batch: b}
		s.cursor.fr.r = bufio.NewReaderSize(s, 4096)
		b.sections[b.used] = s
	}
	b.used++
	b.live++
	s.start, s.end = start, b.flushed+int64(len(*b.wbuf))
	s.rpos, s.rlen = 0, 0
	run := spillRun{section: s, size: s.end - start}
	b.runs[b.used-1] = run
	m.runs++
	m.size = saturatedBytes(m.size, run.size)
	return run, nil
}

func (s *groupSection) open(budget *aggregateBudget, cols []planColumn, scalars int) (*groupCursor, error) {
	c := &s.cursor
	s.pos = s.start
	s.rpos, s.rlen = 0, 0
	c.fr.r.Reset(s)
	c.fr.remaining = s.end - s.start
	c.budget, c.columns, c.groupScalars = budget, cols, scalars
	if err := c.next(); err != nil {
		return nil, err
	}
	return c, nil
}

// A complete run is flushed before any reader starts. At most one
// writer owns a window across levels, including nested ordinal merges.
func (b *groupBatch) prepare(dir string) error {
	b.dir = dir
	if b.file.f == nil {
		b.file.offset = 0
	}
	if b.wbuf == nil {
		b.wbuf = groupWriteBufPool.Get(groupWriteBufBytes)
	}
	return nil
}

func (b *groupBatch) stopWriting() error {
	if b.flushed > 0 {
		if err := b.flushToDisk(); err != nil {
			return err
		}
		if b.wbuf != nil {
			groupWriteBufPool.Put(b.wbuf)
			b.wbuf = nil
		}
	} else if b.wbuf != nil {
		// Let spillManager.remove subtract the exact batch size when all runs
		// stayed in memory; prepare resets offset before any future openIn.
		b.file.offset = int64(len(*b.wbuf))
	}
	if b.file.window != nil {
		b.file.window.put()
		b.file.window = nil
		b.file.first = nil
		b.file.buf = nil
	}
	return nil
}

func (b *groupBatch) promote(m *spillManager) error {
	if err := b.stopWriting(); err != nil {
		return err
	}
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
	start := next.flushed + int64(len(*next.wbuf))
	err := m.mergeGroups(b.runs[:b.used], func(g fileGroup) error {
		err := next.writeGroup(m, g)
		m.budget.releasePageGroup(g)
		return err
	})
	b.releaseReadBufs()
	if err != nil {
		return err
	}
	if _, err = next.finish(m, start); err != nil {
		return err
	}
	if err = next.stopWriting(); err != nil {
		return err
	}
	for _, run := range b.runs[:b.used] {
		if err = m.remove(run); err != nil {
			return err
		}
	}
	b.file = portalFile{}
	b.flushed = 0
	if b.wbuf != nil {
		*b.wbuf = (*b.wbuf)[:0]
	}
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
			if err := b.stopWriting(); err != nil {
				return nil, err
			}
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

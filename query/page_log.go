package query

import (
	"encoding/binary"
	"errors"
	"io"

	"github.com/thesyncim/vibemem/memlife"
	"github.com/thesyncim/vibemem/spill"
)

const (
	pageLogMemory = 256 << 10
	pageLogWindow = 32 << 10
	pageLogRetain = 2 * pageLogMemory
)

var (
	errPageLogCorrupt = errors.New("query: invalid join input log")
	pageLogPool       = memlife.NewBytePool(0, pageLogRetain)
)

type scratchBudget struct {
	dir         string
	used, limit int64
}

func (b *scratchBudget) charge(n int) error {
	b.used += int64(n)
	if b.limit >= 0 && b.used > b.limit {
		return &SpillBudgetError{Bytes: b.used, Limit: b.limit}
	}
	return nil
}

type pageLog struct {
	budget  *scratchBudget
	memory  *[]byte
	base    int64
	end     int64
	docs    int
	pages   int
	size    int
	sink    PageSink
	file    spill.Scratch
	spilled bool
	keep    bool
	ended   bool
}

func (l *pageLog) append(doc []byte, rows int) error {
	if l.memory == nil {
		l.memory = pageLogPool.Get(len(doc) + 4)
	}
	if len(*l.memory) != 0 && len(*l.memory)+len(doc) > pageLogMemory && (l.keep || rows > l.size) {
		if err := l.flush(); err != nil {
			return err
		}
	}
	*l.memory = binary.LittleEndian.AppendUint32(*l.memory, uint32(len(doc)))
	*l.memory = append(*l.memory, doc...)
	l.end += 4 + int64(len(doc))
	l.docs++
	return nil
}

func (l *pageLog) flush() error {
	b := *l.memory
	if len(b) == 0 {
		return nil
	}
	if err := l.budget.charge(len(b)); err != nil {
		return err
	}
	if !l.spilled {
		f, err := spill.OpenScratch(l.budget.dir)
		if err != nil {
			return err
		}
		l.file, l.spilled = f, true
	}
	if _, err := l.file.WriteAt(b, l.base); err != nil {
		return err
	}
	l.base += int64(len(b))
	*l.memory = b[:0]
	return nil
}

func (l *pageLog) fill(src PageSource, input, largest int) error {
	if !l.keep && l.memory != nil {
		l.base, *l.memory = l.end, (*l.memory)[:0]
	}
	l.size = min(largest, 32<<min(2*l.pages, 16))
	l.pages++
	l.sink = PageSink{log: l}
	more, err := src.ReadPage(input, l.size, &l.sink)
	l.ended = !more
	return err
}

func (l *pageLog) close() error {
	var err error
	if l.spilled {
		err = l.file.Close()
	}
	pageLogPool.Put(l.memory)
	*l = pageLog{}
	return err
}

type pageLogReader struct {
	at     int64
	window []byte
	from   int64
}

func (r *pageLogReader) next(l *pageLog) ([]byte, error) {
	if r.at >= l.base {
		b := (*l.memory)[r.at-l.base:]
		n := int64(binary.LittleEndian.Uint32(b))
		r.at += 4 + n
		return b[4 : 4+n : 4+n], nil
	}
	b, err := r.load(l, 4)
	if err != nil {
		return nil, err
	}
	n := int(binary.LittleEndian.Uint32(b))
	if int64(n) > l.base-r.at-4 {
		return nil, errPageLogCorrupt
	}
	if b, err = r.load(l, 4+n); err != nil {
		return nil, err
	}
	r.at += 4 + int64(n)
	return b[4 : 4+n : 4+n], nil
}

func (r *pageLogReader) load(l *pageLog, n int) ([]byte, error) {
	if off := r.at - r.from; off >= 0 && off+int64(n) <= int64(len(r.window)) {
		return r.window[off : off+int64(n)], nil
	}
	size := int(min(max(int64(n), pageLogWindow), l.base-r.at))
	if size < n {
		return nil, errPageLogCorrupt
	}
	if cap(r.window) < size {
		r.window = make([]byte, size)
	}
	r.window, r.from = r.window[:size], r.at
	if _, err := l.file.ReadAt(r.window, r.at); err != nil {
		r.window = r.window[:0]
		return nil, err
	}
	return r.window[:n], nil
}

type pageMasks struct {
	words   []uint64
	file    spill.Scratch
	spilled bool
}

const pageMaskWords = 4096

func (m *pageMasks) close() error {
	clear(m.words)
	m.words = m.words[:0]
	if !m.spilled {
		return nil
	}
	m.spilled = false
	return m.file.Close()
}

func (m *pageMasks) mask(b *scratchBudget, i int, add uint64) (uint64, error) {
	if i < pageMaskWords {
		if i >= len(m.words) {
			if add == 0 {
				return 0, nil
			}
			for len(m.words) <= i {
				m.words = append(m.words, 0)
			}
		}
		m.words[i] |= add
		return m.words[i], nil
	}
	if !m.spilled {
		if add == 0 {
			return 0, nil
		}
		f, err := spill.OpenScratch(b.dir)
		if err != nil {
			return 0, err
		}
		m.file, m.spilled = f, true
	}
	off := int64(i-pageMaskWords) * 8
	var raw [8]byte
	if n, err := m.file.ReadAt(raw[:], off); err != nil && !(err == io.EOF && n == 0) {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(raw[:])
	if add&^v == 0 {
		return v, nil
	}
	if v == 0 {
		if err := b.charge(len(raw)); err != nil {
			return 0, err
		}
	}
	v |= add
	binary.LittleEndian.PutUint64(raw[:], v)
	_, err := m.file.WriteAt(raw[:], off)
	return v, err
}

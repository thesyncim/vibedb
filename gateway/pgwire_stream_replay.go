package gateway

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// A replay owns the prefix already read from one participant scan. Rewinds
// never touch the MVCC continuation. Once the compact byte log grows beyond
// the in-memory threshold, only one page stays in scratch. Each stable page
// carries its own ON-match bitmap so FULL joins need no key directory.
type joinReplay struct {
	buf                     *[]byte
	file                    *os.File
	pos, end, last          int64
	matched                 uint64
	exhausted, anti, linked bool
}

const (
	replayMemory = 32 << 10
	replayHeader = 16
)

var replayPool = sync.Pool{New: func() any { return new([]byte) }}
var errReplayCorrupt = errors.New("invalid join replay page")

func (r *joinReplay) close() {
	if r.file != nil {
		name := r.file.Name()
		r.file.Close()
		if r.linked {
			os.Remove(name)
		}
	}
	if r.buf != nil && cap(*r.buf) <= 2*replayMemory {
		*r.buf = (*r.buf)[:0]
		replayPool.Put(r.buf)
	}
	*r = joinReplay{}
}

func (r *joinReplay) rewind()    { r.pos = 0 }
func (r *joinReplay) done() bool { return r.exhausted && r.pos == r.end }

func (r *joinReplay) read(s *distributedRowStream, width int) (bool, error) {
	if err := s.ctx.Err(); err != nil {
		return false, err
	}
	if r.pos < r.end {
		return r.load(s.batch)
	}
	if r.exhausted {
		return false, nil
	}
	ok, err := s.readPageSize(width)
	if err != nil {
		return false, err
	}
	r.exhausted = len(s.shards) == 0
	if !ok {
		return false, nil
	}
	if err = r.save(s.batch); err != nil {
		return false, err
	}
	return true, nil
}

func (r *joinReplay) save(b *store.ScanBatch) error {
	if r.buf == nil {
		r.buf = replayPool.Get().(*[]byte)
	}
	data := *r.buf
	if r.file != nil {
		data = data[:0]
	}
	start := len(data)
	data = append(data, make([]byte, replayHeader)...)
	b.Snapshot().Range(func(_ string, v vibejson.RawValue) bool {
		data = binary.AppendUvarint(data, uint64(len(v.Src)))
		data = append(data, v.Src...)
		return true
	})
	size := len(data) - start
	binary.LittleEndian.PutUint64(data[start:], uint64(size))
	*r.buf = data
	if r.file == nil && len(data) > replayMemory {
		f, err := os.CreateTemp("", "vibedb-join-*")
		if err != nil {
			return err
		}
		r.file = f
		r.linked = os.Remove(f.Name()) != nil
	}
	if r.file != nil {
		if _, err := r.file.WriteAt(data, r.end-int64(start)); err != nil {
			return err
		}
	}
	r.last, r.matched = r.end, 0
	r.end += int64(size)
	r.pos = r.end
	return nil
}

func (r *joinReplay) record(mask uint64) error {
	if mask&^r.matched == 0 {
		return nil
	}
	r.matched |= mask
	off := r.last + 8
	if r.file == nil {
		binary.LittleEndian.PutUint64((*r.buf)[off:], r.matched)
		return nil
	}
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], r.matched)
	_, err := r.file.WriteAt(buf[:], off)
	return err
}

func (r *joinReplay) load(b *store.ScanBatch) (bool, error) {
	data := *r.buf
	if r.file != nil {
		data = data[:cap(data)]
		n, err := r.file.ReadAt(data[:min(len(data), 4096)], r.pos)
		if err != nil && err != io.EOF {
			return false, err
		}
		data = data[:n]
	} else {
		data = data[r.pos:]
	}
	if len(data) < replayHeader {
		return false, errReplayCorrupt
	}
	size := binary.LittleEndian.Uint64(data)
	if size < replayHeader || size > uint64(r.end-r.pos) || size > uint64(cap(data)) {
		return false, errReplayCorrupt
	}
	if uint64(len(data)) < size {
		n := len(data)
		data = data[:size]
		if _, err := r.file.ReadAt(data[n:], r.pos+int64(n)); err != nil {
			return false, err
		}
	}
	r.last = r.pos
	r.pos += int64(size)
	r.matched = binary.LittleEndian.Uint64(data[8:])
	data = data[replayHeader:size]
	b.Reset()
	for i := 0; len(data) > 0; i++ {
		size, n := binary.Uvarint(data)
		if n <= 0 || size > uint64(len(data)-n) || i >= readPageRows {
			return false, errReplayCorrupt
		}
		data = data[n:]
		if !r.anti || r.matched&(1<<i) == 0 {
			if _, err := b.Append(data[:size]); err != nil {
				return false, err
			}
		}
		data = data[size:]
	}
	return true, nil
}

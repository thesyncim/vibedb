package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"github.com/thesyncim/vibedb/pkg/dbimage"
	"github.com/thesyncim/vibedb/pkg/imageblock"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibemem/memlife"
	"hash"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type walHashState struct {
	h hash.Hash
}

var walHashPool = memlife.NewPool(
	func() *walHashState { return &walHashState{h: sha256.New()} },
	func(s *walHashState) bool { s.h.Reset(); return true },
)

// Position identifies a durable commit in a particular immutable snapshot.
// Pass String() to Restore to select exactly this version.
type Position struct {
	Base   string
	End    int64
	Digest [32]byte
}

func (p Position) String() string {
	if p.End == 0 {
		return p.Base
	}
	var buf [positionSize]byte
	return string(p.appendTo(buf[:0]))
}

const positionSize = 64 + 1 + 16 + 1 + 64

func (p Position) appendTo(dst []byte) []byte {
	dst = append(dst, p.Base...)
	if p.End == 0 {
		return dst
	}
	dst = strconv.AppendInt(append(dst, '.'), p.End, 16)
	return hex.AppendEncode(append(dst, '.'), p.Digest[:])
}

// ParsePosition decodes a saved Position.String value or a base snapshot ID.
func ParsePosition(s string) (Position, error) {
	base, rest, tail := strings.Cut(s, ".")
	var p Position
	if !validSnapshotID(base) {
		return p, errWAL
	}
	p.Base = base
	if !tail {
		_, e := hex.Decode(p.Digest[:], []byte(base))
		return p, e
	}
	end, sum, ok := strings.Cut(rest, ".")
	if !ok || len(sum) != 64 {
		return p, errWAL
	}
	var err error
	p.End, err = strconv.ParseInt(end, 16, 64)
	if err != nil || p.End <= 0 {
		return p, errWAL
	}
	var canonical [positionSize]byte
	if _, err = hex.Decode(p.Digest[:], []byte(sum)); err != nil || string(p.appendTo(canonical[:0])) != s {
		return p, errWAL
	}
	return p, nil
}

var errWAL = errors.New("invalid or discontinuous snapshot WAL")

// One self-delimiting frame per native record. The digest covers the
// predecessor, length, target journal, offset and original record bytes.
const walHeader = 8 + 32 + 8 + 2
const walMax = walHeader + 255 + int(storeio.RecoveryJournalMaxCapacityBytes) + 32

// A group has no target journal. Its entries each carry their own offset.
func validWALTarget(size int, off uint64, n int) bool {
	if n == 0 {
		return off == 0
	}
	return n <= 255 && size <= walMax && off <= 1<<63-1
}

func (l *walLog) encodeHeader(b []byte, size uint32, off uint64, n int) {
	_ = b[walHeader-1]
	binary.LittleEndian.PutUint32(b, size)
	binary.LittleEndian.PutUint32(b[4:], ^size)
	copy(b[8:40], l.pos.Digest[:])
	binary.LittleEndian.PutUint64(b[40:48], off)
	binary.LittleEndian.PutUint16(b[48:], uint16(n))
}

// decodeTarget follows readSize. History scans may reuse the first eight
// bytes separately. The caller validates the name once it has arrived.
func (l *walLog) decodeTarget(b []byte, size int) (int, bool) {
	n := int(binary.LittleEndian.Uint16(b[48:]))
	return n, walHeader+n < size-sha256.Size && [32]byte(b[8:40]) == l.pos.Digest && validWALTarget(size, binary.LittleEndian.Uint64(b[40:]), n)
}

type walLog struct {
	f        *os.File
	pos      Position
	buf      []byte
	blocks   *walBlocks
	group    *walGroup
	streamed int
}

// appendRecord borrows data until the sync completes. Keep a single write
// for small commits and avoid a second payload-sized buffer on large cuts.
func (l *walLog) appendRecord(name string, off uint64, data []byte) error {
	if l.staging() {
		if name != "" || off != 0 || len(data) != 0 {
			return l.abortGroup(errWAL)
		}
		return l.finishGroup()
	}
	size := walHeader + len(name) + len(data) + 32
	if size <= 0 || uint64(size) > uint64(^uint32(0)) || !validWALTarget(size, off, len(name)) || (name != "" && !validJournal(name)) || len(data) == 0 {
		return errWAL
	}
	large := len(data) >= 64<<10
	need := size
	if large {
		need -= len(data)
	}
	// A single append can also carry both growth headers. Keep enough
	// room for that frame when warming up on small standalone records.
	if name != "" && cap(l.buf) < need && need <= 2048 {
		l.buf = make([]byte, 0, 2048)
	}
	if name == "" && cap(l.buf) < need && need <= 8192 {
		l.buf = make([]byte, 0, 8192)
	}
	l.buf = slices.Grow(l.buf[:0], need)[:need]
	b := l.buf
	l.encodeHeader(b, uint32(size), off, len(name))
	copy(b[walHeader:], name)
	header := b[:walHeader+len(name)]
	if !large {
		copy(b[len(header):], data)
		sum := sha256.Sum256(b[:size-32])
		copy(b[size-32:], sum[:])
		return l.append()
	}

	hs := walHashPool.Get()
	hs.h.Reset()
	hs.h.Write(header)
	hs.h.Write(data)
	digest := hs.h.Sum(b[len(header):len(header)])
	walHashPool.Put(hs)
	// A crash between writes leaves a short final frame. The durable
	// position advances only after the checksum and the sync succeed.
	at := l.pos.End
	for _, part := range [...][]byte{header, data, digest} {
		if _, err := l.f.WriteAt(part, at); err != nil {
			return err
		}
		at += int64(len(part))
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.pos.End = at
	l.pos.Digest = [32]byte(digest)
	return nil
}

func validJournal(name string) bool {
	return imageMember(name, 2) && strings.HasSuffix(name, ".vjc.rjournal")
}

func validJournalBytes(name []byte) bool {
	return bytes.HasSuffix(name, []byte(".vjc.rjournal")) && !bytes.ContainsAny(name, "/\\:\x00")
}

type walReadMode uint8

const (
	walPayload walReadMode = iota // restore and change delivery need the bytes
	walVerify                     // repository reopen and handoff need only the position
	walReceive                    // mirror writes the body while checking the digest
)

var errWALRollback = errors.New("cannot discard incomplete mirror frame")

func (l *walLog) read(r io.Reader) error { return l.readFrame(r, walPayload) }

func (l *walLog) readFrame(r io.Reader, mode walReadMode) error {
	size, err := l.readSize(r)
	if err != nil {
		return err
	}
	return l.readBody(r, size, mode)
}

func (l *walLog) readSize(r io.Reader) (int, error) {
	l.streamed = 0
	l.buf = slices.Grow(l.buf[:0], 8)[:8]
	if _, err := io.ReadFull(r, l.buf); err != nil {
		return 0, err
	}
	size := int(binary.LittleEndian.Uint32(l.buf))
	if binary.LittleEndian.Uint32(l.buf[4:]) != ^uint32(size) || size <= walHeader+sha256.Size {
		return 0, errWAL
	}
	return size, nil
}

func (l *walLog) readBody(r io.Reader, size int, mode walReadMode) error {
	if size > walMax || size > walBlockSize && mode != walPayload {
		if mode == walPayload {
			if l.blocks == nil {
				l.blocks = new(walBlocks)
			}
			l.blocks.reset(l.pos.End, size)
		}
		err := l.streamFrame(r, size, mode)
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if size > 1024 && cap(l.buf) < size && size <= 8192 {
		l.buf = slices.Grow(l.buf, 8192-8)
	}
	l.buf = slices.Grow(l.buf, size-8)[:size]
	_, e := io.ReadFull(r, l.buf[8:])
	if e != nil {
		if e == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return e
	}
	b := l.buf
	n, ok := l.decodeTarget(b, size)
	if !ok || (n != 0 && !validJournalBytes(b[walHeader:walHeader+n])) || sha256.Sum256(b[:size-32]) != [32]byte(b[size-32:]) {
		return errWAL
	}
	return nil
}

// streamFrame keeps the final digest out of the WAL until every byte has
// verified. Before writeFrame a crash can leave only a short final frame.
func (l *walLog) streamFrame(r io.Reader, size int, mode walReadMode) (err error) {
	receive := mode == walReceive
	l.buf = slices.Grow(l.buf, (64<<10)-8)[:64<<10]
	if _, err = io.ReadFull(r, l.buf[8:walHeader]); err != nil {
		return err
	}
	n, ok := l.decodeTarget(l.buf, size)
	if !ok {
		return errWAL
	}
	hs := walHashPool.Get()
	hs.h.Reset()
	defer walHashPool.Put(hs)
	h := hs.h
	written := 0
	if receive {
		defer func() {
			if err != nil && written != 0 {
				if e := l.f.Truncate(l.pos.End); e != nil {
					err = errors.Join(errWALRollback, e, err)
				}
			}
		}()
	}
	for at := 0; at < size-32; {
		block := l.buf[:min(len(l.buf), size-32-at)]
		start := 0
		if at == 0 {
			start = walHeader
		}
		if _, err = io.ReadFull(r, block[start:]); err != nil {
			return err
		}
		if at == 0 && n != 0 && !validJournalBytes(block[walHeader:walHeader+n]) {
			return errWAL
		}
		h.Write(block)
		if mode == walPayload {
			l.blocks.sums = append(l.blocks.sums, sha256.Sum256(block))
		}
		if receive {
			k, e := l.f.WriteAt(block, l.pos.End+int64(at))
			written += k
			if e != nil {
				return e
			}
		}
		at += len(block)
	}
	l.buf = l.buf[:sha256.Size]
	if _, err = io.ReadFull(r, l.buf); err != nil {
		return err
	}
	var sum [sha256.Size]byte
	if !bytes.Equal(h.Sum(sum[:0]), l.buf) {
		return errWAL
	}
	if mode == walPayload {
		l.blocks.buf = l.buf[:walBlockSize]
	}
	l.streamed = size
	return nil
}

// For streamed frames only the authenticated trailer remains to be written.
func (l *walLog) writeFrame() error {
	off := l.pos.End
	if l.streamed != 0 {
		off += int64(l.streamed - sha256.Size)
	}
	_, err := l.f.WriteAt(l.buf, off)
	return err
}

func (l *walLog) advance() {
	l.pos.End += int64(max(l.streamed, len(l.buf)))
	l.streamed = 0
	l.pos.Digest = [32]byte(l.buf[len(l.buf)-32:])
}

func (l *walLog) append() error {
	if err := l.writeFrame(); err != nil {
		return err
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.advance()
	return nil
}

func (l *walLog) verifyTrailer(from Position) error {
	if from.End <= walHeader+sha256.Size {
		return errWAL
	}
	var trailer [sha256.Size]byte
	if _, err := l.f.ReadAt(trailer[:], from.End-sha256.Size); err != nil {
		return err
	}
	if trailer != from.Digest {
		return errWAL
	}
	return nil
}

func (l *walLog) open(root, id string) error {
	return l.openAfter(root, id, Position{})
}

// Only the repository owner repairs a torn final write. An intact frame
// with an invalid chain is corruption, never a truncatable tail.
func (l *walLog) openAfter(root, id string, applied Position) error {
	return l.openVerified(root, id, applied, nil)
}

func (l *walLog) openVerified(root, id string, applied Position, publisher *publisherState) (err error) {
	pos, err := ParsePosition(id)
	if err != nil || pos.End != 0 {
		return errWAL
	}
	path := filepath.Join(root, id+".wal")
	if info, e := os.Lstat(path); e == nil && !info.Mode().IsRegular() {
		return errWAL
	} else if e != nil && !errors.Is(e, os.ErrNotExist) {
		return e
	}
	flags := os.O_CREATE | os.O_RDWR
	resume := applied.Base == id && applied.End > 0
	if resume {
		flags = os.O_RDWR
	}
	f, e := os.OpenFile(path, flags, 0600)
	if e != nil {
		return e
	}
	l.f, l.pos, l.group = f, pos, nil
	defer func() {
		if err != nil {
			_ = f.Close()
			l.f = nil
		}
	}()
	if resume {
		// Never repair through a committed checkpoint, even if its trailer
		// has been torn away. Only an incomplete suffix can be discarded.
		if e = l.verifyTrailer(applied); e != nil {
			return e
		}
		if _, e = f.Seek(applied.End, io.SeekStart); e != nil {
			return e
		}
		l.pos = applied
	}
	if resume || publisher != nil {
		// Both readers consume frames synchronously. A publisher may grow
		// past the block for a native group. Drop that buffer on return.
		scratch := imageblock.Borrow()
		l.buf = scratch[:0]
		defer func() {
			l.buf = nil
			scratch.Release()
		}()
	}
	for {
		// Only collect a suffix starting at an exact checkpoint boundary.
		// Keep validating the chain even if the source cannot resume it.
		extend := publisher != nil && publisher.Position == l.pos
		mode := walVerify
		size, readErr := l.readSize(f)
		e = readErr
		if e == nil {
			if extend && size <= walMax {
				mode = walPayload
			}
			e = l.readBody(f, size, mode)
		}
		if e == io.EOF {
			break
		}
		if e == io.ErrUnexpectedEOF {
			if e = f.Truncate(l.pos.End); e != nil {
				return e
			}
			break
		}
		if e != nil {
			return e
		}
		l.advance()
		if mode == walPayload {
			publisher.follow(l)
		}
	}
	return errors.Join(f.Sync(), dbimage.SyncDir(root))
}

// Replay patches only the private restore copy. The normal database
// opener then validates and replays its own native recovery journals.
func replayWAL(root, dir string, m snapshotManifest, want Position, latest bool) error {
	if latest && m.Version != 2 {
		return nil
	}
	if m.Version != 2 {
		return errWAL
	}
	f, e := openSnapshotObject(filepath.Join(root, want.Base+".wal"))
	if latest && errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	defer f.Close()
	if latest {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		want.End = info.Size()
		if want.End == 0 {
			return nil
		}
		if err = f.Sync(); err != nil {
			return err
		}
	}
	var l walLog
	l.pos, e = ParsePosition(want.Base)
	if e != nil {
		return e
	}
	// The private directory is never published until every touched file
	// has synced. Keep a bounded set open across interleaved frames so
	// alternating journals do not force a barrier for every record.
	var files [4]replayTarget
	next := 0
	defer func() {
		for i := range files {
			if f := files[i].file; f != nil {
				_ = f.Close()
			}
		}
	}()
	patch := func(name string, off int64, size uint64, payload []byte) error {
		flags := os.O_RDWR
		if name == "txn.vtm" {
			if size != 0 {
				if off != 0 || size > storeio.TxnMarkerMaxCapacityBytes+2*storeio.TxnMarkerHeaderSize || size < uint64(len(payload)) {
					return errWAL
				}
				flags |= os.O_CREATE | os.O_EXCL
			}
		} else if _, ok := m.Files.Get(name); !ok || !validJournal(name) {
			return errWAL
		}
		var target *replayTarget
		for i := range files {
			if files[i].name == name && files[i].file != nil {
				if flags&os.O_EXCL != 0 {
					return errWAL
				}
				target = &files[i]
				break
			}
		}
		if target == nil {
			target = &files[next]
			next = (next + 1) % len(files)
			if err := target.finish(); err != nil {
				return err
			}
			f, err := os.OpenFile(filepath.Join(dir, name), flags, 0600)
			if err != nil {
				return err
			}
			target.name, target.file = name, f
			info, err := f.Stat()
			if err != nil {
				return err
			}
			target.size = info.Size()
		}
		if size != 0 && name != "txn.vtm" {
			if off != 0 || len(payload) != 2*storeio.RecoveryJournalHeaderSize || size <= uint64(target.size) || size > storeio.ReplicaJournalMaxBytes+uint64(len(payload)) {
				return errWAL
			}
			if size > storeio.RecoveryJournalMaxCapacityBytes+uint64(len(payload)) {
				const slot = storeio.RecoveryJournalHeaderSize
				h, err := storeio.DecodeRecoveryJournalHeader(payload[:slot])
				if err != nil || h.Capacity+2*slot != size || !bytes.Equal(payload[:slot], payload[slot:]) ||
					size-uint64(target.size) > storeio.RecoveryJournalMaxCapacityBytes+(1<<20) {
					return errWAL
				}
			}
		}
		if size != 0 {
			if e = target.file.Truncate(int64(size)); e != nil {
				return e
			}
			target.size = int64(size)
		}
		if off < 0 || off > target.size-int64(len(payload)) {
			return errWAL
		}
		if _, e = target.file.WriteAt(payload, off); e != nil {
			return e
		}
		return nil
	}
	var inflater storeio.ImageInflater
	for l.pos.End < want.End {
		size, err := l.readSize(f)
		if err != nil {
			return err
		}
		if int64(size) > want.End-l.pos.End {
			return errWAL
		}
		if size > walMax {
			if err = l.restoreGroup(f, size, &inflater, patch); err != nil {
				return err
			}
			continue
		}
		if e = l.readBody(f, size, walPayload); e != nil {
			return e
		}
		b := l.buf
		rawName := b[walHeader : walHeader+int(binary.LittleEndian.Uint16(b[48:]))]
		// The input buffer changes on the next read. Borrow a matching
		// owned name or copy once when opening a different journal.
		var name string
		if len(rawName) > 0 {
			for i := range files {
				if string(rawName) == files[i].name {
					name = files[i].name
					break
				}
			}
			if name == "" {
				name = string(rawName)
			}
		}
		payload := b[walHeader+len(name) : len(b)-32]
		off := int64(binary.LittleEndian.Uint64(b[40:]))

		if name != "" {
			if e = patch(name, off, 0, payload); e != nil {
				return e
			}
		} else {
			d := storeio.ImageDelta(payload)
			for len(d) > 0 {
				if err := inflater.Apply(&d, patch); err != nil {
					if errors.Is(err, storeio.ErrJournalGap) {
						return errWAL
					}
					return err
				}
			}
		}
		l.advance()
	}
	if l.pos.End != want.End || (!latest && l.pos != want) || files[0].file == nil {
		return errWAL
	}
	for i := range files {
		if err := files[i].finish(); err != nil {
			return err
		}
	}
	return nil
}

type replayTarget struct {
	name string
	file *os.File
	size int64
}

func (t *replayTarget) finish() error {
	if t.file == nil {
		return nil
	}
	f := t.file
	*t = replayTarget{}
	return errors.Join(f.Sync(), f.Close())
}

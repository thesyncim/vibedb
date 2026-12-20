package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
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

type walLog struct {
	f        *os.File
	pos      Position
	buf      []byte
	spool    *storeio.ImageSpool
	scratch  []byte
	streamed int
}

// appendRecord borrows data until the sync completes. Keep a single write
// for small commits and avoid a second payload-sized buffer on large cuts.
func (l *walLog) appendRecord(name string, off uint64, data []byte) error {
	size := walHeader + len(name) + len(data) + 32
	if size <= 0 || uint64(size) > uint64(^uint32(0)) || size > walMax && (name != "" || off != 0) || len(name) > 255 || (name != "" && !validJournal(name)) || len(data) == 0 {
		return errWAL
	}
	large := len(data) >= 64<<10
	need := size
	if large {
		need -= len(data)
	}
	if name == "" && cap(l.buf) < 8192 {
		l.buf = make([]byte, 0, 8192)
	}
	l.buf = slices.Grow(l.buf[:0], need)[:need]
	b := l.buf
	binary.LittleEndian.PutUint32(b, uint32(size))
	binary.LittleEndian.PutUint32(b[4:], ^uint32(size))
	copy(b[8:40], l.pos.Digest[:])
	binary.LittleEndian.PutUint64(b[40:48], off)
	binary.LittleEndian.PutUint16(b[48:], uint16(len(name)))
	copy(b[walHeader:], name)
	header := b[:walHeader+len(name)]
	if !large {
		copy(b[len(header):], data)
		sum := sha256.Sum256(b[:size-32])
		copy(b[size-32:], sum[:])
		return l.append()
	}

	h := sha256.New()
	h.Write(header)
	h.Write(data)
	digest := h.Sum(b[len(header):len(header)])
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

func (l *walLog) releaseSpool() {
	if l.spool != nil {
		l.spool.Close()
		l.spool = nil
		l.buf, l.scratch = l.scratch, nil
	}
}

// Oversized cuts are streamed to unlinked storage before verification.
// Never allocate from the peer's declared frame length.
func (l *walLog) readLarge(r io.Reader, size int) error {
	l.buf = slices.Grow(l.buf, (64<<10)-8)[:64<<10]
	if _, err := io.ReadFull(r, l.buf[8:walHeader]); err != nil {
		return err
	}
	if [32]byte(l.buf[8:40]) != l.pos.Digest || binary.LittleEndian.Uint64(l.buf[40:]) != 0 || binary.LittleEndian.Uint16(l.buf[48:]) != 0 {
		return errWAL
	}
	s, err := storeio.NewImageSpool()
	if err != nil {
		return err
	}
	defer func() {
		if l.spool == nil {
			s.Close()
		}
	}()
	if err = s.WriteAt(l.buf[:walHeader], 0); err != nil {
		return err
	}
	for at := walHeader; at < size; {
		b := l.buf[:min(len(l.buf), size-at)]
		if _, err = io.ReadFull(r, b); err != nil {
			return err
		}
		if err = s.WriteAt(b, int64(at)); err != nil {
			return err
		}
		at += len(b)
	}
	raw, err := s.Map(size)
	if err != nil {
		return err
	}
	l.scratch = l.buf[:0]
	l.buf, l.spool = raw, s
	return nil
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
	l.releaseSpool()
	l.streamed = 0
	l.buf = slices.Grow(l.buf[:0], 8)[:8]
	if _, e := io.ReadFull(r, l.buf); e != nil {
		return e
	}
	size := int(binary.LittleEndian.Uint32(l.buf))
	if binary.LittleEndian.Uint32(l.buf[4:]) != ^uint32(size) || size <= walHeader+32 {
		return errWAL
	}
	if size > 64<<10 && mode != walPayload {
		err := l.streamFrame(r, size, mode == walReceive)
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	var e error
	if size > walMax {
		e = l.readLarge(r, size)
	} else {
		if size > 1024 && cap(l.buf) < size && size <= 8192 {
			l.buf = slices.Grow(l.buf, 8192-8)
		}
		l.buf = slices.Grow(l.buf, size-8)[:size]
		_, e = io.ReadFull(r, l.buf[8:])
	}
	if e != nil {
		if e == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return e
	}
	b := l.buf
	n := int(binary.LittleEndian.Uint16(b[48:]))
	if n > 255 || walHeader+n >= size-32 || (n != 0 && !validJournalBytes(b[walHeader:walHeader+n])) || [32]byte(b[8:40]) != l.pos.Digest || sha256.Sum256(b[:size-32]) != [32]byte(b[size-32:]) {
		l.releaseSpool()
		return errWAL
	}
	return nil
}

// streamFrame keeps the final digest out of the WAL until every byte has
// verified. Before writeFrame a crash can leave only a short final frame.
func (l *walLog) streamFrame(r io.Reader, size int, receive bool) (err error) {
	l.buf = slices.Grow(l.buf, (64<<10)-8)[:64<<10]
	if _, err = io.ReadFull(r, l.buf[8:walHeader]); err != nil {
		return err
	}
	n := int(binary.LittleEndian.Uint16(l.buf[48:]))
	if n > 255 || [32]byte(l.buf[8:40]) != l.pos.Digest || size > walMax && (n != 0 || binary.LittleEndian.Uint64(l.buf[40:]) != 0) {
		return errWAL
	}
	h := sha256.New()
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

// Only the repository owner repairs a torn final write. An intact frame
// with an invalid chain is corruption, never a truncatable tail.
func (l *walLog) open(root, id string) error {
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
	f, e := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	l.f, l.pos = f, pos
	for {
		e = l.readFrame(f, walVerify)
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
	defer l.releaseSpool()
	l.pos, e = ParsePosition(want.Base)
	if e != nil {
		return e
	}
	var out *os.File
	defer func() {
		if out != nil {
			out.Close()
		}
	}()
	var target string
	patch := func(name string, off int64, size uint64, payload []byte) error {
		flags := os.O_RDWR
		if name == "txn.vtm" {
			if size != 0 {
				if off != 0 || size > storeio.TxnMarkerMaxCapacityBytes+2*storeio.TxnMarkerHeaderSize || size < uint64(len(payload)) || target == name {
					return errWAL
				}
				flags |= os.O_CREATE | os.O_EXCL
			}
		} else if _, ok := m.Files[name]; !ok || !validJournal(name) {
			return errWAL
		}
		if target != name {
			if out != nil {
				if e = errors.Join(out.Sync(), out.Close()); e != nil {
					return e
				}
			}
			out, e = os.OpenFile(filepath.Join(dir, name), flags, 0600)
			if e != nil {
				return e
			}
			target = name
		}
		if size != 0 && name != "txn.vtm" {
			info, err := out.Stat()
			if err != nil {
				return err
			}
			if off != 0 || len(payload) != 2*storeio.RecoveryJournalHeaderSize || size <= uint64(info.Size()) || size > storeio.RecoveryJournalMaxCapacityBytes+uint64(len(payload)) {
				return errWAL
			}
		}
		if size != 0 {
			if e = out.Truncate(int64(size)); e != nil {
				return e
			}
		}
		info, e := out.Stat()
		if e != nil {
			return e
		}
		if off < 0 || off > info.Size()-int64(len(payload)) {
			return errWAL
		}
		if _, e = out.WriteAt(payload, off); e != nil {
			return e
		}
		return nil
	}
	var inflater storeio.ImageInflater
	for l.pos.End < want.End {
		if e = l.read(f); e != nil {
			return e
		}
		b := l.buf
		name := string(b[walHeader : walHeader+int(binary.LittleEndian.Uint16(b[48:]))])
		payload := b[walHeader+len(name) : len(b)-32]
		off := int64(binary.LittleEndian.Uint64(b[40:]))

		if name != "" {
			if e = patch(name, off, 0, payload); e != nil {
				return e
			}
		} else {
			d := storeio.ImageDelta(payload)
			if off != 0 {
				return errWAL
			}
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
	if l.pos.End != want.End || (!latest && l.pos != want) || out == nil {
		return errWAL
	}
	return out.Sync()
}

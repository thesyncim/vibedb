package snapshot

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
)

// The advertised frame includes the digest. Until finishGroup writes it,
// reopen sees a short final frame and truncates to the previous position.
type walGroup struct {
	digest  hash.Hash
	at, end int64
	header  [walHeader]byte
	sum     [sha256.Size]byte
}

func (l *walLog) BeginGroup(payload int, decisions []byte) error {
	if l.staging() || payload <= 0 || uint64(payload) > uint64(^uint32(0))-walHeader-sha256.Size {
		return errWAL
	}
	if l.group == nil {
		l.group = &walGroup{digest: sha256.New()}
	}
	g := l.group
	g.digest.Reset()
	size := uint32(payload) + walHeader + sha256.Size
	binary.LittleEndian.PutUint32(g.header[:], size)
	binary.LittleEndian.PutUint32(g.header[4:], ^size)
	copy(g.header[8:], l.pos.Digest[:])
	g.at = l.pos.End
	g.end = g.at + walHeader + int64(payload)
	if err := l.WriteGroup(g.header[:]); err != nil {
		return err
	}
	if len(decisions) > 0 {
		return l.WriteGroup(decisions)
	}
	return nil
}

func (l *walLog) staging() bool { return l.group != nil && l.group.end != 0 }

func (l *walLog) WriteGroup(entry []byte) error {
	g := l.group
	if !l.staging() || int64(len(entry)) > g.end-g.at {
		return errWAL
	}
	if _, err := l.f.WriteAt(entry, g.at); err != nil {
		return err
	}
	g.digest.Write(entry)
	g.at += int64(len(entry))
	return nil
}

func (l *walLog) abortGroup(cause error) error {
	if l.staging() {
		if err := l.f.Truncate(l.pos.End); err != nil {
			return errors.Join(errWALRollback, err, cause)
		}
		l.group.end = 0
	}
	return cause
}

func (l *walLog) finishGroup() error {
	g := l.group
	if !l.staging() || g.at != g.end {
		return l.abortGroup(errWAL)
	}
	g.digest.Sum(g.sum[:0])
	if _, err := l.f.WriteAt(g.sum[:], g.end); err != nil {
		return l.abortGroup(err)
	}
	// Once the trailer is complete a sync failure is ambiguous. Fault the
	// cursor and let open verify the frame before any further publication.
	g.end = 0
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.pos.End = g.at + sha256.Size
	l.pos.Digest = g.sum
	return nil
}

package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/sql/driver"
)

const publisherCheckpoint = ".publisher-v1"
const publisherBinary = "VPC2"

func (s *publisherState) decode(raw []byte) bool {
	if len(raw) < 4 || string(raw[:4]) != publisherBinary {
		return json.Unmarshal(raw, s) == nil
	}
	if len(raw) < 6 || raw[4] > 1 {
		return false
	}
	s.Explicit = raw[4] == 1
	n := int(raw[5])
	if n > positionSize || len(raw) < 6+n {
		return false
	}
	var err error
	s.Position, err = ParsePosition(string(raw[6 : 6+n]))
	if err != nil {
		return false
	}
	s.Cut, err = driver.DecodeJournalResume(raw[6+n:])
	return err == nil
}

// Separate startup retention from live ownership. The source index is
// shared by checkpoints of one seed. Live handoff still needs the exact
// checkpoint checksum, and neither key substitutes for WAL verification.
func retentionKey(id string) [32]byte {
	return sha256.Sum256([]byte("publisher-retention-v1\x00" + id))
}

type publisherState struct {
	Position Position
	Explicit bool `json:",omitempty"`
	Cut      driver.JournalResume
	group    Position // final grouped frame awaiting proof, never persisted
}

// Checkpoint records a local publisher's durable cut for restart. No
// additional sync is required on Next. Call after draining a backlog.
func (c *Cursor) Checkpoint(ctx context.Context) error {
	c.step.Lock()
	defer c.step.Unlock()
	if c.unlock == nil {
		return os.ErrClosed
	}
	if c.fault != nil {
		return c.fault
	}
	if c.local == nil {
		return errors.New("publisher checkpoint requires local cursor")
	}
	if err := c.checkpoint(ctx, true); err != nil {
		return err
	}
	c.tail.KeepColumnarRedo()
	return nil
}

func (c *Cursor) checkpoint(ctx context.Context, explicit bool) error {
	cut, err := c.tail.ResumePoint(ctx)
	if err != nil {
		return err
	}
	block := imageblock.Borrow()
	defer block.Release()
	raw := append(block[:0], publisherBinary...)
	raw = append(raw, 0, 0)
	if explicit {
		raw[4] = 1
	}
	raw = c.log.pos.appendTo(raw)
	raw[5] = byte(len(raw) - 6)
	raw, err = c.tail.AppendResume(raw, &cut)
	if err != nil {
		return err
	}
	if len(raw) > manifestLimit-sha256.Size {
		return storeio.ErrJournalGap
	}
	digest := sha256.Sum256(raw)
	if err := dbimage.Replace(filepath.Join(c.root, publisherCheckpoint), append(raw, digest[:]...)); err != nil {
		return err
	}
	if explicit {
		if err := c.tail.PinResume(&cut, retentionKey(c.log.pos.Base)); err != nil {
			return err
		}
		c.checkpointKey = digest
	}
	return nil
}

// readPublisherState finishes decoding each file before reusing the block.
// Only the decoded checkpoint and its checksum survive the handoff to WAL.
func (c *Cursor) readPublisherState(saved *publisherState) ([32]byte, bool) {
	block := imageblock.Borrow()
	defer block.Release()
	raw, err := dbimage.ReadInto(filepath.Join(c.root, publisherCheckpoint), manifestLimit, block[:])
	if err != nil || len(raw) <= sha256.Size {
		return [32]byte{}, false
	}
	n := len(raw) - sha256.Size
	key := [32]byte(raw[n:])
	if sha256.Sum256(raw[:n]) != key || !saved.decode(raw[:n]) {
		return [32]byte{}, false
	}
	id := saved.Position.Base
	current, err := dbimage.ReadInto(filepath.Join(c.root, "CURRENT"), 64, block[:])
	if err != nil || !validSnapshotID(id) || string(current) != id {
		return [32]byte{}, false
	}
	data, err := dbimage.ReadInto(filepath.Join(c.root, id+".manifest"), manifestLimit, block[:])
	if err != nil {
		return [32]byte{}, false
	}
	m, err := parseSnapshot(id, data)
	if err != nil || m.Version != 2 {
		return [32]byte{}, false
	}
	// Blob names contain only the lowercase digest and a fixed extension.
	prefix := append(block[:0], c.root...)
	if len(prefix) > 0 && !os.IsPathSeparator(prefix[len(prefix)-1]) {
		prefix = append(prefix, os.PathSeparator)
	}
	for _, entry := range m.Files {
		path := appendBlobName(prefix, entry.Hash)
		if !dbimage.IsRegular(string(path)) {
			return [32]byte{}, false
		}
	}
	return key, true
}

func (c *Cursor) resumePublisher(ctx context.Context) (bool, error) {
	var saved publisherState
	key, ok := c.readPublisherState(&saved)
	if !ok {
		return false, nil
	}
	checkpointPos := saved.Position
	id := checkpointPos.Base
	if err := saved.Cut.FollowRotations(ctx, c.local); err != nil && !errors.Is(err, storeio.ErrJournalGap) {
		return false, err
	}
	var log walLog
	if err := log.openVerified(c.root, id, Position{}, &saved); err != nil {
		if log.f != nil {
			log.f.Close()
		}
		return false, err
	}
	if log.pos != saved.Position && log.pos != saved.group {
		log.f.Close()
		return false, nil
	}
	if saved.Explicit && log.pos == saved.Position {
		saved.Cut.CheckpointKey = key
		saved.Cut.RetentionKey = retentionKey(id)
	}
	if err := c.tail.Resume(ctx, c.local, saved.Cut); err != nil {
		log.f.Close()
		if errors.Is(err, storeio.ErrJournalGap) {
			return false, nil
		}
		return false, err
	}
	if log.pos != saved.Position {
		if err := saved.verifyGroup(ctx, &c.tail); err != nil {
			c.tail.Close()
			log.f.Close()
			if errors.Is(err, storeio.ErrJournalGap) {
				return false, nil
			}
			return false, err
		}
	}
	if saved.Explicit {
		c.checkpointKey = key
		c.tail.KeepColumnarRedo()
	}
	c.log = log
	c.tail.SetOverflowWriter(&c.log)
	c.publish(false)
	return true, nil
}

// follow tentatively extends a checkpoint by one verified WAL
// frame. Resume must still compare the bytes with the source under lock.
// Leaving the position behind forces a new seed after the chain scan.
func (s *publisherState) follow(log *walLog) {
	b := log.buf
	n := int(binary.LittleEndian.Uint16(b[48:]))
	if n == 0 {
		if s.Cut.ExtendGroup(b[walHeader:len(b)-sha256.Size]) == nil {
			s.Position = log.pos
		} else {
			s.group = log.pos
		}
		return
	}
	name := b[walHeader : walHeader+n]
	off := binary.LittleEndian.Uint64(b[40:])
	if s.Cut.ExtendCommit(name, off, b[walHeader+n:len(b)-sha256.Size]) == nil {
		s.Position = log.pos
	}
}

// A group may include conditional prepares, marker decisions and header
// changes. Recreate it as a single cut. Only acknowledge the entire cut
// when its frame digest matches the verified WAL tip exactly.
func (s *publisherState) verifyGroup(ctx context.Context, tail *driver.JournalCursor) error {
	name, off, raw, err := tail.ReadCut(ctx)
	if err != nil {
		return err
	}
	size := walHeader + len(raw) + sha256.Size
	if name != "" || off != 0 || len(raw) == 0 || int64(size) != s.group.End-s.Position.End {
		return storeio.ErrJournalGap
	}
	var header [walHeader]byte
	prev := walLog{pos: s.Position}
	prev.encodeHeader(header[:], uint32(size), 0, 0)
	h := sha256.New()
	h.Write(header[:])
	h.Write(raw)
	var digest [sha256.Size]byte
	if [32]byte(h.Sum(digest[:0])) != s.group.Digest {
		return storeio.ErrJournalGap
	}
	tail.Advance()
	return nil
}

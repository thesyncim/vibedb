package snapshot

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/sql/driver"
)

const publisherCheckpoint = ".publisher-v1"

type publisherState struct {
	Position Position
	Cut      driver.JournalResume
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
	return c.checkpoint(ctx)
}

func (c *Cursor) checkpoint(ctx context.Context) error {
	cut, err := c.tail.ResumePoint(ctx)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(publisherState{c.log.pos, cut})
	if err != nil {
		return err
	}
	if len(raw) > 4<<20-sha256.Size {
		return storeio.ErrJournalGap
	}
	digest := sha256.Sum256(raw)
	return dbimage.Replace(filepath.Join(c.root, publisherCheckpoint), append(raw, digest[:]...))
}

func (c *Cursor) resumePublisher(ctx context.Context) (bool, error) {
	raw, err := dbimage.ReadFile(filepath.Join(c.root, publisherCheckpoint), 4<<20)
	if err != nil || len(raw) <= sha256.Size {
		return false, nil
	}
	n := len(raw) - sha256.Size
	var saved publisherState
	if sha256.Sum256(raw[:n]) != [32]byte(raw[n:]) || json.Unmarshal(raw[:n], &saved) != nil {
		return false, nil
	}
	id := saved.Position.Base
	current, err := dbimage.ReadFile(filepath.Join(c.root, "CURRENT"), 64)
	if err != nil || !validSnapshotID(id) || string(current) != id {
		return false, nil
	}
	data, err := dbimage.ReadFile(filepath.Join(c.root, id+".manifest"), 4<<20)
	if err != nil {
		return false, nil
	}
	m, err := parseSnapshot(id, data)
	if err != nil || m.Version != 2 {
		return false, nil
	}
	for _, sum := range m.Files {
		if info, e := os.Lstat(filepath.Join(c.root, blobName(sum))); e != nil || !info.Mode().IsRegular() {
			return false, nil
		}
	}
	var log walLog
	if err = log.open(c.root, id); err != nil {
		if log.f != nil {
			log.f.Close()
		}
		return false, err
	}
	if log.pos != saved.Position {
		log.f.Close()
		return false, nil
	}
	if err = c.tail.Resume(ctx, c.local, saved.Cut); err != nil {
		log.f.Close()
		if errors.Is(err, storeio.ErrJournalGap) {
			return false, nil
		}
		return false, err
	}
	c.log = log
	c.tail.SetOverflowWriter(&c.log)
	c.publish(false)
	return true, nil
}

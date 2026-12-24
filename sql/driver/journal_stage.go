package driver

import (
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/spill"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// A cut has one private file for all unpinned entries. Check the original
// checksum before the outer WAL digest can publish bytes read from disk.
type journalStage struct {
	block      *imageblock.Block
	translates bool
	pack       bool
	original   uint32
	file       spill.Scratch
	disk       bool
	size       int
	checksum   uint32
}

var stageCRC = crc32c.Table

func (c *JournalCursor) freezeBytes(raw []byte) error {
	st := &c.stage
	total := uint64(st.size) + uint64(len(raw)) + uint64(len(c.delta))
	if total > uint64(^uint32(0))-82 || total > uint64(^uint(0)>>1)-82 {
		return storeio.ErrImageOverflow
	}
	if !st.disk && len(raw) <= imageblock.Size-st.size {
		if st.block == nil {
			st.block = imageblock.Borrow()
		}
		st.size += copy(st.block[st.size:], raw)
		return nil
	}
	if err := st.open(); err != nil {
		return err
	}
	if _, err := st.file.WriteAt(raw, int64(st.size)); err != nil {
		return err
	}
	st.checksum = crc32.Update(st.checksum, stageCRC, raw)
	st.size += len(raw)
	return nil
}

func (st *journalStage) open() error {
	if st.disk {
		return nil
	}
	f, err := spill.OpenScratch("")
	if err != nil {
		return err
	}
	st.file, st.disk = f, true
	if st.block != nil {
		raw := st.block[:st.size]
		if _, err = st.file.WriteAt(raw, 0); err != nil {
			return err
		}
		st.checksum = crc32.Update(0, stageCRC, raw)
		st.block.Release()
		st.block = nil
	}
	return nil
}

// A large decision suffix shares the same file, beyond all staged entries.
func (st *journalStage) saveDecisions(raw []byte) error {
	if err := st.open(); err != nil {
		return err
	}
	st.original = crc32.Update(0, stageCRC, raw)
	_, err := st.file.WriteAt(raw, int64(st.size))
	return err
}

func (st *journalStage) restoreDecisions(raw []byte) error {
	if _, err := st.file.ReadAt(raw, int64(st.size)); err != nil {
		return err
	}
	if crc32.Update(0, stageCRC, raw) != st.original {
		return storeio.ErrJournalGap
	}
	return nil
}

func (c *JournalCursor) replayStage(at, end int, sum *uint32) error {
	if !c.stage.disk {
		return c.overflow.WriteGroup(c.stage.block[at:end])
	}
	block := imageblock.Borrow()
	defer block.Release()
	for at < end {
		raw := block[:min(len(block), end-at)]
		if _, err := c.stage.file.ReadAt(raw, int64(at)); err != nil {
			return err
		}
		*sum = crc32.Update(*sum, stageCRC, raw)
		if err := c.overflow.WriteGroup(raw); err != nil {
			return err
		}
		at += len(raw)
	}
	return nil
}

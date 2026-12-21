package driver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Skip speculative frame construction when ordinary appends alone
// exceed the buffer. Leave split translations to their existing encoder.
func (c *JournalCursor) appendOverflow(prefix int) bool {
	total := uint64(prefix)
	for i := range c.members {
		m := &c.members[i]
		after := m.table.ImagePosition()
		if m.image == nil || m.translates(after) || after.Offset < m.pos.Offset {
			return false
		}
		if after.Offset > m.pos.Offset {
			length := after.Offset - m.pos.Offset + uint64(21+len(m.file))
			if length > uint64(storeio.MaxImageDelta) {
				return false
			}
			total += length
		}
	}
	return total > uint64(storeio.MaxImageDelta)
}

// Freeze positions under one transaction cut. Large retained ranges borrow
// spill space. Stage the remaining entries before releasing the writers.
func (c *JournalCursor) pinGroup() bool {
	for i := range c.members {
		m := &c.members[i]
		m.after = m.table.ImagePosition()
		m.tableGenerationAtCut = m.table.Generation()
		im := m.image
		if im == nil {
			continue
		}
		im.nextReplica = im.replica
		if m.translates(m.after) && (m.after != m.pos || m.tableGenerationAtCut != m.generation) {
			if m.table.PinSplitImage(im.split, m.pos, &im.pin) {
				c.stage.translates = true
			}
		}
	}
	c.pinned = true
	for i := range c.members {
		m := &c.members[i]
		im := m.image
		if im == nil {
			return false
		}
		if m.after != m.pos || m.tableGenerationAtCut != m.generation {
			if m.pos.Generation != m.generation || m.after.Generation != m.tableGenerationAtCut {
				return false
			}
			if !im.pin.Active() && !c.freezeMember(m) {
				return false
			}
		}
		im.stagedEnd = c.stage.size
	}
	return !c.stage.translates || len(c.delta) <= imageblock.Size || c.stage.saveDecisions(c.delta) == nil
}

func (c *JournalCursor) freezeMember(m *journalMember) bool {
	im := m.image
	if m.translates(m.after) {
		out := storeio.SplitOutput{Write: c.freezeBytes}
		next, err := m.table.StreamSplitImage(&c.delta, m.file, m.pos, im.replica, im.split, c.nextMarker.Header, &out)
		im.nextReplica = next
		return err == nil
	}
	im.nextReplica = m.after
	return m.table.FreezeImage(m.file, m.pos, c.freezeBytes, &im.body) == nil
}

func (c *JournalCursor) releasePins() {
	for i := range c.members {
		if im := c.members[i].image; im != nil {
			im.pin.Release()
			im.body = storeio.ImageRange{}
		}
	}
	if c.stage.block != nil {
		c.stage.block.Release()
	}
	c.stage.file.Close()
	c.stage = journalStage{}
	c.pinned = false
	if cap(c.delta) > imageblock.Size {
		c.delta = nil
	} else {
		c.delta = c.delta[:0]
	}
}

// Each borrowed journal may force one new cut per acknowledged position.
// After a split the next cut uses translated history for that journal.
// A second invalidation of the same range cannot keep replay spinning.
func (im *journalImage) rangeError(err error) error {
	if err == storeio.ErrImageReused {
		if im.retried {
			return storeio.ErrJournalGap
		}
		im.retried = true
	}
	return err
}

// Both passes start with the same decision bytes, including translations
// made while freezing small tables. Emit entries in stable filename order.
func (c *JournalCursor) writePinned() error {
	prefix := len(c.delta)
	n := c.stage.size
	var saved []byte
	if c.stage.translates && prefix > 0 && prefix <= imageblock.Size {
		block := imageblock.Borrow()
		defer block.Release()
		saved = block[:prefix]
		copy(saved, c.delta)
	}
	var size storeio.SplitOutput
	var bodies uint64
	for i := range c.members {
		m := &c.members[i]
		im := m.image
		if im.body.Active() {
			length := m.after.Offset - m.pos.Offset
			if c.stage.pack && !c.stage.disk && bodies+uint64(n+prefix) <= uint64(storeio.MaxImageDelta) {
				header := c.stage.block[im.stagedEnd-21-len(m.file) : im.stagedEnd]
				var err error
				length, err = im.body.SizePacked(m.pos, m.after, header)
				if err != nil {
					return im.rangeError(err)
				}
			}
			bodies += length
		}
		if !im.pin.Active() {
			continue
		}
		next, err := im.pin.StreamGroup(&c.delta, m.file, m.pos, im.replica, c.nextMarker.Header, &size)
		if err != nil {
			return err
		}
		im.nextReplica = next
	}
	total := size.Size + bodies + uint64(n+prefix)
	if c.stage.pack && !c.stage.disk && total > uint64(storeio.MaxImageDelta) {
		total = uint64(n + prefix)
		for i := range c.members {
			m := &c.members[i]
			im := m.image
			if im.body.Active() {
				im.body.UseRaw(m.pos, m.after, c.stage.block[im.stagedEnd-21-len(m.file):im.stagedEnd])
				total += m.after.Offset - m.pos.Offset
			}
		}
	}
	if total == 0 || total > uint64(^uint32(0))-82 || total > uint64(^uint(0)>>1)-82 {
		return storeio.ErrJournalGap
	}
	var digest [32]byte
	if prefix != 0 {
		digest = sha256.Sum256(c.delta)
	}
	if err := c.overflow.BeginGroup(int(total), c.delta); err != nil {
		return err
	}
	if c.stage.translates && prefix > imageblock.Size {
		if err := c.stage.restoreDecisions(c.delta); err != nil {
			return err
		}
	} else {
		copy(c.delta, saved)
	}
	out := storeio.SplitOutput{Write: c.overflow.WriteGroup}
	var sum uint32
	at := 0
	for i := range c.members {
		m := &c.members[i]
		im := m.image
		if im.pin.Active() {
			next, err := im.pin.StreamGroup(&c.delta, m.file, m.pos, im.replica, c.nextMarker.Header, &out)
			if err != nil {
				return err
			}
			if next != im.nextReplica {
				return storeio.ErrJournalGap
			}
		} else if im.stagedEnd > at {
			if err := c.replayStage(at, im.stagedEnd, &sum); err != nil {
				return err
			}
			at = im.stagedEnd
			if im.body.Active() {
				if err := im.body.Stream(m.pos, m.after, out.Write); err != nil {
					return im.rangeError(err)
				}
			}
		}
	}
	if sum != c.stage.checksum || at != n || out.Size != size.Size || prefix != 0 && sha256.Sum256(c.delta) != digest {
		return storeio.ErrJournalGap
	}
	return nil
}

package driver

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// Freeze positions under one transaction cut. Large retained ranges borrow
// spill space. Stage the remaining entries before releasing the writers.
func (c *JournalCursor) pinGroup() bool {
	active := false
	for i := range c.members {
		m := &c.members[i]
		m.after = m.table.ImagePosition()
		m.tableGenerationAtCut = m.table.Generation()
		im := m.image
		if im == nil {
			continue
		}
		im.nextReplica = im.replica
		if m.translates(m.after) && (m.after != m.pos || m.tableGenerationAtCut != m.generation) &&
			m.table.PinSplitImage(im.split, m.pos, &im.pin) {
			active = true
		}
	}
	if !active {
		return false
	}
	c.pinned = true
	c.frozen = c.delta[len(c.delta):]
	if 2*len(c.delta) > storeio.MaxImageDelta {
		return false
	}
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
		im.stagedEnd = len(c.frozen)
	}
	return true
}

func (c *JournalCursor) freezeMember(m *journalMember) bool {
	im := m.image
	if m.translates(m.after) {
		out := storeio.SplitOutput{Write: c.freezeBytes}
		next, err := m.table.StreamSplitImage(&c.delta, m.file, m.pos, im.replica, im.split, c.nextMarker.Header, &out)
		im.nextReplica = next
		return err == nil
	}
	// Leave enough room to prevent compaction from moving earlier entries.
	if m.after.Offset <= m.pos.Offset {
		return false
	}
	n := m.after.Offset - m.pos.Offset + uint64(21+len(m.file))
	if m.after.Header != m.pos.Header {
		n += uint64(21 + len(m.file) + 2*storeio.RecoveryJournalHeaderSize)
	}
	if n > uint64(storeio.MaxImageDelta-len(c.frozen)-2*len(c.delta)) {
		return false
	}
	im.nextReplica = m.after
	return m.table.AppendImage(&c.frozen, m.file, m.pos) == nil
}

func (c *JournalCursor) freezeBytes(raw []byte) error {
	if len(raw) > storeio.MaxImageDelta-len(c.frozen)-2*len(c.delta) {
		return storeio.ErrImageOverflow
	}
	c.frozen = append(c.frozen, raw...)
	return nil
}

func (c *JournalCursor) releasePins() {
	for i := range c.members {
		if im := c.members[i].image; im != nil {
			im.pin.Release()
		}
	}
	c.pinned = false
	c.frozen = nil
	if cap(c.delta) > imageblock.Size {
		c.delta = nil
	} else {
		c.delta = c.delta[:0]
	}
}

// Both passes start with the same decision bytes, including translations
// made while freezing small tables. Emit entries in stable filename order.
func (c *JournalCursor) writePinned() error {
	prefix := len(c.delta)
	n := len(c.frozen)
	var saved []byte
	if prefix > cap(c.frozen)-n && prefix <= imageblock.Size {
		block := imageblock.Borrow()
		defer block.Release()
		saved = block[:prefix]
		copy(saved, c.delta)
	} else {
		saved = append(c.frozen, c.delta...)[n:]
	}
	var size storeio.SplitOutput
	for i := range c.members {
		m := &c.members[i]
		im := m.image
		if !im.pin.Active() {
			continue
		}
		next, err := im.pin.StreamGroup(&c.delta, m.file, m.pos, im.replica, c.nextMarker.Header, &size)
		if err != nil {
			return err
		}
		im.nextReplica = next
	}
	total := size.Size + uint64(n+prefix)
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
	copy(c.delta, saved)
	out := storeio.SplitOutput{Write: c.overflow.WriteGroup}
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
			if err := c.overflow.WriteGroup(c.frozen[at:im.stagedEnd]); err != nil {
				return err
			}
			at = im.stagedEnd
		}
	}
	if at != n || out.Size != size.Size || prefix != 0 && sha256.Sum256(c.delta) != digest {
		return storeio.ErrJournalGap
	}
	return nil
}

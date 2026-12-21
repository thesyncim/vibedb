package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"sort"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
)

// The source only needs the snapshot identity and offset bounds. Keep paths,
// credentials and row data out of this optional startup index.
const retentionName = ".publisher-retention-v1"
const retentionEntry = 16 + 3*8
const retentionLimit = 4 << 20

// Keep the index stable while a publisher advances through a block. The
// lower bound may be inside a record. Recovery trims to the authenticated
// checkpoint boundary before decoding the retained suffix.
func retentionFloor(offset uint64, sector uint32) uint64 {
	if sector == 0 || imageblock.Size%sector != 0 {
		return offset
	}
	return offset - offset%imageblock.Size
}

type retentionIndex []byte

func (r retentionIndex) Len() int           { return len(r) / retentionEntry }
func (r retentionIndex) at(i int) []byte    { return r[i*retentionEntry : (i+1)*retentionEntry] }
func (r retentionIndex) Less(i, j int) bool { return bytes.Compare(r.at(i)[:16], r.at(j)[:16]) < 0 }
func (r retentionIndex) Swap(i, j int) {
	a, b := r.at(i), r.at(j)
	tmp := [retentionEntry]byte(a)
	copy(a, b)
	copy(b, tmp[:])
}

// PinResume writes only on explicit publisher checkpoints, outside the
// writer gates. Stale or missing hints can at most require a new seed.
func (c *JournalCursor) PinResume(p *JournalResume, key [32]byte) error {
	if len(p.Tables) == 0 {
		return nil
	}
	if len(p.Tables) > (retentionLimit-64)/retentionEntry {
		return dbimage.ErrInvalidFile
	}
	block := imageblock.Borrow()
	defer block.Release()
	n := 64 + len(p.Tables)*retentionEntry
	raw := block[:]
	if n > len(raw) {
		raw = make([]byte, n)
	}
	raw = append(raw[:0], key[:]...)
	for _, m := range p.Tables {
		if m.PrefixProof == [32]byte{} {
			continue
		}
		h := m.Source.Header
		raw = append(raw, h.JournalID[:]...)
		raw = binary.LittleEndian.AppendUint64(raw, h.BaseGeneration)
		raw = binary.LittleEndian.AppendUint64(raw, h.BaseSequence)
		raw = binary.LittleEndian.AppendUint64(raw, retentionFloor(m.Source.Offset, h.SectorSize))
	}
	if len(raw) == 32 {
		return nil
	}
	if len(raw) > 32+retentionEntry {
		sort.Sort(retentionIndex(raw[32:]))
	}
	sum := sha256.Sum256(raw)
	if err := dbimage.Replace(filepath.Join(c.db.dataDir, retentionName), append(raw, sum[:]...)); err != nil {
		return err
	}
	for _, m := range c.members {
		if saved := p.Tables[m.file]; saved != nil && saved.PrefixProof != [32]byte{} {
			m.table.ReleaseSplitArchive(m.image.split, saved.Source.Header.BaseGeneration)
		}
	}
	return nil
}

// Read at most once per catalog open, and only for a replay candidate.
type startupRetention struct {
	dir    string
	loaded bool
	block  *imageblock.Block
	key    [32]byte
	index  retentionIndex
}

func (s *startupRetention) load() {
	if s.loaded {
		return
	}
	s.loaded = true
	s.block = imageblock.Borrow()
	raw, err := dbimage.ReadInto(filepath.Join(s.dir, retentionName), retentionLimit, s.block[:])
	if err != nil || len(raw) < 64+retentionEntry || (len(raw)-64)%retentionEntry != 0 {
		return
	}
	n := len(raw) - 32
	if sha256.Sum256(raw[:n]) != [32]byte(raw[n:]) {
		return
	}
	key := [32]byte(raw[:32])
	if key == [32]byte{} {
		return
	}
	s.key = key
	s.index = raw[32:n]
}

func (s *startupRetention) release() {
	if s.block != nil {
		s.block.Release()
	}
	*s = startupRetention{}
}

func (s *startupRetention) lookup(id [16]byte) []byte {
	s.load()
	index := s.index
	i := sort.Search(index.Len(), func(i int) bool { return bytes.Compare(index.at(i)[:16], id[:]) >= 0 })
	if i == index.Len() || [16]byte(index.at(i)[:16]) != id {
		return nil
	}
	return index.at(i)
}

func (s *startupRetention) matches(id [16]byte, base, seq uint64) bool {
	row := s.lookup(id)
	return row != nil && binary.LittleEndian.Uint64(row[16:]) == base && binary.LittleEndian.Uint64(row[24:]) == seq
}

func (s *startupRetention) preservePublisherWindows(opened []catalogTableOpen) {
	for _, entry := range opened {
		if entry.table == nil || !entry.table.collection.CanRecoverFold() {
			continue
		}
		t := entry.table.collection
		h := t.ImagePosition().Header
		row := s.lookup(h.JournalID)
		if row == nil {
			continue
		}
		parked := t.PreserveImageFold(s.key, binary.LittleEndian.Uint64(row[16:]), binary.LittleEndian.Uint64(row[24:]), binary.LittleEndian.Uint64(row[32:]))
		if (parked || t.HasRecoveredImage()) && entry.table.isColumnar() {
			entry.table.columnarCursors.Or(keepColumnarRedo)
		}
	}
}

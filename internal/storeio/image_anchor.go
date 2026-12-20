package storeio

import (
	"crypto/sha256"
	"encoding/binary"
)

// imageAnchor is armed only by a checkpoint under the table writer gate.
// The split path can carry it into the alternating header only if the
// checkpoint still covers the exact journal at the point of recycling.
type imageAnchor struct {
	position   RecoveryPosition
	proof      [32]byte
	generation uint64
}

func (p RecoveryPosition) imageProof(digest [32]byte) [32]byte {
	var b [RecoveryJournalHeaderSize + 24 + 32]byte
	if _, err := EncodeRecoveryJournalHeader(b[:], p.Header); err != nil {
		return [32]byte{}
	}
	tail := b[RecoveryJournalHeaderSize:]
	binary.LittleEndian.PutUint64(tail, p.Offset)
	binary.LittleEndian.PutUint64(tail[8:], p.Sequence)
	binary.LittleEndian.PutUint64(tail[16:], p.Generation)
	copy(tail[24:], digest[:])
	return sha256.Sum256(b[:])
}

func (s *ImageSplit) Anchor(p RecoveryPosition, digest [32]byte) {
	s.anchor = imageAnchor{position: p, proof: p.imageProof(digest)}
}

// AfterRecycle verifies that the new base covers exactly the saved cut.
// The caller must still check any newer appends under the writer gate.
func (p RecoveryPosition) AfterRecycle(h RecoveryJournalHeader, digest [32]byte) (RecoveryPosition, bool) {
	if h.ImageProof == ([32]byte{}) || h.StoreID != p.Header.StoreID || h.JournalID != p.Header.JournalID ||
		h.SectorSize != p.Header.SectorSize || h.RecycleCount <= p.Header.RecycleCount ||
		p.Sequence == 0 || h.BaseSequence != p.Sequence-1 || h.BaseGeneration < p.Generation || h.BaseGeneration-p.Generation > 1 ||
		h.ImageProof != p.imageProof(digest) {
		return p, false
	}
	return RecoveryPosition{Header: h, Generation: h.BaseGeneration, Sequence: p.Sequence}, true
}

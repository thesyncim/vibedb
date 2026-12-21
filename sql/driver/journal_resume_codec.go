package driver

import (
	"encoding/binary"
	"strings"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// A checkpoint uses the durable header codecs, including their validation
// and CRCs. Only the zero padding before the eight-byte trailer is omitted.
const resumeSector = storeio.RecoveryJournalHeaderSize

func appendResumeHeader(dst, sector []byte) []byte {
	body := sector[:len(sector)-8]
	for len(body) > 0 && body[len(body)-1] == 0 {
		body = body[:len(body)-1]
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(len(body)))
	dst = append(dst, body...)
	return append(dst, sector[len(sector)-8:]...)
}

type resumeReader []byte

func (r *resumeReader) header(sector []byte) bool {
	b := *r
	if len(b) < 10 {
		return false
	}
	n := int(binary.LittleEndian.Uint16(b))
	if n == 0 || n > len(sector)-8 || len(b) < 10+n || b[n+1] == 0 {
		return false
	}
	copy(sector, b[2:2+n])
	clear(sector[n : len(sector)-8])
	copy(sector[len(sector)-8:], b[2+n:10+n])
	*r = b[10+n:]
	return true
}

func appendResumePosition(dst, header []byte, p storeio.RecoveryPosition) ([]byte, error) {
	if _, err := storeio.EncodeRecoveryJournalHeader(header, p.Header); err != nil {
		return nil, err
	}
	dst = appendResumeHeader(dst, header)
	dst = binary.LittleEndian.AppendUint64(dst, p.Offset)
	dst = binary.LittleEndian.AppendUint64(dst, p.Sequence)
	return binary.LittleEndian.AppendUint64(dst, p.Generation), nil
}

func (r *resumeReader) position(p *storeio.RecoveryPosition, sector []byte) bool {
	if !r.header(sector[:]) || len(*r) < 24 {
		return false
	}
	h, err := storeio.DecodeRecoveryJournalHeader(sector[:])
	if err != nil {
		return false
	}
	b := *r
	p.Header = h
	p.Offset = binary.LittleEndian.Uint64(b)
	p.Sequence = binary.LittleEndian.Uint64(b[8:])
	p.Generation = binary.LittleEndian.Uint64(b[16:])
	*r = b[24:]
	return p.Offset <= h.Capacity && p.Offset%uint64(h.SectorSize) == 0 && p.Generation >= h.BaseGeneration && p.Sequence > h.BaseSequence
}

// AppendResume appends the checkpoint in cursor order, without sorting
// or persisting temporary hashes, pending frames or live ownership keys.
func (c *JournalCursor) AppendResume(dst []byte, p *JournalResume) ([]byte, error) {
	if len(c.members) != len(p.Tables) {
		return nil, storeio.ErrJournalGap
	}
	// One borrowed sector serves every table, including large catalogs.
	block := imageblock.Borrow()
	defer block.Release()
	dst = binary.LittleEndian.AppendUint64(dst, p.Revision)
	for i := range p.Metadata {
		dst = append(dst, p.Metadata[i][:]...)
	}
	dst = append(dst, p.MarkerDigest[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, p.Marker.Offset)
	dst = binary.LittleEndian.AppendUint64(dst, p.Marker.Sequence)
	if p.Marker == (storeio.MarkerPosition{}) {
		dst = append(dst, 0, 0)
	} else {
		header := block[:storeio.TxnMarkerHeaderSize]
		if _, err := storeio.EncodeTxnMarkerHeader(header[:], p.Marker.Header); err != nil {
			return nil, err
		}
		dst = appendResumeHeader(dst, header)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(c.members)))
	for i := range c.members {
		name := c.members[i].file
		m := p.Tables[name]
		if m == nil || len(name) == 0 || len(name) > 255 {
			return nil, storeio.ErrJournalGap
		}
		dst = append(dst, byte(len(name)))
		dst = append(dst, name...)
		dst = append(dst, m.Digest[:]...)
		dst = append(dst, m.PrefixProof[:]...)
		var err error
		dst, err = appendResumePosition(dst, block[:resumeSector], m.Source)
		if err != nil {
			return nil, err
		}
		if m.Replica == m.Source {
			dst = append(dst, 0, 0)
		} else {
			dst, err = appendResumePosition(dst, block[:resumeSector], m.Replica)
			if err != nil {
				return nil, err
			}
		}
		if len(dst) > 4<<20 {
			return nil, storeio.ErrJournalGap
		}
	}
	return dst, nil
}

// DecodeJournalResume owns all decoded state. No references to the input
// block may escape because manifest reads reuse that block immediately.
func DecodeJournalResume(b []byte) (JournalResume, error) {
	var p JournalResume
	if len(b) < 154 || len(b) > 4<<20 {
		return p, storeio.ErrJournalGap
	}
	p.Revision = binary.LittleEndian.Uint64(b)
	for i := range p.Metadata {
		copy(p.Metadata[i][:], b[8+i*32:])
	}
	copy(p.MarkerDigest[:], b[104:])
	p.Marker.Offset = binary.LittleEndian.Uint64(b[136:])
	p.Marker.Sequence = binary.LittleEndian.Uint64(b[144:])
	block := imageblock.Borrow()
	defer block.Release()
	r := resumeReader(b[152:])
	if binary.LittleEndian.Uint16(r) == 0 {
		if p.Marker.Offset != 0 || p.Marker.Sequence != 0 {
			return JournalResume{}, storeio.ErrJournalGap
		}
		r = r[2:]
	} else {
		sector := block[:storeio.TxnMarkerHeaderSize]
		if !r.header(sector[:]) {
			return JournalResume{}, storeio.ErrJournalGap
		}
		h, err := storeio.DecodeTxnMarkerHeader(sector[:])
		if err != nil {
			return JournalResume{}, err
		}
		p.Marker.Header = h
	}
	// Bound both allocations by the remaining bytes before trusting the
	// count. A journal header extends at least through its capacity word.
	const minTable = 1 + 1 + 64 + 2 + 73 + 8 + 24 + 2
	if len(r) < 4 {
		return JournalResume{}, storeio.ErrJournalGap
	}
	count := binary.LittleEndian.Uint32(r)
	r = r[4:]
	if uint64(count) > uint64(len(r)/minTable) {
		return JournalResume{}, storeio.ErrJournalGap
	}
	p.Tables = make(map[string]*resumeMember, count)
	members := make([]resumeMember, count)
	// Journal filenames normally have a fixed width. Pack them into
	// owned immutable storage without retaining the checkpoint buffer.
	var names strings.Builder
	if count > 1 {
		names.Grow(min(int(count)*int(r[0]), len(r)/4))
	}
	var last string
	for i := range members {
		if len(r) == 0 {
			return JournalResume{}, storeio.ErrJournalGap
		}
		n := int(r[0])
		if n == 0 || len(r) < 1+n+64 {
			return JournalResume{}, storeio.ErrJournalGap
		}
		start := names.Len()
		names.Write(r[1 : 1+n])
		name := names.String()[start:]
		if name <= last {
			return JournalResume{}, storeio.ErrJournalGap
		}
		last = name
		r = r[1+n:]
		m := &members[i]
		copy(m.Digest[:], r[:32])
		copy(m.PrefixProof[:], r[32:64])
		r = r[64:]
		if !r.position(&m.Source, block[:resumeSector]) || len(r) < 2 {
			return JournalResume{}, storeio.ErrJournalGap
		}
		if binary.LittleEndian.Uint16(r) == 0 {
			m.Replica = m.Source
			r = r[2:]
		} else if !r.position(&m.Replica, block[:resumeSector]) {
			return JournalResume{}, storeio.ErrJournalGap
		}
		p.Tables[name] = m
	}
	if len(r) != 0 {
		return JournalResume{}, storeio.ErrJournalGap
	}
	return p, nil
}

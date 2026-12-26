package durable

import (
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/pageio"
	"hash/crc32"
	"os"
	"path/filepath"
)

// VCDU binary manifest layout (all multi-byte integers little-endian):
//
//	Header (32 B):
//	  [0..3]   Magic       "VCDU" (0x55444356 LE)
//	  [4..5]   Version     uint16 = 1
//	  [6..7]   Flags       uint16 = 0
//	  [8..11]  LeafCount   uint32
//	  [12..15] NodeCount   uint32
//	  [16..19] BranchCount uint32
//	  [20..27] TotalBytes  uint64 (includes trailing 4-byte CRC32C)
//	  [28..31] PayloadOff  uint32 (offset of contiguous leaf payload arena)
//	Leaf table   (LeafCount * 32 B): DigestLo(8), DigestHi(8), Off(8), Len(4), DataCRC(4)
//	Node table   (NodeCount * 68 B): Children[16](64), Shift(1), Count(2), Reserved(1)
//	Branch table (BranchCount * 24 B): BranchID(8), RootNode(4), RootShift(1), Reserved(3), LeafCount(8)
//	Payload arena: concatenated raw leaf payloads starting at PayloadOff
//	Trailer (4 B): Castagnoli CRC32C over [0, TotalBytes-4)

const (
	vcduMagic0     = 'V'
	vcduMagic1     = 'C'
	vcduMagic2     = 'D'
	vcduMagic3     = 'U'
	vcduVersion    = uint16(1)
	vcduHdrLen     = 32
	vcduLeafRecLen = 32
	vcduNodeRecLen = 68
	vcduBrRecLen   = 24
	vcduCRCLen     = 4
)

// MarshalManifestInto serializes the store snapshot in canonical VCDU format,
// appending to dst[:0]. Live leaves, nodes, and branches are compacted to
// contiguous 1-based indices with no free-list holes.
func (s *CowBranchStore) MarshalManifestInto(dst []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return dst[:0], ErrClosed
	}

	leafMap := make([]uint32, len(s.leaves))
	var leafCount uint32
	var payloadBytes uint64
	for i := 1; i < len(s.leaves); i++ {
		if s.leaves[i].inUse == 0 {
			continue
		}
		leafCount++
		leafMap[i] = leafCount
		payloadBytes += uint64(s.leaves[i].dataLen)
	}

	nodeMap := make([]uint32, len(s.nodes))
	var nodeCount uint32
	for i := 1; i < len(s.nodes); i++ {
		if s.nodes[i].inUse == 0 {
			continue
		}
		nodeCount++
		nodeMap[i] = nodeCount
	}

	var branchCount uint32
	for i := 1; i < len(s.branches); i++ {
		if s.branches[i].active != 0 {
			branchCount++
		}
	}

	payloadOff64 := uint64(vcduHdrLen) +
		uint64(leafCount)*vcduLeafRecLen +
		uint64(nodeCount)*vcduNodeRecLen +
		uint64(branchCount)*vcduBrRecLen
	if payloadOff64 > uint64(^uint32(0)) {
		return dst[:0], ErrCowCorrupt
	}
	totalBytes := payloadOff64 + payloadBytes + vcduCRCLen
	if totalBytes < payloadOff64 || totalBytes > uint64(int(^uint(0)>>1)) {
		return dst[:0], ErrCowCorrupt
	}

	total := int(totalBytes)
	if cap(dst) < total {
		dst = make([]byte, total)
	} else {
		dst = dst[:total]
	}

	dst[0], dst[1], dst[2], dst[3] = vcduMagic0, vcduMagic1, vcduMagic2, vcduMagic3
	binary.LittleEndian.PutUint16(dst[4:6], vcduVersion)
	binary.LittleEndian.PutUint16(dst[6:8], 0)
	binary.LittleEndian.PutUint32(dst[8:12], leafCount)
	binary.LittleEndian.PutUint32(dst[12:16], nodeCount)
	binary.LittleEndian.PutUint32(dst[16:20], branchCount)
	binary.LittleEndian.PutUint64(dst[20:28], totalBytes)
	binary.LittleEndian.PutUint32(dst[28:32], uint32(payloadOff64))

	pos := vcduHdrLen
	var pCursor uint64
	pBase := int(payloadOff64)
	for i := 1; i < len(s.leaves); i++ {
		lf := s.leaves[i]
		if lf.inUse == 0 {
			continue
		}
		binary.LittleEndian.PutUint64(dst[pos:pos+8], lf.digest[0])
		binary.LittleEndian.PutUint64(dst[pos+8:pos+16], lf.digest[1])
		binary.LittleEndian.PutUint64(dst[pos+16:pos+24], pCursor)
		binary.LittleEndian.PutUint32(dst[pos+24:pos+28], lf.dataLen)
		binary.LittleEndian.PutUint32(dst[pos+28:pos+32], lf.dataCRC)
		if lf.dataLen > 0 {
			raw := s.payload[lf.dataOff : lf.dataOff+uint64(lf.dataLen)]
			copy(dst[pBase+int(pCursor):pBase+int(pCursor)+len(raw)], raw)
			pCursor += uint64(lf.dataLen)
		}
		pos += vcduLeafRecLen
	}

	for i := 1; i < len(s.nodes); i++ {
		nd := s.nodes[i]
		if nd.inUse == 0 {
			continue
		}
		for j := 0; j < cowBranchFan; j++ {
			c := nd.children[j]
			if c != 0 {
				if nd.shift == 0 {
					c = leafMap[c]
				} else {
					c = nodeMap[c]
				}
			}
			binary.LittleEndian.PutUint32(dst[pos+j*4:pos+j*4+4], c)
		}
		dst[pos+64] = nd.shift
		binary.LittleEndian.PutUint16(dst[pos+65:pos+67], nd.count)
		dst[pos+67] = 0
		pos += vcduNodeRecLen
	}

	for i := 1; i < len(s.branches); i++ {
		br := s.branches[i]
		if br.active == 0 {
			continue
		}
		root := br.root
		if root != cowNilNode {
			root = nodeMap[root]
		}
		binary.LittleEndian.PutUint64(dst[pos:pos+8], br.id)
		binary.LittleEndian.PutUint32(dst[pos+8:pos+12], root)
		dst[pos+12] = br.rootShift
		dst[pos+13], dst[pos+14], dst[pos+15] = 0, 0, 0
		binary.LittleEndian.PutUint64(dst[pos+16:pos+24], br.leafCount)
		pos += vcduBrRecLen
	}

	crc := crc32.Checksum(dst[:total-vcduCRCLen], cowCRCTable)
	binary.LittleEndian.PutUint32(dst[total-vcduCRCLen:], crc)
	return dst, nil
}

// UnmarshalCowBranchStore parses and strictly validates a VCDU manifest.
// Every header bound, CRC32C, content digest, DAG shift invariant, branch
// leaf count, and node/leaf reachability (refCount > 0) is verified before
// returning; any violation fails closed.
func UnmarshalCowBranchStore(src []byte) (*CowBranchStore, error) {
	if len(src) < vcduHdrLen+vcduCRCLen {
		return nil, ErrCowCorrupt
	}
	if src[0] != vcduMagic0 || src[1] != vcduMagic1 || src[2] != vcduMagic2 || src[3] != vcduMagic3 {
		return nil, ErrCowBadMagic
	}
	if binary.LittleEndian.Uint16(src[4:6]) != vcduVersion || binary.LittleEndian.Uint16(src[6:8]) != 0 {
		return nil, ErrCowCorrupt
	}
	leafCount := binary.LittleEndian.Uint32(src[8:12])
	nodeCount := binary.LittleEndian.Uint32(src[12:16])
	branchCount := binary.LittleEndian.Uint32(src[16:20])
	totalBytes := binary.LittleEndian.Uint64(src[20:28])
	payloadOff := binary.LittleEndian.Uint32(src[28:32])
	if totalBytes != uint64(len(src)) {
		return nil, ErrCowCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(src[len(src)-vcduCRCLen:])
	if crc32.Checksum(src[:len(src)-vcduCRCLen], cowCRCTable) != wantCRC {
		return nil, ErrCowBadCRC
	}

	tableEnd := uint64(vcduHdrLen) +
		uint64(leafCount)*vcduLeafRecLen +
		uint64(nodeCount)*vcduNodeRecLen +
		uint64(branchCount)*vcduBrRecLen
	payloadEnd := uint64(len(src) - vcduCRCLen)
	if tableEnd != uint64(payloadOff) || uint64(payloadOff) > payloadEnd {
		return nil, ErrCowCorrupt
	}
	arena := src[payloadOff:payloadEnd]

	s := NewCowBranchStore()
	ok := false
	defer func() {
		if !ok {
			_ = s.Close()
		}
	}()
	if cap(s.leaves) < int(leafCount)+1 {
		s.leaves = make([]cowLeaf, 1, int(leafCount)+1)
	}
	if cap(s.nodes) < int(nodeCount)+1 {
		s.nodes = make([]cowNode, 1, int(nodeCount)+1)
	}
	if cap(s.branches) < int(branchCount)+1 {
		s.branches = make([]cowBranch, 1, int(branchCount)+1)
	}
	if len(arena) > 0 {
		off := s.allocPayload(uint64(len(arena)))
		copy(s.payload[off:off+uint64(len(arena))], arena)
	}

	// 1. Validate leaves and populate dedup index.
	pos := vcduHdrLen
	var uniqueBytes uint64
	for i := uint32(1); i <= leafCount; i++ {
		d := ContentHash{
			binary.LittleEndian.Uint64(src[pos : pos+8]),
			binary.LittleEndian.Uint64(src[pos+8 : pos+16]),
		}
		off := binary.LittleEndian.Uint64(src[pos+16 : pos+24])
		ln := binary.LittleEndian.Uint32(src[pos+24 : pos+28])
		dataCRC := binary.LittleEndian.Uint32(src[pos+28 : pos+32])
		end := off + uint64(ln)
		if end < off || end > uint64(len(arena)) {
			return nil, ErrCowCorrupt
		}
		raw := s.payload[off:end]
		if crc32.Checksum(raw, cowCRCTable) != dataCRC {
			return nil, ErrCowBadCRC
		}
		if HashLeafContent(raw) != d || s.lookupDedup(d) != cowNilLeaf {
			return nil, ErrCowCorrupt
		}
		s.leaves = append(s.leaves, cowLeaf{
			digest:  d,
			dataOff: off,
			dataLen: ln,
			dataCRC: dataCRC,
			inUse:   1,
		})
		s.insertDedup(d, i)
		uniqueBytes += uint64(ln)
		pos += vcduLeafRecLen
	}
	s.liveLeaves = uint64(leafCount)
	s.uniqueBytes = uniqueBytes

	// 2. Parse nodes and verify local bounds/counts.
	for i := uint32(1); i <= nodeCount; i++ {
		var nd cowNode
		nd.shift = src[pos+64]
		nd.count = binary.LittleEndian.Uint16(src[pos+65 : pos+67])
		if src[pos+67] != 0 || nd.shift > cowMaxShift || nd.shift%cowBranchBits != 0 {
			return nil, ErrCowCorrupt
		}
		var nonZero uint16
		for j := 0; j < cowBranchFan; j++ {
			c := binary.LittleEndian.Uint32(src[pos+j*4 : pos+j*4+4])
			nd.children[j] = c
			if c == 0 {
				continue
			}
			nonZero++
			if nd.shift == 0 {
				if c > leafCount {
					return nil, ErrCowCorrupt
				}
			} else if c > nodeCount {
				return nil, ErrCowCorrupt
			}
		}
		if nonZero == 0 || nonZero != nd.count {
			return nil, ErrCowCorrupt
		}
		nd.inUse = 1
		s.nodes = append(s.nodes, nd)
		pos += vcduNodeRecLen
	}
	s.liveNodes = uint64(nodeCount)

	// 3. Enforce strict shift monotonicity (guarantees acyclic DAG).
	for i := uint32(1); i <= nodeCount; i++ {
		nd := &s.nodes[i]
		if nd.shift == 0 {
			continue
		}
		wantChildShift := nd.shift - cowBranchBits
		for j := 0; j < cowBranchFan; j++ {
			c := nd.children[j]
			if c != 0 && s.nodes[c].shift != wantChildShift {
				return nil, ErrCowCorrupt
			}
		}
	}

	// 4. Compute exact subtree leaf counts and logical payload bytes bottom-up.
	subCount := make([]uint64, nodeCount+1)
	subBytes := make([]uint64, nodeCount+1)
	for sh := uint8(0); sh <= cowMaxShift; sh += cowBranchBits {
		for i := uint32(1); i <= nodeCount; i++ {
			nd := &s.nodes[i]
			if nd.shift != sh {
				continue
			}
			var sumC, sumB uint64
			for j := 0; j < cowBranchFan; j++ {
				c := nd.children[j]
				if c == 0 {
					continue
				}
				if sh == 0 {
					sumC++
					sumB += uint64(s.leaves[c].dataLen)
				} else {
					sumC += subCount[c]
					sumB += subBytes[c]
				}
			}
			subCount[i] = sumC
			subBytes[i] = sumB
		}
	}

	// 5. Reconstruct refCounts from edges + branch roots; reject unreachable orphans.
	for i := uint32(1); i <= nodeCount; i++ {
		nd := &s.nodes[i]
		for j := 0; j < cowBranchFan; j++ {
			c := nd.children[j]
			if c == 0 {
				continue
			}
			if nd.shift == 0 {
				s.leaves[c].refCount++
			} else {
				s.nodes[c].refCount++
			}
		}
	}

	var logicalLeaves, logicalBytes uint64
	for i := uint32(1); i <= branchCount; i++ {
		id := binary.LittleEndian.Uint64(src[pos : pos+8])
		root := binary.LittleEndian.Uint32(src[pos+8 : pos+12])
		rootShift := src[pos+12]
		if id == 0 || src[pos+13] != 0 || src[pos+14] != 0 || src[pos+15] != 0 {
			return nil, ErrCowCorrupt
		}
		lc := binary.LittleEndian.Uint64(src[pos+16 : pos+24])
		if s.lookupBranchSlot(id) != cowNilBranch {
			return nil, ErrCowCorrupt
		}
		var pb uint64
		if root == cowNilNode {
			if rootShift != 0 || lc != 0 {
				return nil, ErrCowCorrupt
			}
		} else {
			if root > nodeCount || s.nodes[root].shift != rootShift || subCount[root] != lc {
				return nil, ErrCowCorrupt
			}
			s.nodes[root].refCount++
			pb = subBytes[root]
		}
		s.allocBranch(id, root, rootShift, lc, pb)
		logicalLeaves += lc
		logicalBytes += pb
		pos += vcduBrRecLen
	}
	s.logicalLeaves = logicalLeaves
	s.logicalBytes = logicalBytes

	for i := uint32(1); i <= nodeCount; i++ {
		if s.nodes[i].refCount == 0 {
			return nil, ErrCowCorrupt
		}
	}
	for i := uint32(1); i <= leafCount; i++ {
		if s.leaves[i].refCount == 0 {
			return nil, ErrCowCorrupt
		}
	}
	ok = true
	return s, nil
}

// Save atomically persists the store as a VCDU manifest file (tmp + fsync +
// rename + parent directory fsync).
func (s *CowBranchStore) Save(path string) error {
	buf, err := s.MarshalManifestInto(nil)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vcdu-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(buf); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	d, err := os.Open(dir)
	if err == nil {
		_ = pageio.DataSync(d)
		_ = d.Close()
	}
	return nil
}

// OpenCowBranchStore loads and strictly validates a persisted VCDU manifest.
func OpenCowBranchStore(path string) (*CowBranchStore, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return UnmarshalCowBranchStore(data)
}

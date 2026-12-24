package exprjit

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	// IRWireMagic identifies an EJI1 portable verified exprjit IR frame.
	IRWireMagic = "EJI1"
	// IRWireVersion is the canonical EJI1 wire format version.
	IRWireVersion uint8 = 1

	irWireHeaderLen = 20
	irWireCRCLen    = 4

	irPresCol      uint8 = 1 << 0
	irPresA        uint8 = 1 << 1
	irPresB        uint8 = 1 << 2
	irPresC        uint8 = 1 << 3
	irPresImm      uint8 = 1 << 4
	irPresMask     uint8 = 1 << 5
	irPresReserved uint8 = 0xC0
)

var (
	// ErrIRWireCorrupt reports a magic, version, flag, CRC32C, truncation,
	// trailing-byte, or node-decoding violation in an EJI1 frame.
	ErrIRWireCorrupt = errors.New("exprjit: corrupt EJI1 IR frame")
	// ErrIRWireBufferTooSmall reports a caller-provided node slice shorter than NodeCount.
	ErrIRWireBufferTooSmall = errors.New("exprjit: EJI1 node buffer too small")
)

func irZigZagEncode(v int64) uint64 {
	return (uint64(v) << 1) ^ uint64(v>>63)
}

func irZigZagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func irGrow(dst []byte, need int) []byte {
	if cap(dst) < need {
		grown := make([]byte, need, max(cap(dst)*2, need))
		copy(grown, dst)
		return grown
	}
	return dst[:need]
}

// EncodeIRFrame packs prog into a compact, Castagnoli CRC32C-authenticated EJI1
// binary frame appended to dst[:0]. Typical 4–8 node DAGs encode to 32–96 bytes.
//
// Warm calls allocate 0 B/op, 0 allocs/op when dst has sufficient capacity.
func EncodeIRFrame(dst []byte, prog *Program) ([]byte, error) {
	if prog == nil {
		return dst[:0], fmt.Errorf("%w: nil program", ErrInvalidIR)
	}
	if _, err := verifyIRNoAlloc(prog); err != nil {
		return dst[:0], err
	}
	nodeCount := len(prog.Nodes)
	if nodeCount == 0 || nodeCount > MaxOps {
		return dst[:0], fmt.Errorf("%w: node count %d out of [1,%d]", ErrInvalidIR, nodeCount, MaxOps)
	}

	// Reserve header; append variable-length encoded nodes directly.
	dst = irGrow(dst[:0], irWireHeaderLen)[:irWireHeaderLen]
	var tmp [binary.MaxVarintLen64]byte
	for i := range nodeCount {
		n := &prog.Nodes[i]
		var pres uint8
		if n.Col != 0 {
			pres |= irPresCol
		}
		if n.A != -1 {
			if n.A < 0 || n.A >= int32(nodeCount) {
				return dst[:0], ErrInvalidIR
			}
			pres |= irPresA
		}
		if n.B != -1 {
			if n.B < 0 || n.B >= int32(nodeCount) {
				return dst[:0], ErrInvalidIR
			}
			pres |= irPresB
		}
		if n.C != -1 {
			if n.C < 0 || n.C >= int32(nodeCount) {
				return dst[:0], ErrInvalidIR
			}
			pres |= irPresC
		}
		if n.Imm != 0 {
			pres |= irPresImm
		}
		if n.Mask != 0 {
			pres |= irPresMask
		}
		dst = append(dst, byte(n.Op), pres)
		if pres&irPresCol != 0 {
			dst = append(dst, n.Col)
		}
		if pres&irPresA != 0 {
			dst = append(dst, byte(n.A))
		}
		if pres&irPresB != 0 {
			dst = append(dst, byte(n.B))
		}
		if pres&irPresC != 0 {
			dst = append(dst, byte(n.C))
		}
		if pres&irPresImm != 0 {
			k := binary.PutUvarint(tmp[:], irZigZagEncode(n.Imm))
			dst = append(dst, tmp[:k]...)
		}
		if pres&irPresMask != 0 {
			k := binary.PutUvarint(tmp[:], n.Mask)
			dst = append(dst, tmp[:k]...)
		}
	}

	bodyLen := len(dst) - irWireHeaderLen
	dst[0] = IRWireMagic[0]
	dst[1] = IRWireMagic[1]
	dst[2] = IRWireMagic[2]
	dst[3] = IRWireMagic[3]
	dst[4] = IRWireVersion
	dst[5] = 0
	dst[6] = byte(prog.NumCols)
	dst[7] = byte(prog.Sink)
	dst[8] = byte(nodeCount)
	dst[9] = byte(int8(prog.FilterNode))
	dst[10] = byte(int8(prog.ValueNode))
	dst[11] = byte(int8(prog.GroupCol))
	binary.LittleEndian.PutUint32(dst[12:16], uint32(prog.MaxGroups))
	binary.LittleEndian.PutUint32(dst[16:20], uint32(bodyLen))

	sum := crc32c.Checksum(dst)
	dst = append(dst, byte(sum), byte(sum>>8), byte(sum>>16), byte(sum>>24))
	return dst, nil
}

// DecodeIRFrameInto validates an EJI1 frame (magic, version, reserved flags,
// exact length, Castagnoli CRC32C, and strict node decoding) into nodes[:n]
// and ALWAYS runs full metadata-driven DAG/type verification fail-closed
// before returning.
//
// Warm calls allocate 0 B/op, 0 allocs/op when len(nodes) >= NodeCount.
// Callers executing native machine code via CodeCache.Compile receive a second
// independent VerifyIR + instruction verifier gate before executable mmap.
func DecodeIRFrameInto(raw []byte, nodes []Node) (VerifiedProgram, error) {
	if len(raw) < irWireHeaderLen+irWireCRCLen {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}
	if raw[0] != IRWireMagic[0] || raw[1] != IRWireMagic[1] || raw[2] != IRWireMagic[2] || raw[3] != IRWireMagic[3] {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}
	if raw[4] != IRWireVersion || raw[5] != 0 {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}
	crcOff := len(raw) - irWireCRCLen
	if crc32c.Checksum(raw[:crcOff]) != binary.LittleEndian.Uint32(raw[crcOff:]) {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}

	numCols := int(raw[6])
	sink := SinkKind(raw[7])
	nodeCount := int(raw[8])
	filterNode := int(int8(raw[9]))
	valueNode := int(int8(raw[10]))
	groupCol := int(int8(raw[11]))
	maxGroupsU := binary.LittleEndian.Uint32(raw[12:16])
	bodyLen := uint64(binary.LittleEndian.Uint32(raw[16:20]))

	if uint64(irWireHeaderLen)+bodyLen+uint64(irWireCRCLen) != uint64(len(raw)) {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}
	if nodeCount <= 0 || nodeCount > MaxOps || maxGroupsU > MaxGroups {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}
	if len(nodes) < nodeCount {
		return VerifiedProgram{}, ErrIRWireBufferTooSmall
	}

	body := raw[irWireHeaderLen:crcOff]
	pos := 0
	for i := range nodeCount {
		if pos+2 > len(body) {
			return VerifiedProgram{}, ErrIRWireCorrupt
		}
		op := Op(body[pos])
		pres := body[pos+1]
		pos += 2
		if pres&irPresReserved != 0 {
			return VerifiedProgram{}, ErrIRWireCorrupt
		}
		n := Node{Op: op, A: -1, B: -1, C: -1}
		if pres&irPresCol != 0 {
			if pos >= len(body) {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.Col = body[pos]
			pos++
		}
		if pres&irPresA != 0 {
			if pos >= len(body) {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.A = int32(body[pos])
			pos++
		}
		if pres&irPresB != 0 {
			if pos >= len(body) {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.B = int32(body[pos])
			pos++
		}
		if pres&irPresC != 0 {
			if pos >= len(body) {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.C = int32(body[pos])
			pos++
		}
		if pres&irPresImm != 0 {
			u, k := binary.Uvarint(body[pos:])
			if k <= 0 {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.Imm = irZigZagDecode(u)
			pos += k
		}
		if pres&irPresMask != 0 {
			u, k := binary.Uvarint(body[pos:])
			if k <= 0 {
				return VerifiedProgram{}, ErrIRWireCorrupt
			}
			n.Mask = u
			pos += k
		}
		nodes[i] = n
	}
	if pos != len(body) {
		return VerifiedProgram{}, ErrIRWireCorrupt
	}

	prog := Program{
		Nodes:      nodes[:nodeCount],
		NumCols:    numCols,
		FilterNode: filterNode,
		ValueNode:  valueNode,
		GroupCol:   groupCol,
		MaxGroups:  int(maxGroupsU),
		Sink:       sink,
	}
	return verifyIRNoAlloc(&prog)
}

// verifyIRNoAlloc mirrors VerifyIR using the exact same LookupOpMeta and
// LookupSinkMeta tables with a stack-allocated [MaxOps]ValueType array so
// encode/decode warm paths perform zero heap allocations.
func verifyIRNoAlloc(p *Program) (VerifiedProgram, error) {
	if p == nil {
		return VerifiedProgram{}, ErrInvalidIR
	}
	if p.NumCols < 0 || p.NumCols > MaxCols {
		return VerifiedProgram{}, ErrInvalidIR
	}
	if len(p.Nodes) == 0 || len(p.Nodes) > MaxOps {
		return VerifiedProgram{}, ErrInvalidIR
	}
	sm, ok := LookupSinkMeta(p.Sink)
	if !ok {
		return VerifiedProgram{}, ErrInvalidIR
	}

	var types [MaxOps]ValueType
	var usedCols uint8
	var f64Cols uint8
	usesF64 := sm.NeedsF64
	usesBitset := false
	var bitsetSlotMask uint8

	checkRef := func(idx int32, limit int, want ValueType) bool {
		if idx < 0 || int(idx) >= limit {
			return false
		}
		if want != TypeInvalid && types[idx] != want {
			return false
		}
		return true
	}

	for i := range p.Nodes {
		n := &p.Nodes[i]
		m, ok := LookupOpMeta(n.Op)
		if !ok {
			return VerifiedProgram{}, ErrInvalidIR
		}
		if m.FPEligible {
			usesF64 = true
		}
		args := [3]int32{n.A, n.B, n.C}
		for a := range int(m.Arity) {
			if !checkRef(args[a], i, m.ArgTypes[a]) {
				return VerifiedProgram{}, ErrInvalidIR
			}
		}
		switch n.Op {
		case OpColRef:
			if int(n.Col) >= p.NumCols || (f64Cols&(1<<n.Col)) != 0 {
				return VerifiedProgram{}, ErrInvalidIR
			}
			usedCols |= 1 << n.Col
		case OpF64ColRef:
			if int(n.Col) >= p.NumCols {
				return VerifiedProgram{}, ErrInvalidIR
			}
			if (usedCols&(1<<n.Col)) != 0 && (f64Cols&(1<<n.Col)) == 0 {
				return VerifiedProgram{}, ErrInvalidIR
			}
			usedCols |= 1 << n.Col
			f64Cols |= 1 << n.Col
		case OpSelect:
			if !checkRef(n.C, i, types[n.B]) {
				return VerifiedProgram{}, ErrInvalidIR
			}
			types[i] = types[n.B]
			continue
		case OpCoalesce:
			if !checkRef(n.B, i, types[n.A]) {
				return VerifiedProgram{}, ErrInvalidIR
			}
			types[i] = types[n.A]
			continue
		case OpDivConst, OpModConst:
			if n.Imm == 0 {
				return VerifiedProgram{}, ErrInvalidIR
			}
		case OpBitsetLookup:
			usesBitset = true
		case OpBitsetSlot:
			if n.Imm < 0 || n.Imm >= MaxBitsets {
				return VerifiedProgram{}, ErrInvalidIR
			}
			bitsetSlotMask |= 1 << uint8(n.Imm)
		}
		types[i] = m.RetType
	}

	if p.FilterNode != -1 && !checkRef(int32(p.FilterNode), len(p.Nodes), TypeBool) {
		return VerifiedProgram{}, ErrInvalidIR
	}
	if !sm.NeedsValue {
		if p.ValueNode != -1 {
			return VerifiedProgram{}, ErrInvalidIR
		}
	} else if !checkRef(int32(p.ValueNode), len(p.Nodes), sm.ValueType) {
		return VerifiedProgram{}, ErrInvalidIR
	}
	if sm.NeedsGroup {
		if p.GroupCol < 0 || p.GroupCol >= p.NumCols {
			return VerifiedProgram{}, ErrInvalidIR
		}
		if p.Sink != SinkHashGroupSum && (p.MaxGroups <= 0 || p.MaxGroups > MaxGroups) {
			return VerifiedProgram{}, ErrInvalidIR
		}
		if (f64Cols & (1 << uint8(p.GroupCol))) != 0 {
			return VerifiedProgram{}, ErrInvalidIR
		}
		usedCols |= 1 << uint8(p.GroupCol)
	}

	return VerifiedProgram{
		Program:        *p,
		UsedCol:        usedCols,
		F64ColMask:     f64Cols,
		UsesF64:        usesF64,
		UsesBitset:     usesBitset,
		BitsetSlotMask: bitsetSlotMask,
		FP:             p.Fingerprint(),
	}, nil
}

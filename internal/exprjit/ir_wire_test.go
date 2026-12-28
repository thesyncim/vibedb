package exprjit

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

func buildIRWireFrameForTest(t *testing.T, p *Program) []byte {
	t.Helper()
	raw, err := EncodeIRFrame(nil, p)
	if err != nil {
		t.Fatalf("EncodeIRFrame: %v", err)
	}
	return raw
}

func resignIRWire(frame []byte) []byte {
	out := bytes.Clone(frame)
	crcOff := len(out) - irWireCRCLen
	binary.LittleEndian.PutUint32(out[crcOff:], crc32c.Checksum(out[:crcOff]))
	return out
}

func TestIRWireRoundTripAndParity(t *testing.T) {
	programs := []struct {
		name string
		prog Program
	}{
		{
			name: "between_minmaxsumcount",
			prog: Program{
				NumCols: 2,
				Nodes: []Node{
					ColRef(0),
					ConstI64(100),
					ConstI64(5000),
					Ternary(OpBetween, 0, 1, 2),
					ColRef(1),
				},
				FilterNode: 3,
				ValueNode:  4,
				GroupCol:   -1,
				Sink:       SinkMinMaxSumCount,
			},
		},
		{
			name: "hash_group_sum_bitset",
			prog: Program{
				NumCols: 3,
				Nodes: []Node{
					ColRef(1),
					InBitset64(0, 10, 0xA55A),
					ColRef(2),
				},
				FilterNode: 1,
				ValueNode:  2,
				GroupCol:   0,
				Sink:       SinkHashGroupSum,
			},
		},
		{
			name: "f64_expr_negative_const",
			prog: Program{
				NumCols: 2,
				Nodes: []Node{
					F64ColRef(0),
					F64Const(-3.25),
					Binary(OpF64Mul, 0, 1),
					F64Const(100.0),
					Binary(OpF64Gt, 2, 3),
				},
				FilterNode: 4,
				ValueNode:  2,
				GroupCol:   -1,
				Sink:       SinkSumF64,
			},
		},
		{
			name: "filter_bitmask",
			prog: Program{
				NumCols: 1,
				Nodes: []Node{
					ColRef(0),
					ConstI64(-42),
					Binary(OpGe, 0, 1),
				},
				FilterNode: 2,
				ValueNode:  -1,
				GroupCol:   -1,
				Sink:       SinkFilterBitmask,
			},
		},
	}

	var nodes [MaxOps]Node
	for _, tc := range programs {
		t.Run(tc.name, func(t *testing.T) {
			wantVP, err := VerifyIR(&tc.prog)
			if err != nil {
				t.Fatalf("VerifyIR: %v", err)
			}
			frame := buildIRWireFrameForTest(t, &tc.prog)
			t.Logf("%s: %d bytes", tc.name, len(frame))
			if len(frame) > 128 {
				t.Fatalf("expected compact frame <= 128B, got %dB", len(frame))
			}

			gotVP, err := DecodeIRFrameInto(frame, nodes[:])
			if err != nil {
				t.Fatalf("DecodeIRFrameInto: %v", err)
			}
			if len(wantVP.Types) != len(tc.prog.Nodes) || &wantVP.Program.Nodes[0] == &tc.prog.Nodes[0] {
				t.Fatal("VerifyIR must retain types and own a copy of the nodes")
			}
			if gotVP.Types != nil || &gotVP.Program.Nodes[0] != &nodes[0] {
				t.Fatal("wire verification must borrow the supplied nodes and discard temporary types")
			}
			if gotVP.FP != wantVP.FP ||
				gotVP.UsedCol != wantVP.UsedCol ||
				gotVP.F64ColMask != wantVP.F64ColMask ||
				gotVP.UsesF64 != wantVP.UsesF64 ||
				gotVP.UsesBitset != wantVP.UsesBitset ||
				gotVP.BitsetSlotMask != wantVP.BitsetSlotMask {
				t.Fatalf("metadata mismatch: got %+v want %+v", gotVP, wantVP)
			}
		})
	}
}

func TestIRWireFailClosedRejection(t *testing.T) {
	prog := Program{
		NumCols: 2,
		Nodes: []Node{
			ColRef(0),
			ConstI64(10),
			Binary(OpGt, 0, 1),
			ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		GroupCol:   -1,
		Sink:       SinkSumI64,
	}
	good := buildIRWireFrameForTest(t, &prog)
	var nodes [MaxOps]Node

	// Truncation at every prefix length.
	for cut := range len(good) {
		if _, err := DecodeIRFrameInto(good[:cut], nodes[:]); err == nil {
			t.Fatalf("truncation at %d/%d accepted", cut, len(good))
		}
	}
	// Trailing byte appended.
	if _, err := DecodeIRFrameInto(append(bytes.Clone(good), 0), nodes[:]); err == nil {
		t.Fatal("trailing junk accepted")
	}
	// Single-bit flip at every byte offset.
	for pos := range len(good) {
		bad := bytes.Clone(good)
		bad[pos] ^= 0x01
		if _, err := DecodeIRFrameInto(bad, nodes[:]); err == nil {
			t.Fatalf("bit flip at byte %d/%d accepted", pos, len(good))
		}
	}
	// Crafted forged opcode with valid CRC32C must fail closed.
	forgedOp := bytes.Clone(good)
	forgedOp[irWireHeaderLen] = 0xFE
	if _, err := DecodeIRFrameInto(resignIRWire(forgedOp), nodes[:]); err == nil {
		t.Fatal("forged opcode accepted")
	}
	// Crafted reserved header flag with valid CRC32C.
	badFlag := bytes.Clone(good)
	badFlag[5] = 0x01
	if _, err := DecodeIRFrameInto(resignIRWire(badFlag), nodes[:]); err == nil {
		t.Fatal("reserved flag accepted")
	}
	// Crafted bad sink with valid CRC32C.
	badSink := bytes.Clone(good)
	badSink[7] = byte(sinkMax)
	if _, err := DecodeIRFrameInto(resignIRWire(badSink), nodes[:]); err == nil {
		t.Fatal("invalid sink accepted")
	}
	// Crafted forward DAG edge (node 0 referencing node 1) with valid CRC32C.
	var badDAG []byte
	badDAG = append(badDAG, good[:irWireHeaderLen]...)
	badDAG = append(badDAG, byte(OpNeg), irPresA, 1) // node 0 refs node 1 (cycle/forward!)
	badDAG = append(badDAG, byte(OpConstI64), 0)
	badDAG = append(badDAG, byte(OpGt), irPresA|irPresB, 0, 1)
	badDAG = append(badDAG, byte(OpColRef), irPresCol, 1)
	binary.LittleEndian.PutUint32(badDAG[16:20], uint32(len(badDAG)-irWireHeaderLen))
	badDAG = append(badDAG, 0, 0, 0, 0)
	if _, err := DecodeIRFrameInto(resignIRWire(badDAG), nodes[:]); err == nil {
		t.Fatal("DAG cycle/forward edge accepted")
	}
	// Crafted division-by-zero OpDivConst with valid CRC32C.
	divZero := []byte{
		'E', 'J', 'I', '1', 1, 0, 1, byte(SinkSumI64), 2, 0xFF, 1, 0xFF,
		0, 0, 0, 0, 5, 0, 0, 0,
		byte(OpColRef), 0,
		byte(OpDivConst), irPresA, 0, // Imm omitted => 0!
		0, 0, 0, 0,
	}
	if _, err := DecodeIRFrameInto(resignIRWire(divZero), nodes[:]); err == nil {
		t.Fatal("OpDivConst by zero accepted")
	}
	// Caller buffer too small fails closed.
	var tiny [2]Node
	if _, err := DecodeIRFrameInto(good, tiny[:]); err == nil {
		t.Fatal("undersized node buffer accepted")
	}
}

func TestIRRootBoundsZeroAlloc(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("roots fit in int32")
	}
	// The low 32 bits refer to valid nodes. Check the full index before
	// narrowing to the wire representation or indexing during optimization.
	shift := int64(1) << 32
	for _, roots := range [][2]int{{int(shift) + 2, 0}, {2, int(shift)}} {
		p := Program{
			Nodes:   []Node{ColRef(0), ConstI64(0), Binary(OpGt, 0, 1)},
			NumCols: 1, GroupCol: -1, Sink: SinkSumI64,
			FilterNode: roots[0], ValueNode: roots[1],
		}
		if _, err := VerifyIR(&p); !errors.Is(err, ErrInvalidIR) {
			t.Fatalf("VerifyIR accepted roots %v with error %v", roots, err)
		}
		if _, err := Optimize(&p); !errors.Is(err, ErrInvalidIR) {
			t.Fatalf("Optimize accepted roots %v with error %v", roots, err)
		}
		if a := testing.AllocsPerRun(100, func() {
			if _, err := EncodeIRFrame(nil, &p); err != ErrInvalidIR {
				t.Fatalf("EncodeIRFrame returned %v for roots %v", err, roots)
			}
		}); a != 0 {
			t.Fatalf("invalid root allocated %.2f times", a)
		}
	}
}

func TestIRWireZeroAllocsWarm(t *testing.T) {
	prog := Program{
		NumCols: 2,
		Nodes: []Node{
			ColRef(0),
			ConstI64(100),
			ConstI64(5000),
			Ternary(OpBetween, 0, 1, 2),
			ColRef(1),
		},
		FilterNode: 3,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       SinkMinMaxSumCount,
	}
	buf := make([]byte, 0, 128)
	var nodes [MaxOps]Node
	var err error
	buf, err = EncodeIRFrame(buf[:0], &prog)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeIRFrameInto(buf, nodes[:]); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(100, func() {
		buf, err = EncodeIRFrame(buf[:0], &prog)
		if err != nil {
			panic(err)
		}
	}); a != 0 {
		t.Fatalf("EncodeIRFrame warm allocs: got %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(100, func() {
		if _, e := DecodeIRFrameInto(buf, nodes[:]); e != nil {
			panic(e)
		}
	}); a != 0 {
		t.Fatalf("DecodeIRFrameInto warm allocs: got %.2f, want 0", a)
	}
}

func BenchmarkIRWireEncodeDecode(b *testing.B) {
	prog := Program{
		NumCols: 2,
		Nodes: []Node{
			ColRef(0),
			ConstI64(100),
			ConstI64(5000),
			Ternary(OpBetween, 0, 1, 2),
			ColRef(1),
		},
		FilterNode: 3,
		ValueNode:  4,
		GroupCol:   -1,
		Sink:       SinkMinMaxSumCount,
	}
	buf := make([]byte, 0, 128)
	var nodes [MaxOps]Node
	buf, _ = EncodeIRFrame(buf[:0], &prog)

	b.Run("Encode", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(buf)))
		for range b.N {
			buf, _ = EncodeIRFrame(buf[:0], &prog)
		}
	})
	b.Run("DecodeVerify", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(buf)))
		for range b.N {
			_, _ = DecodeIRFrameInto(buf, nodes[:])
		}
	})
}

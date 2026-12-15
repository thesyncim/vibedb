package graph

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func TestScanFrames(t *testing.T) {
	rng := rand.New(rand.NewPCG(1234, 5678))
	ids := make([]NodeID, scanPage+blockRows)
	buf := make([]byte, responseHeader+4*(scanPage+expansionBatch))
	var c lz4.Compressor
	for _, random := range []bool{false, true} {
		for i := range ids {
			ids[i] = NodeID(i % 32)
			if random {
				ids[i] = NodeID(rng.Uint32())
			}
		}
		var wire bytes.Buffer
		if err := writeScan(&wire, buf, ids, &c); err != nil {
			t.Fatal(err)
		}
		zipped := binary.LittleEndian.Uint32(wire.Bytes()[4:])&compressedIDs != 0
		if zipped == random && binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
			t.Fatal("unexpected encoding", random, zipped)
		}
		got, err := readIDs(shortRead{bytes.NewReader(wire.Bytes())}, buf, responseHeader, nil, len(ids))
		if err != nil || !slices.Equal(got, ids) {
			t.Fatal(err, len(got))
		}
		if !zipped {
			continue
		}
		for _, patch := range []struct {
			offset int
			value  uint32
		}{{4, compressedIDs | 1}, {4, compressedIDs | uint32(len(ids)+1)}, {4, compressedIDs | uint32(len(ids)-1)}, {16, 0}, {16, ^uint32(0)}} {
			frame := bytes.Clone(wire.Bytes())
			binary.LittleEndian.PutUint32(frame[patch.offset:], patch.value)
			if _, err := readIDs(bytes.NewReader(frame), buf, responseHeader, nil, len(ids)); !errors.Is(err, ErrExpansion) {
				t.Fatal(patch, err)
			}
		}
		if _, err := readIDs(bytes.NewReader(wire.Bytes()), buf, responseHeader, nil, bulkPage+blockRows); !errors.Is(err, ErrExpansion) {
			t.Fatal(err)
		}
	}
}

func TestScanPageParity(t *testing.T) {
	v, d := mappedGraph(t, 149)
	tcpTraversal(t, d)
	s := &AnalysisScratch{ScanPages: true}
	s.ReservePages()
	if got := s.WorkingBytes(); got != 16*4*(scanPage+blockRows) {
		t.Fatal(got)
	}
	checkAnalysis(t, v, d, s)
	s.ReleasePages()
	s.ScanPages = false
	s.BulkPages = true
	checkAnalysis(t, v, d, s)
}

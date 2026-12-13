package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

// encodeOverflowPageClearFirst is the overflow encoder as it was before it
// wrote each page in one pass: clear the whole page, then write the header and
// the payload. The identity test holds the one-pass encoder to its bytes.
func encodeOverflowPageClearFirst(
	dst []byte, header OverflowPageHeader, piece OverflowPreparedPiece,
) ([]byte, error) {
	stored := piece.Stored()
	payload, err := InitPage(dst, PageHeader{
		StoreID: header.StoreID, Generation: header.Generation, LogicalID: header.LogicalID,
		PageSize: header.PageSize, PayloadLength: uint32(OverflowPagePayloadHeaderSize + len(stored)),
		Kind: PageOverflow,
	})
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(payload[0:4], overflowPageVersion)
	binary.LittleEndian.PutUint32(payload[4:8], piece.Flags())
	encodePageRef(payload[8:8+PageRefSize], header.Next)
	binary.LittleEndian.PutUint64(payload[40:48], header.Total)
	binary.LittleEndian.PutUint64(payload[48:56], header.Offset)
	binary.LittleEndian.PutUint32(payload[56:60], uint32(piece.UncompressedLen()))
	copy(payload[OverflowPagePayloadHeaderSize:], stored)
	page := dst[:int(header.PageSize)]
	if _, err := SealPage(page); err != nil {
		return nil, err
	}
	return page, nil
}

// TestOverflowPageOnePassEncodeIdentity encodes into a buffer full of stale
// bytes and compares every byte with the clear-first encoder, for raw and LZ4
// pieces in every length class: a payload that fills its extent exactly, one
// byte short of it, one byte past one quantum, tiny pieces below the LZ4
// floor, multi-quantum extents, and a 1 MiB extent; each as a final
// piece and as a link with a successor.
func TestOverflowPageOnePassEncodeIdentity(t *testing.T) {
	const quantum = physicalPageQuantum
	const fileEnd = uint64(64 << 20)
	const nextLogicalID = uint64(100)
	full := int(quantum) - PageHeaderSize - PageTrailerSize - OverflowPagePayloadHeaderSize
	// A 1 MiB extent stands for the large pieces; the format allows longer
	// ones, which take the same code path.
	largePiece := 1<<20 - PageHeaderSize - PageTrailerSize - OverflowPagePayloadHeaderSize
	cases := []struct {
		name string
		data []byte
		lz4  bool
	}{
		{"raw_1", makeIncompressibleBlob(1), false},
		{"raw_31_below_lz4_floor", makeIncompressibleBlob(31), false},
		{"raw_full_quantum", makeIncompressibleBlob(full), false},
		{"raw_full_quantum_minus_1", makeIncompressibleBlob(full - 1), false},
		{"raw_full_quantum_plus_1", makeIncompressibleBlob(full + 1), false},
		{"raw_three_quanta_exact", makeIncompressibleBlob(3*int(quantum) - (PageHeaderSize + PageTrailerSize + OverflowPagePayloadHeaderSize)), false},
		{"raw_1MiB_extent_exact", makeIncompressibleBlob(largePiece), false},
		{"lz4_2KB", makeCompressibleLegalDoc(2 << 10), true},
		{"lz4_20KB", makeCompressibleLegalDoc(20 << 10), true},
		{"lz4_1MiB_piece", makeCompressibleLegalDoc(largePiece), true},
	}
	scratch := make([]byte, OverflowCompressBlockBound(largePiece))
	oldBuf := make([]byte, 1<<20)
	newBuf := make([]byte, 1<<20)
	for _, tc := range cases {
		piece, err := PrepareOverflowPiece(scratch, tc.data, quantum)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if piece.Compressed() != tc.lz4 {
			t.Fatalf("%s: compressed=%v, want %v", tc.name, piece.Compressed(), tc.lz4)
		}
		for _, link := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/link=%v", tc.name, link), func(t *testing.T) {
				header := OverflowPageHeader{
					StoreID: testStoreID, Generation: 9, LogicalID: 20,
					PageSize: piece.ExtentSize(), Offset: 4096,
					Total: 4096 + uint64(piece.UncompressedLen()),
				}
				if link {
					header.Total += 1000
					header.Next = PageRef{
						Offset: 1 << 20, LogicalID: 21, Generation: 9,
						Length: quantum, Kind: PageOverflow,
					}
				}
				for i := range oldBuf {
					oldBuf[i] = byte(0xA5 ^ i)
					newBuf[i] = byte(0x5A ^ i)
				}
				want, err := encodeOverflowPageClearFirst(oldBuf, header, piece)
				if err != nil {
					t.Fatal(err)
				}
				got, err := EncodePreparedOverflowPage(newBuf, header, piece, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, want) {
					at := 0
					for at < len(got) && got[at] == want[at] {
						at++
					}
					t.Fatalf("one-pass page differs from the clear-first page at byte %d of %d", at, len(want))
				}
				view, err := OpenOverflowPage(got, fileEnd, nextLogicalID, quantum)
				if err != nil {
					t.Fatal(err)
				}
				if view.Header() != header {
					t.Fatalf("header = %+v, want %+v", view.Header(), header)
				}
			})
		}
	}
}

// BenchmarkOverflowPageEncode compares the one-pass encoder with the
// clear-first encoder on a warm buffer, for an LZ4 piece of a 20 KB value.
func BenchmarkOverflowPageEncode(b *testing.B) {
	const quantum = physicalPageQuantum
	data := makeCompressibleLegalDoc(20 << 10)
	piece, err := PrepareOverflowPiece(make([]byte, OverflowCompressBlockBound(len(data))), data, quantum)
	if err != nil {
		b.Fatal(err)
	}
	header := OverflowPageHeader{
		StoreID: testStoreID, Generation: 9, LogicalID: 20,
		PageSize: piece.ExtentSize(), Total: uint64(len(data)),
	}
	dst := make([]byte, piece.ExtentSize())
	b.Run("one_pass", func(b *testing.B) {
		b.SetBytes(int64(len(dst)))
		for b.Loop() {
			if _, err := EncodePreparedOverflowPage(dst, header, piece, 64<<20, 100, quantum); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("clear_first", func(b *testing.B) {
		b.SetBytes(int64(len(dst)))
		for b.Loop() {
			if _, err := encodeOverflowPageClearFirst(dst, header, piece); err != nil {
				b.Fatal(err)
			}
		}
	})
}

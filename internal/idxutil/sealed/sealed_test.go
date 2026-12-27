package sealed

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestMapStoreIOErr(t *testing.T) {
	magic := errors.New("magic")
	version := errors.New("version")
	checksum := errors.New("checksum")
	corrupt := errors.New("corrupt")
	for _, tc := range []struct{ cause, want error }{
		{storeio.ErrSealedBadMagic, magic},
		{storeio.ErrSealedBadVersion, version},
		{storeio.ErrSealedChecksum, checksum},
		{storeio.ErrSealedCorrupt, corrupt},
		{storeio.ErrMappedFault, corrupt},
		{storeio.ErrSealedMisaligned, corrupt},
	} {
		got := MapStoreIOErr(tc.cause, magic, version, checksum, corrupt)
		if !errors.Is(got, tc.want) || !errors.Is(got, tc.cause) {
			t.Fatalf("%v lost its sentinel or cause", got)
		}
	}
	for _, err := range []error{nil, storeio.ErrTooLarge, storeio.ErrSealedClosed, storeio.ErrOrdinalSpaceMismatch} {
		if got := MapStoreIOErr(err, magic, version, checksum, corrupt); got != err {
			t.Fatalf("got %v, want unchanged %v", got, err)
		}
	}
}

func TestWriteAcrossChunkBoundary(t *testing.T) {
	var got bytes.Buffer
	words := make([]uint64, 8193)
	floats := make([]float32, 16385)
	words[0], words[8191], words[8192] = 123, math.MaxUint64, 1<<62
	floats[0], floats[16383], floats[16384] = -1, 123, math.Float32frombits(0x7fc00042)
	if err := WriteUint64SliceLE(&got, words); err != nil {
		t.Fatal(err)
	}
	if err := WriteFloat32SliceLE(&got, floats); err != nil {
		t.Fatal(err)
	}
	if got.Len() != 8*len(words)+4*len(floats) {
		t.Fatalf("wrote %d bytes", got.Len())
	}
	for i, w := range words {
		if v := binary.LittleEndian.Uint64(got.Next(8)); v != w {
			t.Fatalf("word %d = %d, want %d", i, v, w)
		}
	}
	for i, f := range floats {
		if v := binary.LittleEndian.Uint32(got.Next(4)); v != math.Float32bits(f) {
			t.Fatalf("float %d = %#x, want %#x", i, v, math.Float32bits(f))
		}
	}
}

package durable

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

func TestTinOrdinalRemapBoundsCheck(t *testing.T) {
	remap := []uint64{10, 20}
	remapID, remapErr := tinOrdinalRemap(remap)

	if got := remapID(0); got != 10 {
		t.Fatalf("remapID(0) = %d, want 10", got)
	}
	if got := remapID(1); got != 20 {
		t.Fatalf("remapID(1) = %d, want 20", got)
	}
	if err := remapErr(); err != nil {
		t.Fatalf("unexpected remap error for in-bounds IDs: %v", err)
	}

	// Out-of-bounds DocID must not panic and must latch a corruption error.
	_ = remapID(2)
	err := remapErr()
	if err == nil || !strings.Contains(err.Error(), "out of ordinal remap bounds") {
		t.Fatalf("out-of-bounds remapErr = %v, want bounds corruption error", err)
	}

	// Verify WriteLayeredStream with a corrupt/out-of-bounds DocID in base fails cleanly instead of panicking.
	ix := tin.NewIndex()
	ix.Add(5, "hello world")
	var sealed bytes.Buffer
	if _, err := tin.WriteSealedStream(ix, &sealed); err != nil {
		t.Fatalf("WriteSealedStream: %v", err)
	}
	sr, err := tin.OpenSealedAt(bytes.NewReader(sealed.Bytes()), int64(sealed.Len()))
	if err != nil {
		t.Fatalf("OpenSealedAt: %v", err)
	}
	layered := tin.NewLayered(sr)
	streamRemap, streamRemapErr := tinOrdinalRemap([]uint64{0, 1}) // only 2 ordinals, but sealed stream has DocID 5
	_, streamErr := tin.WriteLayeredStream(layered, streamRemap, io.Discard)
	if rerr := streamRemapErr(); rerr != nil {
		streamErr = rerr
	}
	if streamErr == nil || !strings.Contains(streamErr.Error(), "out of ordinal remap bounds") {
		t.Fatalf("WriteLayeredStream with out-of-bounds DocID err = %v, want bounds corruption error", streamErr)
	}
}

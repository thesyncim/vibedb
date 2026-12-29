package graphprobe

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestGraphProbePage(t *testing.T) {
	var buf [replication.MaxMutationKeyBytes + 8]byte
	ids := binary.LittleEndian.AppendUint32(buf[:0], 42)
	key := bytes.Repeat([]byte{0xfc}, replication.MaxMutationKeyBytes)
	for _, want := range []Page{{}, {IDs: ids}, {IDs: ids, Next: key, Skip: graphwalk.Batch - 1}} {
		got, err := DecodePage(want.Finish())
		if err != nil || !bytes.Equal(got.IDs, want.IDs) || !bytes.Equal(got.Next, want.Next) || got.Skip != want.Skip {
			t.Fatalf("got %+v, %v, want %+v", got, err, want)
		}
	}
	for i, data := range [][]byte{
		nil, {0, 0, 0}, {1, 0, 0, 0},
		Page{IDs: []byte{1}}.Finish(),
		Page{Next: key}.Finish(),
		Page{IDs: ids[:4:4], Skip: 1}.Finish(),
		Page{IDs: ids[:4:4], Next: key, Skip: graphwalk.Batch}.Finish(),
		Page{IDs: ids[:4:4], Next: append(key, 1)}.Finish(),
	} {
		if _, err := DecodePage(data); err != ErrPage {
			t.Fatalf("malformed page %d returned %v", i, err)
		}
	}
}

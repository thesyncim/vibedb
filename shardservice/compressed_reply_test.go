package shardservice

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	mathrand "math/rand"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
)

// compressedReply is a reply read from stored columns that take every layout
// with a decoder of its own: symbols, numbers in text, times, lines, skewed
// integers. It also returns where the reply's only batch starts.
func compressedReply(t testing.TB) (frame []byte, batch int) {
	t.Helper()
	const rows = 1200
	words := strings.Fields("parcel left at the front desk signed by porter returned to sender after two attempts")
	table := insertWireShape(t, colwiretest.Shape{Name: "reply", Cols: 5, Gen: func(rng *mathrand.Rand, i int) []string {
		var note []byte
		for range 8 {
			note = append(append(note, words[rng.Intn(len(words))]...), ' ')
		}
		return []string{
			fmt.Sprint(i), fmt.Sprintf(`"user%d@example.com"`, i*i),
			fmt.Sprintf(`"2024-02-%02dT%02d:%02d:%02dZ"`, 1+i/60, i/60%24, i%60, i*7%60),
			fmt.Sprint(1<<(i%17) + i%5), fmt.Sprintf("%q", note),
		}
	}}, rows)
	statement, err := query.PrepareStatement(`SELECT c0, c1, c2, c3, c4 FROM docs`)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]Column, 5)
	for i, name := range statement.Columns() {
		names[i].Name = name
	}
	if frame, err = beginCursorFrame(names); err != nil {
		t.Fatal(err)
	}
	var exec query.Exec
	defer exec.Release()
	w := beginResultRows(frame, len(names), maxFrameBody)
	served, err := statement.StreamColumns(&exec, query.FromFile(wireSnapshot(t, table)), nil, w)
	if err != nil || !served || exec.Stats.ProjectedRows != rows {
		t.Fatalf("served %v, %d rows as columns: %v", served, exec.Stats.ProjectedRows, err)
	}
	if frame, err = finishCursorFrame(w.finish(), hlc.Timestamp{}, 0); err != nil {
		t.Fatal(err)
	}
	if len(frame) > rows*30 {
		t.Fatalf("the reply takes %d bytes; its text is not compressed", len(frame))
	}
	for at := 0; at+8 < len(frame); at++ {
		size := int(binary.LittleEndian.Uint32(frame[at:]))
		if size > len(frame)/2 && size <= len(frame)-at-8 && batchSum(frame, at) == binary.LittleEndian.Uint32(frame[at+4:]) {
			return frame, at
		}
	}
	t.Fatal("no batch in the reply")
	return nil, 0
}

func batchSum(frame []byte, at int) uint32 {
	size := int(binary.LittleEndian.Uint32(frame[at:]))
	return crc32.Checksum(frame[at+8:at+8+size], crc32.MakeTable(crc32.Castagnoli))
}

// readReply decodes frame as the gateway does, with and without a workspace,
// and reads every cell. A reply is refused or whole.
func readReply(t testing.TB, frame []byte) (accepted bool) {
	t.Helper()
	var text []byte
	var ws ResponseDecodeWorkspace
	for i, workspace := range []*ResponseDecodeWorkspace{nil, &ws} {
		response, err := DecodeReplicatedSQLResponseInto(frame, workspace)
		if i == 1 && accepted != (err == nil) {
			t.Fatalf("the two decoders disagree: %v", err)
		}
		if err != nil {
			continue
		}
		accepted = true
		for c := range response.Rows.Columns() {
			for _, cell := range response.Rows.Column(c) {
				text = cell.AppendJSON(text[:0])
			}
		}
	}
	return accepted
}

// A damaged compressed reply is an error at the gateway, never a panic, even
// when its checksum is right.
func TestDamagedCompressedReply(t *testing.T) {
	frame, at := compressedReply(t)
	if !readReply(t, frame) {
		t.Fatal("the undamaged reply is refused")
	}
	rng := rand.New(rand.NewPCG(3, 1))
	refused := 0
	const trials = 4000
	for range trials {
		bad := bytes.Clone(frame)
		for range 1 + rng.IntN(3) {
			bad[at+8+rng.IntN(int(binary.LittleEndian.Uint32(frame[at:])))] ^= byte(1 + rng.IntN(255))
		}
		if readReply(t, bad) {
			t.Fatal("a reply with a wrong checksum is accepted")
		}
		binary.LittleEndian.PutUint32(bad[at+4:], batchSum(bad, at))
		if !readReply(t, bad) {
			refused++
		}
	}
	t.Logf("%d of %d damaged replies with a right checksum refused", refused, trials)
	if refused == 0 {
		t.Error("no damage was noticed")
	}
}

func FuzzCompressedReply(f *testing.F) {
	frame, at := compressedReply(f)
	size := int(binary.LittleEndian.Uint32(frame[at:]))
	f.Add(uint32(0), []byte{0})
	f.Add(uint32(size/2), []byte{255, 1, 7})
	f.Add(uint32(size-1), []byte{128})
	f.Fuzz(func(t *testing.T, where uint32, patch []byte) {
		bad := bytes.Clone(frame)
		body := bad[at+8 : at+8+size]
		for i, b := range patch {
			body[(int(where)+i)%size] ^= b
		}
		binary.LittleEndian.PutUint32(bad[at+4:], batchSum(bad, at))
		readReply(t, bad)
	})
}

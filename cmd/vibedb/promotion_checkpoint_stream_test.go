//go:build !norepl

package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/snapshot"
)

func checkpointFrame(end uint64, digest byte) []byte {
	var frame [44]byte
	binary.BigEndian.PutUint32(frame[:4], voterCheckpoint)
	binary.BigEndian.PutUint64(frame[4:12], end)
	frame[12] = digest
	return frame[:]
}

func TestVoterCheckpointStream(t *testing.T) {
	seed := snapshot.Position{Base: strings.Repeat("a", 64), End: 4, Digest: [32]byte{1}}
	next := snapshot.Position{Base: seed.Base, End: 12, Digest: [32]byte{2}}
	job := dbimage.Job{Phase: "prepared", Online: seed.String(), RaftTail: true}
	first := checkpointFrame(12, 2)
	second := checkpointFrame(20, 3)
	for i := 0; i < len(second); i++ {
		j := job
		_, e := readVoterStream(bytes.NewReader(append(first, second[:i]...)), "", &j)
		if !errors.Is(e, io.EOF) && !errors.Is(e, io.ErrUnexpectedEOF) || j.CaughtUp != next.String() {
			t.Fatal(i, e, j.CaughtUp)
		}
	}
	for _, bad := range [][]byte{checkpointFrame(12, 3), checkpointFrame(8, 1), checkpointFrame(1<<63, 2)} {
		j := job
		_, e := readVoterStream(bytes.NewReader(append(first, bad...)), "", &j)
		if e == nil || errors.Is(e, io.EOF) || errors.Is(e, io.ErrUnexpectedEOF) {
			t.Fatal("accepted invalid checkpoint", e)
		}
	}
	if _, e := readVoterJob(bytes.NewReader(first), ""); e == nil {
		t.Fatal("accepted checkpoint before preflight")
	}
}

func BenchmarkVoterCheckpoints(b *testing.B) {
	job := dbimage.Job{Online: strings.Repeat("a", 64), Phase: "prepared", RaftTail: true}
	var frames []byte
	for i := 1; i <= 1024; i++ {
		frames = append(frames, checkpointFrame(uint64(i), 1)...)
	}
	var r bytes.Reader
	b.ReportAllocs()
	b.SetBytes(int64(len(frames)))
	for b.Loop() {
		j := job
		r.Reset(frames)
		if _, e := readVoterStream(&r, "", &j); e != io.EOF || j.CaughtUp == "" {
			b.Fatal(e)
		}
	}
}

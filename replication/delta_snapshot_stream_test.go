package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"testing"
)

func makeTestLeaves(count, leafSize int, seed uint64) [][]byte {
	leaves := make([][]byte, count)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	for i := range count {
		b := make([]byte, leafSize)
		binary.LittleEndian.PutUint64(b[0:8], uint64(i))
		for j := 8; j+8 <= leafSize; j += 8 {
			binary.LittleEndian.PutUint64(b[j:j+8], rng.Uint64())
		}
		leaves[i] = b
	}
	return leaves
}

func cloneLeaves(src [][]byte) [][]byte {
	out := make([][]byte, len(src))
	for i := range src {
		cp := make([]byte, len(src[i]))
		copy(cp, src[i])
		out[i] = cp
	}
	return out
}

func mutatePercent(leaves [][]byte, pct int, rng *rand.Rand) int {
	n := len(leaves)
	dirty := max(1, (n*pct)/100)
	chosen := make(map[int]struct{}, dirty)
	for len(chosen) < dirty {
		idx := rng.IntN(n)
		if _, ok := chosen[idx]; ok {
			continue
		}
		chosen[idx] = struct{}{}
		leaves[idx][len(leaves[idx])-1] ^= 0xa5
	}
	return dirty
}

func streamSync(t testing.TB, snapID uint64, leader, follower *VDSLeafStore) (VDSDiffStats, int64) {
	t.Helper()
	var sc VDSDiffScratch
	ops, stats := leader.Tree.DiffInto(follower.Tree, nil, &sc)

	recv := NewVDSStreamReceiver(snapID)
	var wireBuf []byte
	var wireBytes int64
	var seq uint64
	for _, op := range ops {
		var frame VDSFrame
		if op.Kind == VDSOpReplace {
			frame = VDSFrame{
				Kind:        VDSFrameReplace,
				SnapshotID:  snapID,
				SeqNo:       seq,
				LeafIndex:   op.LeafIndex,
				Fingerprint: op.Fingerprint,
				Payload:     leader.Leaves[op.LeafIndex],
			}
		} else {
			frame = VDSFrame{
				Kind:       VDSFrameDelete,
				SnapshotID: snapID,
				SeqNo:      seq,
				LeafIndex:  op.LeafIndex,
			}
		}
		var err error
		wireBuf, err = EncodeVDSFrameInto(wireBuf[:0], frame)
		if err != nil {
			t.Fatalf("encode seq %d: %v", seq, err)
		}
		wireBytes += int64(len(wireBuf))
		dec, consumed, err := DecodeVDSFrame(wireBuf)
		if err != nil || consumed != len(wireBuf) {
			t.Fatalf("decode seq %d: consumed=%d len=%d err=%v", seq, consumed, len(wireBuf), err)
		}
		if err := recv.ApplyFrame(dec, follower); err != nil {
			t.Fatalf("apply seq %d: %v", seq, err)
		}
		seq++
	}
	commit := VDSFrame{
		Kind:        VDSFrameCommit,
		SnapshotID:  snapID,
		SeqNo:       seq,
		Fingerprint: leader.Tree.Root(),
	}
	var err error
	wireBuf, err = EncodeVDSFrameInto(wireBuf[:0], commit)
	if err != nil {
		t.Fatalf("encode commit: %v", err)
	}
	wireBytes += int64(len(wireBuf))
	dec, _, err := DecodeVDSFrame(wireBuf)
	if err != nil {
		t.Fatalf("decode commit: %v", err)
	}
	if err := recv.ApplyFrame(dec, follower); err != nil {
		t.Fatalf("apply commit: %v", err)
	}
	if !recv.Committed {
		t.Fatalf("receiver not committed")
	}
	return stats, wireBytes
}

func TestVDSMerkleDiffAndFullParity(t *testing.T) {
	const numLeaves = 2048
	const leafSize = 256
	base := makeTestLeaves(numLeaves, leafSize, 42)

	// 0% dirty -> 0 leaves sent, exact root match.
	leader0 := NewVDSLeafStore(base)
	follower0 := NewVDSLeafStore(base)
	stats0, _ := streamSync(t, 1, leader0, follower0)
	if stats0.LeavesDirty != 0 || stats0.LeavesUnchanged != numLeaves {
		t.Fatalf("0%% dirty unexpected stats: %+v", stats0)
	}

	// 1%, 5%, 20% dirty plus append & tail deletion tests.
	for _, pct := range []int{1, 5, 20} {
		rng := rand.New(rand.NewPCG(uint64(pct), 99))
		leaderData := cloneLeaves(base)
		dirty := mutatePercent(leaderData, pct, rng)
		leader := NewVDSLeafStore(leaderData)
		follower := NewVDSLeafStore(base)

		stats, wireBytes := streamSync(t, uint64(10+pct), leader, follower)
		if stats.LeavesDirty != dirty {
			t.Fatalf("%d%% dirty: got=%d want=%d", pct, stats.LeavesDirty, dirty)
		}
		if leader.Tree.Root() != follower.Tree.Root() {
			t.Fatalf("%d%% dirty root mismatch", pct)
		}
		fullBytes := leader.TotalPayloadBytes()
		if pct <= 5 && wireBytes >= fullBytes/4 {
			t.Fatalf("%d%% dirty expected strong delta savings: wire=%d full=%d", pct, wireBytes, fullBytes)
		}
		for i := range leader.Leaves {
			if !bytes.Equal(leader.Leaves[i], follower.Leaves[i]) {
				t.Fatalf("%d%% dirty leaf %d mismatch", pct, i)
			}
		}
	}

	// Test tail addition (leader grew beyond follower).
	leaderGrown := NewVDSLeafStore(append(cloneLeaves(base), make([]byte, leafSize), make([]byte, leafSize)))
	followerShort := NewVDSLeafStore(base)
	streamSync(t, 200, leaderGrown, followerShort)
	if leaderGrown.Tree.Root() != followerShort.Tree.Root() || len(followerShort.Leaves) != len(leaderGrown.Leaves) {
		t.Fatalf("append parity mismatch: leader=%d follower=%d", len(leaderGrown.Leaves), len(followerShort.Leaves))
	}

	// Test tail deletion (leader shrank below follower).
	leaderShrunk := NewVDSLeafStore(base[:numLeaves-5])
	followerLong := NewVDSLeafStore(base)
	streamSync(t, 201, leaderShrunk, followerLong)
	if leaderShrunk.Tree.Root() != followerLong.Tree.Root() || followerLong.Tree.LeafCount() != leaderShrunk.Tree.LeafCount() {
		t.Fatalf("delete parity mismatch: leader=%d follower=%d", leaderShrunk.Tree.LeafCount(), followerLong.Tree.LeafCount())
	}
}

func TestVDSResumableStreamMidDrop(t *testing.T) {
	base := makeTestLeaves(512, 128, 7)
	leaderData := cloneLeaves(base)
	rng := rand.New(rand.NewPCG(11, 12))
	mutatePercent(leaderData, 10, rng)

	leader := NewVDSLeafStore(leaderData)
	follower := NewVDSLeafStore(base)
	ops, _ := leader.Tree.DiffInto(follower.Tree, nil, nil)

	const snapID = 777
	var frames [][]byte
	for seq, op := range ops {
		raw, err := EncodeVDSFrameInto(nil, VDSFrame{
			Kind:        VDSFrameReplace,
			SnapshotID:  snapID,
			SeqNo:       uint64(seq),
			LeafIndex:   op.LeafIndex,
			Fingerprint: op.Fingerprint,
			Payload:     leader.Leaves[op.LeafIndex],
		})
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, raw)
	}
	commitRaw, err := EncodeVDSFrameInto(nil, VDSFrame{
		Kind:        VDSFrameCommit,
		SnapshotID:  snapID,
		SeqNo:       uint64(len(ops)),
		Fingerprint: leader.Tree.Root(),
	})
	if err != nil {
		t.Fatal(err)
	}
	frames = append(frames, commitRaw)

	recv := NewVDSStreamReceiver(snapID)
	half := len(frames) / 2
	for i := range half {
		f, _, err := DecodeVDSFrame(frames[i])
		if err != nil {
			t.Fatal(err)
		}
		if err := recv.ApplyFrame(f, follower); err != nil {
			t.Fatal(err)
		}
	}
	resumeAt := recv.ResumeFromSeq()
	if int(resumeAt) != half {
		t.Fatalf("resumeAt=%d want=%d", resumeAt, half)
	}
	// Replay overlapping frames (3 before resume point) + tail to verify idempotency.
	startIdx := max(0, int(resumeAt)-3)
	for i := startIdx; i < len(frames); i++ {
		f, _, err := DecodeVDSFrame(frames[i])
		if err != nil {
			t.Fatal(err)
		}
		if err := recv.ApplyFrame(f, follower); err != nil {
			t.Fatalf("replay i=%d: %v", i, err)
		}
	}
	if !recv.Committed || recv.SkippedFrames != uint64(int(resumeAt)-startIdx) {
		t.Fatalf("unexpected receiver state: %+v", recv)
	}
	if follower.Tree.Root() != leader.Tree.Root() {
		t.Fatalf("post-resume root mismatch")
	}
}

func TestVDSFailClosedCorruption(t *testing.T) {
	payload := []byte("generic-relational-leaf-payload-0123456789")
	fp := ComputeFingerprint(payload)
	wire, err := EncodeVDSFrameInto(nil, VDSFrame{
		Kind:        VDSFrameReplace,
		SnapshotID:  1,
		SeqNo:       0,
		LeafIndex:   3,
		Fingerprint: fp,
		Payload:     payload,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Truncated header / payload / CRC.
	for _, n := range []int{0, 10, vdsMinFrame - 1, len(wire) - 1} {
		if _, _, err := DecodeVDSFrame(wire[:n]); !errors.Is(err, ErrVDSTruncated) {
			t.Fatalf("truncate(%d) err=%v want ErrVDSTruncated", n, err)
		}
	}
	// 2. Single bit-flip in header, payload, and CRC.
	for _, pos := range []int{0, 4, 5, 6, 12, vdsHeaderSize + 2, len(wire) - 1} {
		bad := append([]byte(nil), wire...)
		bad[pos] ^= 0x01
		if _, _, err := DecodeVDSFrame(bad); !errors.Is(err, ErrVDSCorrupt) {
			t.Fatalf("bitflip(%d) err=%v want ErrVDSCorrupt", pos, err)
		}
	}
	// 3. Oversized payload length (32-bit safe overflow guard).
	badLen := append([]byte(nil), wire...)
	binary.LittleEndian.PutUint32(badLen[28:32], VDSMaxLeafBytes+1)
	if _, _, err := DecodeVDSFrame(badLen); !errors.Is(err, ErrVDSCorrupt) {
		t.Fatalf("oversized len err=%v want ErrVDSCorrupt", err)
	}
	// 4. Valid CRC but wrong fingerprint.
	badFP, err := EncodeVDSFrameInto(nil, VDSFrame{
		Kind:        VDSFrameReplace,
		SnapshotID:  1,
		SeqNo:       0,
		LeafIndex:   3,
		Fingerprint: VDSFingerprint{fp[0] ^ 1, fp[1]},
		Payload:     payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeVDSFrame(badFP); !errors.Is(err, ErrVDSFingerprintMismatch) {
		t.Fatalf("bad fp err=%v want ErrVDSFingerprintMismatch", err)
	}
	// 5. Commit root mismatch and out-of-order seq.
	store := NewVDSLeafStore([][]byte{payload})
	recv := NewVDSStreamReceiver(1)
	if err := recv.ApplyFrame(VDSFrame{Kind: VDSFrameCommit, SnapshotID: 1, SeqNo: 2}, store); !errors.Is(err, ErrVDSOutOfOrder) {
		t.Fatalf("ooo err=%v want ErrVDSOutOfOrder", err)
	}
	if err := recv.ApplyFrame(VDSFrame{Kind: VDSFrameCommit, SnapshotID: 1, SeqNo: 0, Fingerprint: VDSFingerprint{9, 9}}, store); !errors.Is(err, ErrVDSRootMismatch) {
		t.Fatalf("root mismatch err=%v want ErrVDSRootMismatch", err)
	}
}

func TestVDSZeroAllocsWarm(t *testing.T) {
	base := makeTestLeaves(1024, 256, 3)
	leaderData := cloneLeaves(base)
	leaderData[17][0] ^= 0xff
	leader := NewVDSLeafStore(leaderData)
	follower := NewVDSLeafStore(base)

	var sc VDSDiffScratch
	ops := make([]VDSDeltaOp, 0, 16)
	wire := make([]byte, 0, 512)
	fp := leader.Tree.LeafFingerprint(17)
	frame := VDSFrame{
		Kind:        VDSFrameReplace,
		SnapshotID:  5,
		SeqNo:       0,
		LeafIndex:   17,
		Fingerprint: fp,
		Payload:     leader.Leaves[17],
	}

	// Warm once.
	ops, _ = leader.Tree.DiffInto(follower.Tree, ops[:0], &sc)
	var err error
	wire, err = EncodeVDSFrameInto(wire[:0], frame)
	if err != nil {
		t.Fatal(err)
	}
	dec, _, err := DecodeVDSFrame(wire)
	if err != nil {
		t.Fatal(err)
	}
	recv := NewVDSStreamReceiver(5)
	if err := recv.ApplyFrame(dec, follower); err != nil {
		t.Fatal(err)
	}

	// Restore follower leaf 17 so diff always finds 1 dirty leaf.
	allocs := testing.AllocsPerRun(50, func() {
		_ = ComputeFingerprint(leader.Leaves[17])
		ops, _ = leader.Tree.DiffInto(follower.Tree, ops[:0], &sc)
		wire, err = EncodeVDSFrameInto(wire[:0], frame)
		if err != nil {
			t.Fatal(err)
		}
		dec, _, err = DecodeVDSFrame(wire)
		if err != nil {
			t.Fatal(err)
		}
		follower.SetLeaf(17, dec.Payload, dec.Fingerprint)
	})
	if allocs != 0 {
		t.Fatalf("VDS1 warm allocs=%.2f, want 0", allocs)
	}
}

// ============================================================================
// Benchmarks (10,000 leaves x 4 KiB = 40 MiB dataset)
// ============================================================================

func BenchmarkVDSMerkleDeltaSnapshot_10kLeaves(b *testing.B) {
	const numLeaves = 10000
	const leafSize = 4096
	base := makeTestLeaves(numLeaves, leafSize, 2026)

	for _, tc := range []struct {
		name string
		pct  int
	}{
		{"dirty_1pct", 1},
		{"dirty_5pct", 5},
		{"dirty_20pct", 20},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rng := rand.New(rand.NewPCG(uint64(tc.pct), 555))
			leaderData := cloneLeaves(base)
			mutatePercent(leaderData, tc.pct, rng)
			leader := NewVDSLeafStore(leaderData)
			follower := NewVDSLeafStore(base)
			var sc VDSDiffScratch
			ops := make([]VDSDeltaOp, 0, numLeaves)
			wire := make([]byte, 0, leafSize+128)
			fullBytes := float64(leader.TotalPayloadBytes())

			// Precompute dirty frames once so we measure steady-state diff+encode+decode+apply.
			ops, stats := leader.Tree.DiffInto(follower.Tree, ops[:0], &sc)
			var wireBytes int64
			for _, op := range ops {
				var err error
				wire, err = EncodeVDSFrameInto(wire[:0], VDSFrame{
					Kind:        VDSFrameReplace,
					SnapshotID:  1,
					LeafIndex:   op.LeafIndex,
					Fingerprint: op.Fingerprint,
					Payload:     leader.Leaves[op.LeafIndex],
				})
				if err != nil {
					b.Fatal(err)
				}
				wireBytes += int64(len(wire))
			}

			savedPct := (1.0 - float64(wireBytes)/fullBytes) * 100.0
			skipPct := float64(stats.LeavesUnchanged) / float64(numLeaves) * 100.0

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				// Diff leader vs unmodified baseFollower (always finds all dirty leaves).
				ops, _ = leader.Tree.DiffInto(follower.Tree, ops[:0], &sc)
				for _, op := range ops {
					var err error
					wire, err = EncodeVDSFrameInto(wire[:0], VDSFrame{
						Kind:        VDSFrameReplace,
						SnapshotID:  1,
						LeafIndex:   op.LeafIndex,
						Fingerprint: op.Fingerprint,
						Payload:     leader.Leaves[op.LeafIndex],
					})
					if err != nil {
						b.Fatal(err)
					}
					dec, _, err := DecodeVDSFrame(wire)
					if err != nil {
						b.Fatal(err)
					}
					// Apply payload bytes into follower slot without mutating the
					// benchmark baseline tree used for the next diff iteration.
					copy(follower.Leaves[dec.LeafIndex], dec.Payload)
				}
			}
			b.ReportMetric(savedPct, "bytes_saved%")
			b.ReportMetric(skipPct, "skipped_leaves%")
			b.ReportMetric(float64(wireBytes)/(1024*1024)/b.Elapsed().Seconds()*float64(b.N), "delta_MB/s")
		})
	}
}

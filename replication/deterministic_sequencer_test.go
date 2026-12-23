package replication

import (
	"encoding/binary"
	"errors"
	"sync"
	"testing"
)

func TestDetBatchVDSQCodecAndFailClosed(t *testing.T) {
	seq := NewDetSequencer(16, 32)
	if _, _, err := seq.Submit(DetTxTransfer, 0, []DetOp{
		{Shard: 0, Kind: DetOpSub, Key: 1, Val: 50},
		{Shard: 1, Kind: DetOpAdd, Key: 2, Val: 50},
	}); err != nil {
		t.Fatalf("submit1: %v", err)
	}
	if _, _, err := seq.Submit(DetTxConditionalPut, 100, []DetOp{
		{Shard: 2, Kind: DetOpWrite, Key: 3, Val: 200},
	}); err != nil {
		t.Fatalf("submit2: %v", err)
	}

	var batch DetBatch
	epoch, n := seq.SealBatchInto(&batch)
	if epoch != 1 || n != 2 {
		t.Fatalf("SealBatchInto = (%d,%d), want (1,2)", epoch, n)
	}

	var wire []byte
	var err error
	wire, err = EncodeDetBatchInto(wire[:0], &batch)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var decoded DetBatch
	if err := DecodeDetBatchInto(&decoded, wire); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Epoch != batch.Epoch || len(decoded.Txs) != 2 || len(decoded.Ops) != 3 {
		t.Fatalf("decoded mismatch: %+v", decoded)
	}

	// Fail-closed validation checks.
	if err := DecodeDetBatchInto(&decoded, wire[:10]); !errors.Is(err, ErrDetTruncated) {
		t.Fatalf("truncated header err=%v, want ErrDetTruncated", err)
	}
	if err := DecodeDetBatchInto(&decoded, wire[:len(wire)-1]); !errors.Is(err, ErrDetTruncated) {
		t.Fatalf("truncated crc err=%v, want ErrDetTruncated", err)
	}
	withExtra := append(append([]byte(nil), wire...), 0x42)
	if err := DecodeDetBatchInto(&decoded, withExtra); !errors.Is(err, ErrDetTrailingBytes) {
		t.Fatalf("trailing byte err=%v, want ErrDetTrailingBytes", err)
	}
	badMagic := append([]byte(nil), wire...)
	badMagic[0] = 'X'
	if err := DecodeDetBatchInto(&decoded, badMagic); !errors.Is(err, ErrDetBadMagic) {
		t.Fatalf("bad magic err=%v, want ErrDetBadMagic", err)
	}
	badFlags := append([]byte(nil), wire...)
	binary.LittleEndian.PutUint32(badFlags[20:24], 1)
	if err := DecodeDetBatchInto(&decoded, badFlags); !errors.Is(err, ErrDetBadFlags) {
		t.Fatalf("bad flags err=%v, want ErrDetBadFlags", err)
	}
	flipped := append([]byte(nil), wire...)
	flipped[detHeaderSize+10] ^= 0x01
	if err := DecodeDetBatchInto(&decoded, flipped); !errors.Is(err, ErrDetBadCRC) {
		t.Fatalf("crc flip err=%v, want ErrDetBadCRC", err)
	}
	// Non-zero op padding with recomputed CRC must fail closed.
	badPad := append([]byte(nil), wire...)
	badPad[detHeaderSize+detTxHdrSize+5] = 1
	if err := DecodeDetBatchInto(&decoded, badPad); err == nil {
		t.Fatal("expected error for corrupted padding")
	}
}

func TestDetSequencerDeterministicReplicaParity(t *testing.T) {
	const numShards = 4
	initReplica := func() *DetShardCluster {
		r := NewDetShardCluster(numShards, 64)
		for s := range uint32(numShards) {
			_ = r.Seed(s, uint64(s)*100+1, 100)
			_ = r.Seed(s, uint64(s)*100+2, 50)
		}
		return r
	}

	replicas := []*DetShardCluster{initReplica(), initReplica(), initReplica()}
	seq := NewDetSequencer(16, 32)
	_, _, _ = seq.Submit(DetTxTransfer, 0, []DetOp{
		{Shard: 0, Kind: DetOpSub, Key: 1, Val: 70},
		{Shard: 1, Kind: DetOpAdd, Key: 101, Val: 70},
	})
	// Second transfer attempts to overdraw shard 0 key 1 (30 left < 60).
	_, _, _ = seq.Submit(DetTxTransfer, 0, []DetOp{
		{Shard: 0, Kind: DetOpSub, Key: 1, Val: 60},
		{Shard: 2, Kind: DetOpAdd, Key: 201, Val: 60},
	})
	// Conditional put succeeds (shard 3 key 302 == 50).
	_, _, _ = seq.Submit(DetTxConditionalPut, 50, []DetOp{
		{Shard: 3, Kind: DetOpWrite, Key: 302, Val: 999},
	})
	// Conditional put aborts (shard 3 key 302 is now 999 != 50).
	_, _, _ = seq.Submit(DetTxConditionalPut, 50, []DetOp{
		{Shard: 3, Kind: DetOpWrite, Key: 302, Val: 1234},
	})
	// Missing source key aborts deterministically.
	_, _, _ = seq.Submit(DetTxTransfer, 0, []DetOp{
		{Shard: 1, Kind: DetOpSub, Key: 99999, Val: 1},
		{Shard: 2, Kind: DetOpAdd, Key: 201, Val: 1},
	})

	var batch DetBatch
	seq.SealBatchInto(&batch)
	wire, err := EncodeDetBatchInto(nil, &batch)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	var results [3]DetExecResult
	var digests [3]uint32
	for i := range replicas {
		var rx DetBatch
		if err := DecodeDetBatchInto(&rx, wire); err != nil {
			t.Fatalf("replica %d decode: %v", i, err)
		}
		if err := replicas[i].ExecuteBatchInto(&results[i], &rx); err != nil {
			t.Fatalf("replica %d exec: %v", i, err)
		}
		if results[i].RoundTrips != 1 {
			t.Fatalf("expected 1 round-trip, got %d", results[i].RoundTrips)
		}
		digests[i] = replicas[i].StateDigest()
	}

	want := []DetTxOutcome{
		DetOutcomeCommit,
		DetOutcomeAbortInsufficient,
		DetOutcomeCommit,
		DetOutcomeAbortPrecondition,
		DetOutcomeAbortMissing,
	}
	for i := range replicas {
		if len(results[i].Outcomes) != len(want) {
			t.Fatalf("replica %d outcome len=%d, want %d", i, len(results[i].Outcomes), len(want))
		}
		for j := range want {
			if results[i].Outcomes[j] != want[j] {
				t.Fatalf("replica %d tx %d outcome=%d, want %d", i, j, results[i].Outcomes[j], want[j])
			}
		}
		if digests[i] != digests[0] {
			t.Fatalf("replica %d digest=%x != replica 0 digest=%x", i, digests[i], digests[0])
		}
	}
}

func TestDetSequencerCrossShardConservationAndRace(t *testing.T) {
	const numShards = 8
	const initBal = uint64(1000)
	cluster := NewDetShardCluster(numShards, 64)
	for s := range uint32(numShards) {
		if err := cluster.Seed(s, uint64(s), initBal); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	seq := NewDetSequencer(512, 1024)
	var wg sync.WaitGroup
	for w := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ops := make([]DetOp, 2)
			for i := range 50 {
				src := uint32((id + i) % numShards)
				dst := uint32((id + i + 1) % numShards)
				if src == dst {
					dst = (dst + 1) % numShards
				}
				// Opposing cross-shard transfers cannot deadlock under deterministic sequencing.
				ops[0] = DetOp{Shard: src, Kind: DetOpSub, Key: uint64(src), Val: 5}
				ops[1] = DetOp{Shard: dst, Kind: DetOpAdd, Key: uint64(dst), Val: 5}
				if _, _, err := seq.Submit(DetTxTransfer, 0, ops); err != nil {
					t.Errorf("submit: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	var batch DetBatch
	_, n := seq.SealBatchInto(&batch)
	if n != 16*50 {
		t.Fatalf("expected 800 sequenced txs, got %d", n)
	}
	var res DetExecResult
	if err := cluster.ExecuteBatchInto(&res, &batch); err != nil {
		t.Fatalf("exec: %v", err)
	}
	var sum uint64
	for s := range uint32(numShards) {
		v, ok := cluster.Get(s, uint64(s))
		if !ok {
			t.Fatalf("missing shard %d key", s)
		}
		sum += v
	}
	if sum != numShards*initBal {
		t.Fatalf("conservation violated: got %d, want %d", sum, numShards*initBal)
	}
}

func TestDetSequencerZeroAllocsWarm(t *testing.T) {
	seq := NewDetSequencer(16, 32)
	cluster := NewDetShardCluster(4, 64)
	_ = cluster.Seed(0, 1, 1_000_000)
	_ = cluster.Seed(1, 2, 1_000_000)

	ops := []DetOp{
		{Shard: 0, Kind: DetOpSub, Key: 1, Val: 1},
		{Shard: 1, Kind: DetOpAdd, Key: 2, Val: 1},
	}
	var batch, decoded DetBatch
	var res DetExecResult
	wire := make([]byte, 0, 1024)

	// Warm up capacities.
	_, _, _ = seq.Submit(DetTxTransfer, 0, ops)
	seq.SealBatchInto(&batch)
	wire, _ = EncodeDetBatchInto(wire[:0], &batch)
	_ = DecodeDetBatchInto(&decoded, wire)
	_ = cluster.ExecuteBatchInto(&res, &decoded)

	if a := testing.AllocsPerRun(500, func() {
		if _, _, err := seq.Submit(DetTxTransfer, 0, ops); err != nil {
			t.Fatal(err)
		}
		seq.SealBatchInto(&batch)
		var err error
		wire, err = EncodeDetBatchInto(wire[:0], &batch)
		if err != nil {
			t.Fatal(err)
		}
		if err := DecodeDetBatchInto(&decoded, wire); err != nil {
			t.Fatal(err)
		}
		if err := cluster.ExecuteBatchInto(&res, &decoded); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("warm end-to-end allocs=%.2f, want 0", a)
	}
}

func BenchmarkDetSequencerVs2PC(b *testing.B) {
	for _, shards := range []int{1, 4, 8, 16} {
		const batchTxs = 64
		name := []string{"1s", "4s", "8s", "16s"}
		label := "1s"
		switch shards {
		case 4:
			label = name[1]
		case 8:
			label = name[2]
		case 16:
			label = name[3]
		}

		b.Run("DetSeq_"+label, func(b *testing.B) {
			cluster := NewDetShardCluster(shards, 128)
			for s := range uint32(shards) {
				_ = cluster.Seed(s, uint64(s), 1_000_000_000)
			}
			seq := NewDetSequencer(batchTxs, batchTxs*2)
			ops := make([]DetOp, 2)
			var batch DetBatch
			var res DetExecResult
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for i := range batchTxs {
					src := uint32(i % shards)
					dst := uint32((i + 1) % shards)
					ops[0] = DetOp{Shard: src, Kind: DetOpSub, Key: uint64(src), Val: 1}
					ops[1] = DetOp{Shard: dst, Kind: DetOpAdd, Key: uint64(dst), Val: 1}
					_, _, _ = seq.Submit(DetTxTransfer, 0, ops)
				}
				seq.SealBatchInto(&batch)
				_ = cluster.ExecuteBatchInto(&res, &batch)
			}
			b.ReportMetric(float64(res.RoundTrips), "RT/batch")
		})

		b.Run("Sim2PC_"+label, func(b *testing.B) {
			cluster := NewDetShardCluster(shards, 128)
			locks := make([]sync.Mutex, shards)
			for s := range uint32(shards) {
				_ = cluster.Seed(s, uint64(s), 1_000_000_000)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var lastRT int
			for range b.N {
				roundTrips := 0
				for i := range batchTxs {
					src := i % shards
					dst := (i + 1) % shards
					// Canonical 2PC: prepare phase acquires locks across participants, commit applies and releases.
					first, second := src, dst
					if second < first {
						first, second = second, first
					}
					locks[first].Lock()
					if second != first {
						locks[second].Lock()
					}
					roundTrips++ // prepare RTT
					sv, ok := cluster.Get(uint32(src), uint64(src))
					if ok && sv >= 1 {
						dv, _ := cluster.Get(uint32(dst), uint64(dst))
						_ = cluster.Seed(uint32(src), uint64(src), sv-1)
						_ = cluster.Seed(uint32(dst), uint64(dst), dv+1)
					}
					roundTrips++ // commit RTT
					if second != first {
						locks[second].Unlock()
					}
					locks[first].Unlock()
				}
				lastRT = roundTrips
			}
			b.ReportMetric(float64(lastRT), "RT/batch")
		})
	}
}

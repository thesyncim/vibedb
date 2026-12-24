package codec

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/spill"
)

func TestSpillUCT1AdapterEndToEndAndZeroAlloc(t *testing.T) {
	adapter := &SpillUCT1Adapter{}
	sp, err := spill.NewUCT1RadixSpiller(spill.UCT1SpillConfig{
		Partitions:     8,
		MemBudgetBytes: 64 << 10,
		Codec:          adapter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sp.Close() }()

	type agg struct {
		cnt int64
		sum int64
	}
	want := make(map[int64]agg, 256)
	rng := rand.New(rand.NewPCG(4242, 9999))
	const rows = 20000
	for i := range rows {
		k := int64(rng.IntN(256))
		v := int64((i%64)*10 + 100)
		if err := sp.Append(k, v); err != nil {
			t.Fatal(err)
		}
		a := want[k]
		a.cnt++
		a.sum += v
		want[k] = a
	}
	if err := sp.Flush(); err != nil {
		t.Fatal(err)
	}
	st := sp.Stats()
	if st.BlocksSpilled == 0 || st.CompressionRatio() <= 1.0 {
		t.Fatalf("expected compressed UCT1 spill blocks, got stats=%+v ratio=%.2f", st, st.CompressionRatio())
	}
	last := adapter.LastStats()
	t.Logf("SpillUCT1Adapter KV: rows=%d blocks=%d ratio=%.2fx lastBackend=%d",
		st.RowsWritten, st.BlocksSpilled, st.CompressionRatio(), last.Backend)

	got := make(map[int64]agg, 256)
	for p := range sp.PartitionCount() {
		if err := sp.ReadPartition(p, func(keys, vals []int64, pay [][]byte) error {
			if len(pay) != 0 {
				t.Fatalf("expected no payloads on KV block, got %d", len(pay))
			}
			for i := range keys {
				a := got[keys[i]]
				a.cnt++
				a.sum += vals[i]
				got[keys[i]] = a
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadPartition(%d): %v", p, err)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("group count mismatch: got=%d want=%d", len(got), len(want))
	}
	for k, w := range want {
		if g := got[k]; g != w {
			t.Fatalf("key=%d mismatch: got=%+v want=%+v", k, g, w)
		}
	}

	// Warm zero-alloc gate on EncodeBlock + DecodeBlock.
	keys := make([]int64, 512)
	vals := make([]int64, 512)
	for i := range keys {
		keys[i] = int64(i * 3)
		vals[i] = int64((i % 16) * 100)
	}
	var encBuf []byte
	var decK, decV []int64
	var decP [][]byte
	var decA []byte
	encBuf, err = adapter.EncodeBlock(encBuf[:0], keys, vals, nil)
	if err != nil {
		t.Fatal(err)
	}
	decK, decV, decP, decA, err = adapter.DecodeBlock(encBuf, decK[:0], decV[:0], decP[:0], decA[:0])
	if err != nil {
		t.Fatal(err)
	}
	encAllocs := testing.AllocsPerRun(100, func() {
		var e error
		encBuf, e = adapter.EncodeBlock(encBuf[:0], keys, vals, nil)
		if e != nil {
			t.Fatal(e)
		}
	})
	decAllocs := testing.AllocsPerRun(100, func() {
		var e error
		decK, decV, decP, decA, e = adapter.DecodeBlock(encBuf, decK[:0], decV[:0], decP[:0], decA[:0])
		if e != nil {
			t.Fatal(e)
		}
	})
	t.Logf("SpillUCT1Adapter warm allocs/run: encode=%.2f decode=%.2f", encAllocs, decAllocs)
	if decAllocs != 0 {
		t.Fatalf("warm SpillUCT1Adapter DecodeBlock allocated %.2f allocs/run, want 0", decAllocs)
	}
}

func TestSpillUCT1AdapterPayloadsAndCorruption(t *testing.T) {
	adapter := &SpillUCT1Adapter{}
	sp, err := spill.NewUCT1RadixSpiller(spill.UCT1SpillConfig{
		Partitions:     4,
		MemBudgetBytes: 32 << 10,
		Codec:          adapter,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sp.Close() }()

	samples := [][]byte{
		[]byte("region=us-east-1;svc=alpha"),
		[]byte("region=eu-central-1;svc=beta"),
		nil,
		[]byte("region=ap-south-1;svc=gamma"),
	}
	wantPay := make(map[int64][]byte, 2000)
	wantVal := make(map[int64]int64, 2000)
	for i := range 2000 {
		k := int64(i)
		v := int64(i * 7)
		p := samples[i%len(samples)]
		if err := sp.AppendKV(k, v, p); err != nil {
			t.Fatal(err)
		}
		wantVal[k] = v
		wantPay[k] = p
	}
	if err := sp.Flush(); err != nil {
		t.Fatal(err)
	}
	seen := 0
	for p := range sp.PartitionCount() {
		if err := sp.ReadPartition(p, func(keys, vals []int64, pay [][]byte) error {
			for i := range keys {
				k := keys[i]
				if vals[i] != wantVal[k] || !bytes.Equal(pay[i], wantPay[k]) {
					t.Fatalf("row key=%d mismatch: val=%d want=%d pay=%q want=%q", k, vals[i], wantVal[k], pay[i], wantPay[k])
				}
				seen++
			}
			return nil
		}); err != nil {
			t.Fatalf("ReadPartition(%d): %v", p, err)
		}
	}
	if seen != len(wantVal) {
		t.Fatalf("seen=%d want=%d", seen, len(wantVal))
	}

	// Fail-closed validation checks.
	if _, err := adapter.EncodeBlock(nil, []int64{1}, []int64{1, 2}, nil); !errors.Is(err, ErrUnifiedTableInput) {
		t.Fatalf("expected ErrUnifiedTableInput for mismatched lens, got %v", err)
	}
	if _, err := adapter.EncodeBlock(nil, []int64{1, 2}, []int64{3, 4}, [][]byte{[]byte("x")}); !errors.Is(err, ErrUnifiedTableInput) {
		t.Fatalf("expected ErrUnifiedTableInput for mismatched payload len, got %v", err)
	}
	good, err := adapter.EncodeBlock(nil, []int64{1, 2, 3}, []int64{4, 5, 6}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mut := bytes.Clone(good)
	mut[len(mut)-1] ^= 0x01
	if _, _, _, _, err := adapter.DecodeBlock(mut, nil, nil, nil, nil); err == nil {
		t.Fatal("expected error decoding corrupted UCT1 spill block")
	}
	// Reject wrong column count (1-column UCT1 frame).
	oneCol, _, err := EncodeUnifiedTableInto(nil, []UnifiedColumn{{Kind: UnifiedInt64, Ints: []int64{1, 2}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := adapter.DecodeBlock(oneCol, nil, nil, nil, nil); !errors.Is(err, ErrUnifiedTableCorrupt) {
		t.Fatalf("expected ErrUnifiedTableCorrupt for 1-col frame, got %v", err)
	}
}

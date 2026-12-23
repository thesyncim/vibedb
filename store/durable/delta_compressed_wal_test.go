package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
)

func TestDeltaWALRoundTripDedupPrefixAndXOR(t *testing.T) {
	enc := NewDeltaWALEncoder(16)
	base := bytes.Repeat([]byte("a"), 256)
	upd1 := append([]byte(nil), base...)
	upd1[120] = 'X'
	upd1[121] = 'Y'
	upd2 := append([]byte(nil), base...)
	upd2[120] = 'Z'
	upd2[121] = 'W'
	upd2[200] = '9'

	ops := []DeltaWALOp{
		{Kind: DeltaWALPut, HasID: true, KeyID: 1001, Key: []byte("tenant:01:order:0001"), Val: base, LSN: 10},
		// Repeated update to same key 1001 must deduplicate (keeping newest upd2, upgraded to Put).
		{Kind: DeltaWALUpdate, HasID: true, KeyID: 1001, Key: []byte("tenant:01:order:0001"), Val: upd1, PrevVal: base, LSN: 11},
		{Kind: DeltaWALUpdate, HasID: true, KeyID: 1001, Key: []byte("tenant:01:order:0001"), Val: upd2, PrevVal: base, LSN: 12},
		// Standalone Update with XOR diff encoding.
		{Kind: DeltaWALUpdate, HasID: true, KeyID: 1002, Key: []byte("tenant:01:order:0002"), Val: upd1, PrevVal: base, LSN: 13},
		// Delete record.
		{Kind: DeltaWALDelete, HasID: true, KeyID: 1003, Key: []byte("tenant:01:order:0003"), LSN: 14},
	}

	wire, st, err := enc.EncodeBatchInto(nil, 10, ops)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if st.InputOps != 5 || st.EmittedOps != 3 || st.DedupedOps != 2 || st.XOREncoded != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	if st.EncodedSize >= st.RawBytes {
		t.Fatalf("expected compression: encoded=%d raw=%d", st.EncodedSize, st.RawBytes)
	}

	var batch DeltaWALBatch
	if err := DecodeBatchInto(&batch, wire); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if batch.BatchLSN != 10 || len(batch.Records) != 3 {
		t.Fatalf("unexpected batch: lsn=%d recs=%d", batch.BatchLSN, len(batch.Records))
	}

	r0 := batch.Records[0]
	if r0.Kind != DeltaWALPut || r0.KeyID != 1001 || r0.LSN != 12 || string(r0.Key) != "tenant:01:order:0001" || !bytes.Equal(r0.Val, upd2) {
		t.Fatalf("rec0 mismatch: %+v", r0)
	}
	r1 := batch.Records[1]
	if r1.Kind != DeltaWALUpdate || !r1.IsXOR || r1.KeyID != 1002 || r1.LSN != 13 || string(r1.Key) != "tenant:01:order:0002" {
		t.Fatalf("rec1 mismatch: %+v", r1)
	}
	recon, err := ReconstructValInto(nil, base, r1)
	if err != nil || !bytes.Equal(recon, upd1) {
		t.Fatalf("xor reconstruct failed: err=%v eq=%v", err, bytes.Equal(recon, upd1))
	}
	r2 := batch.Records[2]
	if r2.Kind != DeltaWALDelete || r2.KeyID != 1003 || r2.LSN != 14 || string(r2.Key) != "tenant:01:order:0003" {
		t.Fatalf("rec2 mismatch: %+v", r2)
	}
}

func TestDeltaWALFailClosedAndCrashRecovery(t *testing.T) {
	enc := NewDeltaWALEncoder(16)
	var stream []byte
	var err error
	for b := range 3 {
		ops := []DeltaWALOp{
			{Kind: DeltaWALPut, HasID: true, KeyID: uint64(b*10 + 1), Key: []byte("k:1"), Val: []byte("hello-world"), LSN: uint64(b*10 + 1)},
		}
		stream, _, err = enc.EncodeBatchInto(stream, uint64(b*10), ops)
		if err != nil {
			t.Fatalf("encode batch %d: %v", b, err)
		}
	}
	frameLen := len(stream) / 3

	// Clean full stream recovery.
	var scratch DeltaWALBatch
	n, validEnd, trunc, err := RecoverStreamInto(stream, nil, &scratch)
	if err != nil || trunc || n != 3 || validEnd != len(stream) {
		t.Fatalf("full recover: n=%d end=%d trunc=%v err=%v", n, validEnd, trunc, err)
	}

	// Crash-truncated tail recovers first 2 complete batches cleanly.
	n, validEnd, trunc, err = RecoverStreamInto(stream[:len(stream)-5], nil, &scratch)
	if err != nil || !trunc || n != 2 || validEnd != 2*frameLen {
		t.Fatalf("tail-trunc recover: n=%d end=%d trunc=%v err=%v", n, validEnd, trunc, err)
	}

	// Corrupted header CRC fails closed.
	badHdr := append([]byte(nil), stream[:frameLen]...)
	badHdr[8] ^= 0x10
	if err := DecodeBatchInto(&scratch, badHdr); !errors.Is(err, ErrDeltaWALBadHeaderCRC) {
		t.Fatalf("bad header crc err=%v, want ErrDeltaWALBadHeaderCRC", err)
	}

	// Corrupted body CRC fails closed in both single-frame and stream recovery.
	badBody := append([]byte(nil), stream...)
	badBody[deltaWALHeaderSize+2] ^= 0x01
	if _, _, _, err := RecoverStreamInto(badBody, nil, &scratch); !errors.Is(err, ErrDeltaWALBadBodyCRC) {
		t.Fatalf("interior corrupt err=%v, want ErrDeltaWALBadBodyCRC", err)
	}

	// Trailing garbage, bad magic, and short frame fail closed.
	if err := DecodeBatchInto(&scratch, stream[:10]); !errors.Is(err, ErrDeltaWALTruncated) {
		t.Fatalf("short frame err=%v, want ErrDeltaWALTruncated", err)
	}
	withExtra := append(append([]byte(nil), stream[:frameLen]...), 0x7f)
	if err := DecodeBatchInto(&scratch, withExtra); !errors.Is(err, ErrDeltaWALTrailing) {
		t.Fatalf("trailing err=%v, want ErrDeltaWALTrailing", err)
	}
	badMagic := append([]byte(nil), stream[:frameLen]...)
	badMagic[0] = 'Z'
	if err := DecodeBatchInto(&scratch, badMagic); !errors.Is(err, ErrDeltaWALBadMagic) {
		t.Fatalf("bad magic err=%v, want ErrDeltaWALBadMagic", err)
	}
}

func TestDeltaWALZeroAllocsWarm(t *testing.T) {
	enc := NewDeltaWALEncoder(64)
	base := bytes.Repeat([]byte("v"), 256)
	upd := append([]byte(nil), base...)
	upd[64] = 'Q'
	upd[65] = 'R'

	ops := make([]DeltaWALOp, 32)
	for i := range ops {
		ops[i] = DeltaWALOp{
			Kind:    DeltaWALUpdate,
			HasID:   true,
			KeyID:   uint64(1000 + i),
			Key:     []byte(fmt.Sprintf("tenant:01:items:%04d", i)),
			Val:     upd,
			PrevVal: base,
			LSN:     uint64(500 + i),
		}
	}

	wire := make([]byte, 0, 16<<10)
	var batch DeltaWALBatch
	recon := make([]byte, 0, 256)

	// Warm buffers.
	var err error
	wire, _, err = enc.EncodeBatchInto(wire[:0], 500, ops)
	if err != nil {
		t.Fatal(err)
	}
	if err := DecodeBatchInto(&batch, wire); err != nil {
		t.Fatal(err)
	}
	if _, err := ReconstructValInto(recon[:0], base, batch.Records[0]); err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(500, func() {
		wire, _, err = enc.EncodeBatchInto(wire[:0], 500, ops)
		if err != nil {
			t.Fatal(err)
		}
		if err := DecodeBatchInto(&batch, wire); err != nil {
			t.Fatal(err)
		}
		if _, err := ReconstructValInto(recon[:0], base, batch.Records[0]); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("warm encode+decode+xor allocs=%.2f, want 0", a)
	}
}

func makeRawWALBytes(dst []byte, ops []DeltaWALOp) []byte {
	for _, op := range ops {
		dst = append(dst, byte(op.Kind))
		dst = binary.LittleEndian.AppendUint64(dst, op.LSN)
		dst = binary.LittleEndian.AppendUint64(dst, op.KeyID)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(op.Key)))
		dst = append(dst, op.Key...)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(op.Val)))
		dst = append(dst, op.Val...)
	}
	return dst
}

func BenchmarkDeltaWALVsRaw(b *testing.B) {
	base := bytes.Repeat([]byte("{\"tenant\":\"t1\",\"status\":\"open\",\"note\":\"payload-data-0123456789\"}"), 4)
	upd := append([]byte(nil), base...)
	upd[10] = '2'
	upd[40] = '9'

	buildHotOverwrite := func() []DeltaWALOp {
		ops := make([]DeltaWALOp, 256)
		for i := range ops {
			k := i % 16 // 16 hot keys updated 16x each
			ops[i] = DeltaWALOp{
				Kind:    DeltaWALUpdate,
				HasID:   true,
				KeyID:   uint64(10_000 + k),
				Key:     []byte(fmt.Sprintf("tenant:0042:orders:%05d", k)),
				Val:     upd,
				PrevVal: base,
				LSN:     uint64(i + 1),
			}
		}
		return ops
	}
	buildDistinctXOR := func() []DeltaWALOp {
		ops := make([]DeltaWALOp, 256)
		for i := range ops {
			ops[i] = DeltaWALOp{
				Kind:    DeltaWALUpdate,
				HasID:   true,
				KeyID:   uint64(10_000 + i),
				Key:     []byte(fmt.Sprintf("tenant:0042:orders:%05d", i)),
				Val:     upd,
				PrevVal: base,
				LSN:     uint64(i + 1),
			}
		}
		return ops
	}

	for _, tc := range []struct {
		name string
		ops  []DeltaWALOp
	}{
		{"HotOverwrite256", buildHotOverwrite()},
		{"DistinctXOR256", buildDistinctXOR()},
	} {
		b.Run("VDW1_"+tc.name, func(b *testing.B) {
			enc := NewDeltaWALEncoder(len(tc.ops))
			wire := make([]byte, 0, 128<<10)
			var st DeltaWALStats
			var err error
			wire, st, err = enc.EncodeBatchInto(wire[:0], 1, tc.ops)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				wire, _, err = enc.EncodeBatchInto(wire[:0], 1, tc.ops)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(st.EncodedSize), "B/batch")
			b.SetBytes(int64(st.RawBytes))
		})
		b.Run("Raw_"+tc.name, func(b *testing.B) {
			wire := make([]byte, 0, 128<<10)
			wire = makeRawWALBytes(wire[:0], tc.ops)
			rawLen := len(wire)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				wire = makeRawWALBytes(wire[:0], tc.ops)
			}
			b.ReportMetric(float64(rawLen), "B/batch")
			b.SetBytes(int64(rawLen))
		})
	}
}

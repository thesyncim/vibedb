package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
)

func TestVCSEDecodeCorruptionAndEdgePayloads(t *testing.T) {
	stripe, _ := buildExchangeLogStripe(t, 0, 64)
	frame, err := EncodeCompressedShardFrame(nil, 7, 99, stripe)
	if err != nil {
		t.Fatalf("EncodeCompressedShardFrame: %v", err)
	}

	// Truncation at every byte length must fail closed.
	for cut := 0; cut < len(frame); cut++ {
		if _, err := DecodeCompressedShardFrame(frame[:cut]); err == nil {
			t.Fatalf("expected error decoding frame truncated to %d/%d bytes", cut, len(frame))
		}
	}

	// Bit flip in header or payload must trigger CRC failure.
	for _, pos := range []int{8, 15, 22, 32, len(frame) - 1} {
		corrupt := bytes.Clone(frame)
		corrupt[pos] ^= 0x01
		if _, err := DecodeCompressedShardFrame(corrupt); !errors.Is(err, ErrCompressedShardFrameBadCRC) {
			t.Fatalf("bit flip at %d: err=%v want ErrCompressedShardFrameBadCRC", pos, err)
		}
	}

	// Bad magic, bad version, non-zero reserved bytes.
	badMagic := bytes.Clone(frame)
	badMagic[0] = 'X'
	if _, err := DecodeCompressedShardFrame(badMagic); !errors.Is(err, ErrCompressedShardFrameBadMagic) {
		t.Fatalf("bad magic: err=%v", err)
	}
	badVer := bytes.Clone(frame)
	badVer[4] = 99
	if _, err := DecodeCompressedShardFrame(badVer); !errors.Is(err, ErrCompressedShardFrameBadVersion) {
		t.Fatalf("bad version: err=%v", err)
	}
	badFlag := bytes.Clone(frame)
	badFlag[5] = 1
	if _, err := DecodeCompressedShardFrame(badFlag); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("bad flag: err=%v", err)
	}

	// Empty payload with valid CRC must fail closed (invalid VCSB stripe).
	var emptyHdr [CompressedShardFrameHeaderSize]byte
	copy(emptyHdr[0:4], CompressedShardFrameMagic[:])
	emptyHdr[4] = CompressedShardFrameVersion
	binary.LittleEndian.PutUint32(emptyHdr[28:32], computeVCSECRC(emptyHdr[:28], nil))
	if _, err := DecodeCompressedShardFrame(emptyHdr[:]); err == nil {
		t.Fatal("expected empty VCSE payload to fail closed")
	}

	// Row-count mismatch with valid CRC must fail closed.
	badRows := bytes.Clone(frame)
	binary.LittleEndian.PutUint32(badRows[20:24], 999)
	binary.LittleEndian.PutUint32(badRows[28:32], computeVCSECRC(badRows[:28], badRows[CompressedShardFrameHeaderSize:]))
	if _, err := DecodeCompressedShardFrame(badRows); !errors.Is(err, ErrCompressedShardFrameCorrupt) {
		t.Fatalf("row count mismatch: err=%v want ErrCompressedShardFrameCorrupt", err)
	}

	// Oversized payloadLen header must fail closed without allocating.
	var hugeHdr [CompressedShardFrameHeaderSize]byte
	copy(hugeHdr[0:4], CompressedShardFrameMagic[:])
	hugeHdr[4] = CompressedShardFrameVersion
	binary.LittleEndian.PutUint32(hugeHdr[24:28], MaxCompressedShardFrameBytes+1)
	if _, err := DecodeCompressedShardFrame(hugeHdr[:]); !errors.Is(err, ErrCompressedShardFrameTooLarge) {
		t.Fatalf("oversized header: err=%v want ErrCompressedShardFrameTooLarge", err)
	}
}

func TestVCSEAllNullAndEmptyStripes(t *testing.T) {
	for _, rows := range []int{0, 16} {
		var wb columnbatch.WideBatch
		wb.ResetSchema(
			columnbatch.ColSpec{Name: "ts", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "grp", Type: columnbatch.TypeBytes},
			columnbatch.ColSpec{Name: "val", Type: columnbatch.TypeInt64},
		)
		nw := columnbatch.NullWords(rows)
		for i := range wb.Cols {
			wb.Cols[i].Rows = rows
			wb.Cols[i].Nulls = make([]uint64, nw)
			for r := range rows {
				wb.Cols[i].SetNull(r)
			}
		}
		wb.Cols[0].I64 = make([]int64, rows)
		wb.Cols[1].Refs = make([]uint64, rows)
		wb.Cols[2].I64 = make([]int64, rows)
		wb.Rows = rows

		stripe, err := columnbatch.EncodeWideStripe(nil, &wb)
		if err != nil {
			t.Fatalf("rows=%d EncodeWideStripe: %v", rows, err)
		}
		frame, err := EncodeCompressedShardFrame(nil, 1, 1, stripe)
		if err != nil {
			t.Fatalf("rows=%d EncodeCompressedShardFrame: %v", rows, err)
		}
		dec, err := DecodeCompressedShardFrame(frame)
		if err != nil {
			t.Fatalf("rows=%d DecodeCompressedShardFrame: %v", rows, err)
		}
		if dec.NumRows != rows {
			t.Fatalf("rows=%d dec.NumRows=%d", rows, dec.NumRows)
		}
		pairs, _, err := MergeShardDictEquiJoin([]CompressedShardFrame{dec}, 1, []CompressedShardFrame{dec}, 1, columnbatch.JoinInner, nil, nil)
		if err != nil && !errors.Is(err, ErrCompressedShardExchangeFallback) {
			t.Fatalf("rows=%d all-null join err=%v", rows, err)
		}
		if len(pairs) != 0 {
			t.Fatalf("rows=%d expected 0 pairs for empty/all-null join, got %d", rows, len(pairs))
		}
	}
}

func TestMergeShardTimeBucketAggDecimalScaleMismatchFailsClosed(t *testing.T) {
	partials := []columnbatch.TimeBucketDictResult{
		{
			HasGroupCol: true,
			GroupType:   columnbatch.TypeDecimal,
			GroupScale:  2,
			GroupI64:    []int64{1234},
			Keys:        []columnbatch.TimeBucketDictKey{{Bucket: 10, GroupCode: 0}},
			Aggs:        []columnbatch.TimeBucketAggState{{ColType: columnbatch.TypeDecimal, Scale: 2, SumI64: 100, Count: 1}},
		},
		{
			HasGroupCol: true,
			GroupType:   columnbatch.TypeDecimal,
			GroupScale:  4,
			GroupI64:    []int64{1234},
			Keys:        []columnbatch.TimeBucketDictKey{{Bucket: 10, GroupCode: 0}},
			Aggs:        []columnbatch.TimeBucketAggState{{ColType: columnbatch.TypeDecimal, Scale: 4, SumI64: 100, Count: 1}},
		},
	}
	var dst columnbatch.TimeBucketDictResult
	specs := []columnbatch.TimeBucketAggSpec{{Op: columnbatch.TimeBucketAggSum, Col: 2}}
	if err := MergeShardTimeBucketAgg(partials, specs, &dst, nil); !errors.Is(err, ErrCompressedShardExchangeFallback) {
		t.Fatalf("expected ErrCompressedShardExchangeFallback on GroupScale mismatch, got %v", err)
	}

	// Same GroupScale, mismatched agg value Scale must also fail closed.
	partials[1].GroupScale = 2
	if err := MergeShardTimeBucketAgg(partials, specs, &dst, nil); !errors.Is(err, ErrCompressedShardExchangeFallback) {
		t.Fatalf("expected ErrCompressedShardExchangeFallback on agg Scale mismatch, got %v", err)
	}
}

package replication

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func makeCompactOLTPMutations(n int) []Mutation {
	statuses := [4]string{"pending", "paid", "shipped", "done"}
	regions := [3]string{"us-east", "eu-west", "ap-south"}
	muts := make([]Mutation, n)
	for i := range n {
		key := fmt.Sprintf("ord/%06d", i)
		val := fmt.Sprintf(
			`{"amount":%d,"currency":"USD","customer":"cust-%05d","id":%d,"region":"%s","status":"%s","tenant":"acme-corp"}`,
			100+i*7, i%250, 10000+i, regions[i%len(regions)], statuses[i%len(statuses)],
		)
		muts[i] = Mutation{
			Kind:  MutationPut,
			Key:   []byte(key),
			Value: []byte(val),
		}
	}
	return muts
}

func makeCompactCommand(batches ...RelationMutationBatch) Command {
	cmd := testCommand()
	cmd.Kind = CommandMutationBatch
	cmd.Batches = batches
	return cmd
}

func TestAppendCommandCompactGatingAndRoundTrip(t *testing.T) {
	var enc CompactBatchEncoder
	var dst []byte

	// Small batches (1, 4, 7 rows) stay raw with byte-identical output.
	for _, n := range []int{1, 4, 7} {
		cmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: makeCompactOLTPMutations(n)})
		raw, err := AppendCommand(nil, cmd)
		if err != nil {
			t.Fatalf("raw n=%d: %v", n, err)
		}
		var compact bool
		dst, compact, err = AppendCommandCompact(dst[:0], cmd, &enc)
		if err != nil {
			t.Fatalf("compact n=%d: %v", n, err)
		}
		if compact {
			t.Fatalf("n=%d unexpectedly used RMB1 framing", n)
		}
		if !bytes.Equal(dst, raw) {
			t.Fatalf("n=%d bytes differ from raw AppendCommand", n)
		}
	}

	// Incompressible 16-row batch falls back cleanly to raw.
	rng := rand.New(rand.NewSource(42))
	randMuts := make([]Mutation, 16)
	for i := range randMuts {
		k := make([]byte, 16)
		v := make([]byte, 128)
		rng.Read(k)
		rng.Read(v)
		randMuts[i] = Mutation{Kind: MutationPut, Key: k, Value: v}
	}
	randCmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: randMuts})
	rawRand, err := AppendCommand(nil, randCmd)
	if err != nil {
		t.Fatal(err)
	}
	dst, usedCompact, err := AppendCommandCompact(dst[:0], randCmd, &enc)
	if err != nil {
		t.Fatalf("random batch: err=%v", err)
	}
	if usedCompact && len(dst) >= len(rawRand) {
		t.Fatalf("random batch compact=%d >= raw=%d", len(dst), len(rawRand))
	}
	if !usedCompact && !bytes.Equal(dst, rawRand) {
		t.Fatalf("random batch fallback bytes differ from raw")
	}
	if usedCompact {
		// Verify lossless round-trip even on random opaque bytes (rmbModeRaw wins over raw header).
		view, err := OpenCommand(dst)
		if err != nil || view.MutationCount() != 16 {
			t.Fatalf("OpenCommand random compact: err=%v", err)
		}
	}

	// Homogeneous 8, 16, 128, 1024-row batches compress tightly via RMB1.
	for _, n := range []int{8, 16, 128, 1024} {
		muts := makeCompactOLTPMutations(n)
		cmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: muts})
		raw, err := AppendCommand(nil, cmd)
		if err != nil {
			t.Fatalf("raw n=%d: %v", n, err)
		}
		dst, compact, err := AppendCommandCompact(dst[:0], cmd, &enc)
		if err != nil {
			t.Fatalf("compact n=%d: %v", n, err)
		}
		if !compact {
			t.Fatalf("n=%d did not select RMB1", n)
		}
		if len(dst) >= len(raw) {
			t.Fatalf("n=%d compact=%d >= raw=%d", n, len(dst), len(raw))
		}
		view, err := OpenCommand(dst)
		if err != nil {
			t.Fatalf("OpenCommand n=%d: %v", n, err)
		}
		if !view.IsCompactBatches() || view.MutationCount() != n || view.RelationCount() != 1 {
			t.Fatalf("n=%d view mismatch: compact=%v muts=%d rels=%d", n, view.IsCompactBatches(), view.MutationCount(), view.RelationCount())
		}
		it := view.RelationBatches()
		if !it.Next() || !it.Batch().IsCompact() {
			t.Fatalf("n=%d expected compact batch view", n)
		}
		cur := AcquireCompactBatchCursor()
		tail, err := cur.Open(it.Batch().MutationBytes())
		if err != nil || len(tail) != 0 || cur.Rows() != n {
			ReleaseCompactBatchCursor(cur)
			t.Fatalf("n=%d cur.Open: rows=%d tail=%d err=%v", n, cur.Rows(), len(tail), err)
		}
		var kb [MaxMutationKeyBytes]byte
		var vb []byte
		var tm hlc.StatementTimes
		for i := range n {
			mv, ok, decErr := cur.NextMutationInto(kb[:0], vb[:0], &tm)
			if decErr != nil || !ok {
				ReleaseCompactBatchCursor(cur)
				t.Fatalf("n=%d row %d: ok=%v err=%v", n, i, ok, decErr)
			}
			vb = mv.Value
			if mv.Kind != muts[i].Kind || !bytes.Equal(mv.Key, muts[i].Key) || !bytes.Equal(mv.Value, muts[i].Value) {
				ReleaseCompactBatchCursor(cur)
				t.Fatalf("n=%d row %d mismatch", n, i)
			}
		}
		ReleaseCompactBatchCursor(cur)
	}

	// Multi-relation + ReturnDoc + Times + DigestEqual round-trip.
	times := hlc.NewStatementTimes(1000, 1001, 1002)
	muts1 := makeCompactOLTPMutations(16)
	muts1[0].ReturnDoc = true
	muts1[3].Times = &times
	muts1[5].Kind = MutationPutDigestEqual
	muts1[5].ExpectedValueLength = 42
	muts1[5].ExpectedValueDigest = Digest{1, 2, 3, 4}
	muts1[7] = Mutation{
		Kind:                MutationDeleteDigestEqual,
		Key:                 []byte("ord/000007"),
		ReturnDoc:           true,
		ExpectedValueLength: 55,
		ExpectedValueDigest: Digest{9, 8, 7, 6},
	}
	muts2 := makeCompactOLTPMutations(12)
	for i := range muts2 {
		muts2[i].Key = []byte(fmt.Sprintf("idx/%06d", i))
		muts2[i].Value = []byte(fmt.Sprintf(`{"loc":%d,"shard":1}`, i))
	}
	multiCmd := makeCompactCommand(
		RelationMutationBatch{Relation: 1, Mutations: muts1},
		RelationMutationBatch{Relation: 2, Mutations: muts2},
	)
	dst, compact, err := AppendCommandCompact(dst[:0], multiCmd, &enc)
	if err != nil || !compact {
		t.Fatalf("multi compact: compact=%v err=%v", compact, err)
	}
	view, err := OpenCommand(dst)
	if err != nil {
		t.Fatalf("OpenCommand multi: %v", err)
	}
	wantBatches := [2][]Mutation{muts1, muts2}
	it := view.RelationBatches()
	bi := 0
	for it.Next() {
		b := it.Batch()
		cur := AcquireCompactBatchCursor()
		if _, err := cur.Open(b.MutationBytes()); err != nil {
			ReleaseCompactBatchCursor(cur)
			t.Fatal(err)
		}
		var kb [MaxMutationKeyBytes]byte
		var vb []byte
		var tm hlc.StatementTimes
		for i, want := range wantBatches[bi] {
			mv, ok, err := cur.NextMutationInto(kb[:0], vb[:0], &tm)
			if err != nil || !ok {
				ReleaseCompactBatchCursor(cur)
				t.Fatalf("batch %d row %d: ok=%v err=%v", bi, i, ok, err)
			}
			vb = mv.Value
			if mv.Kind != want.Kind || mv.ReturnDoc != want.ReturnDoc ||
				!bytes.Equal(mv.Key, want.Key) || !bytes.Equal(mv.Value, want.Value) ||
				mv.ExpectedValueLength != want.ExpectedValueLength ||
				mv.ExpectedValueDigest != want.ExpectedValueDigest {
				ReleaseCompactBatchCursor(cur)
				t.Fatalf("batch %d row %d mismatch: got=%+v want=%+v", bi, i, mv, want)
			}
			if (mv.Times != nil) != (want.Times != nil) || (want.Times != nil && *mv.Times != *want.Times) {
				ReleaseCompactBatchCursor(cur)
				t.Fatalf("batch %d row %d times mismatch", bi, i)
			}
		}
		ReleaseCompactBatchCursor(cur)
		bi++
	}
	if bi != 2 {
		t.Fatalf("batches=%d, want 2", bi)
	}
}

func TestAppendCommandCompactFailClosed(t *testing.T) {
	var enc CompactBatchEncoder
	cmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: makeCompactOLTPMutations(16)})
	frame, compact, err := AppendCommandCompact(nil, cmd, &enc)
	if err != nil || !compact {
		t.Fatalf("encode: compact=%v err=%v", compact, err)
	}

	// Flip a byte inside the RMB1 frame and reseal the outer envelope checksum
	// so only RMB1 CRC32C / header validation catches it.
	badCRC := bytes.Clone(frame)
	badCRC[len(badCRC)-envelopeChecksumBytes-1] ^= 0x01
	sealEnvelope(badCRC)
	if _, err := OpenCommand(badCRC); err == nil {
		t.Fatal("accepted corrupted RMB1 CRC32C")
	}

	// Header row count mismatch inside outer command.
	badRows := bytes.Clone(frame)
	binary.LittleEndian.PutUint32(badRows[24:28], 15)
	sealEnvelope(badRows)
	if _, err := OpenCommand(badRows); err == nil {
		t.Fatal("accepted mismatched RMB1 row count")
	}

	// Compact flag on a non-mutation command.
	nonMut := testCommand()
	nonMut.Kind = CommandSessionRetire
	nonMut.ClientSequence = 1
	nonMut.AckThrough = 0
	nonMut.Batches = nil
	nonMutRaw, err := AppendCommand(nil, nonMut)
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint16(nonMutRaw[14:16], commandFlagCompactBatches)
	sealEnvelope(nonMutRaw)
	if _, err := OpenCommand(nonMutRaw); err == nil {
		t.Fatal("accepted compact flag on non-mutation command")
	}

	// Unknown command flag bit.
	badFlag := bytes.Clone(frame)
	binary.LittleEndian.PutUint16(badFlag[14:16], 2)
	sealEnvelope(badFlag)
	if _, err := OpenCommand(badFlag); err == nil {
		t.Fatal("accepted unknown command flag bit")
	}
}

func TestAppendCommandCompactZeroAllocsWarm(t *testing.T) {
	var enc CompactBatchEncoder
	cmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: makeCompactOLTPMutations(128)})
	dst := make([]byte, 0, 64<<10)
	var compact bool
	var err error
	dst, compact, err = AppendCommandCompact(dst[:0], cmd, &enc)
	if err != nil || !compact {
		t.Fatalf("warmup: compact=%v err=%v", compact, err)
	}
	if _, err := OpenCommand(dst); err != nil {
		t.Fatal(err)
	}

	encAllocs := alloctest.PerRun(200, func() {
		var e error
		dst, _, e = AppendCommandCompact(dst[:0], cmd, &enc)
		if e != nil {
			t.Fatal(e)
		}
	})
	if encAllocs != 0 {
		t.Fatalf("AppendCommandCompact allocs/run = %v, want 0", encAllocs)
	}

	openAllocs := alloctest.PerRun(200, func() {
		if _, e := OpenCommand(dst); e != nil {
			t.Fatal(e)
		}
	})
	if openAllocs != 0 {
		t.Fatalf("OpenCommand(compact) allocs/run = %v, want 0", openAllocs)
	}
}

func BenchmarkCommandCompactEncodeOpen(b *testing.B) {
	for _, n := range []int{1, 16, 128, 1024} {
		cmd := makeCompactCommand(RelationMutationBatch{Relation: 1, Mutations: makeCompactOLTPMutations(n)})
		raw, err := AppendCommand(nil, cmd)
		if err != nil {
			b.Fatal(err)
		}
		var enc CompactBatchEncoder
		comp, usedCompact, err := AppendCommandCompact(nil, cmd, &enc)
		if err != nil {
			b.Fatal(err)
		}
		rawDst := make([]byte, 0, len(raw)+64)
		compDst := make([]byte, 0, len(raw)+64)
		b.Run(fmt.Sprintf("raw/rows=%d", n), func(b *testing.B) {
			b.ReportMetric(float64(len(raw))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				var e error
				rawDst, e = AppendCommand(rawDst[:0], cmd)
				if e != nil {
					b.Fatal(e)
				}
				if _, e = OpenCommand(rawDst); e != nil {
					b.Fatal(e)
				}
			}
		})
		b.Run(fmt.Sprintf("compact=%v/rows=%d", usedCompact, n), func(b *testing.B) {
			b.ReportMetric(float64(len(comp))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				var e error
				compDst, _, e = AppendCommandCompact(compDst[:0], cmd, &enc)
				if e != nil {
					b.Fatal(e)
				}
				if _, e = OpenCommand(compDst); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}

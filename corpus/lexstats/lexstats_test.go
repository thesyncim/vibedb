package lexstats

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func TestBuilderModesRoundTripAndDeterminism(t *testing.T) {
	dir := t.TempDir()

	// 1. Empty corpus (0 docs, 0 tokens, 0 terms).
	bEmpty, err := NewBuilder(BuilderConfig{BaseGen: 1})
	if err != nil {
		t.Fatalf("NewBuilder empty: %v", err)
	}
	emptyRaw, emptySum, err := bEmpty.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes empty: %v", err)
	}
	if uint64(len(emptyRaw)) != SectionAlign || emptySum.SizeBytes != int64(SectionAlign) {
		t.Fatalf("empty size = %d, want %d", len(emptyRaw), SectionAlign)
	}
	if emptySum.DocCount != 0 || emptySum.AvgDocLen != 0 || emptySum.VocabSize != 0 || emptySum.HasTermDict || emptySum.DenseTermIDs {
		t.Fatalf("unexpected empty summary: %+v", emptySum)
	}
	sfEmpty, err := OpenBytes(emptyRaw, WithExpectedBaseGen(1))
	if err != nil {
		t.Fatalf("OpenBytes empty: %v", err)
	}
	if sfEmpty.LiveDocCount() != 0 || sfEmpty.AvgDocLen() != 0 || sfEmpty.DF(0) != 0 || sfEmpty.IDF(0) != 0 ||
		sfEmpty.BM25Score(1, 10, 0, DefaultBM25K1, DefaultBM25B) != 0 || sfEmpty.DFByTerm("alpha") != 0 {
		t.Fatal("empty StatsFile returned non-zero stats")
	}
	_ = sfEmpty.Close()

	// 2. Live docs with 0 total tokens (valid empty documents).
	bZeroTok, err := NewBuilder(BuilderConfig{BaseGen: 2, LiveDocCount: 5, LiveTotalDocLen: 0})
	if err != nil {
		t.Fatalf("NewBuilder zero tokens: %v", err)
	}
	sfZeroTok, err := bZeroTok.Build()
	if err != nil {
		t.Fatalf("Build zero tokens: %v", err)
	}
	if sfZeroTok.LiveDocCount() != 5 || sfZeroTok.LiveTotalDocLen() != 0 || sfZeroTok.AvgDocLen() != 0 {
		t.Fatalf("zero-token stats mismatch: N=%d DL=%d avg=%v",
			sfZeroTok.LiveDocCount(), sfZeroTok.LiveTotalDocLen(), sfZeroTok.AvgDocLen())
	}
	_ = sfZeroTok.Close()

	// 3. Mode 1: AddTerm (auto dense lexicographic IDs) — verify order-independent determinism.
	b1, _ := NewBuilder(BuilderConfig{BaseGen: 7, DeltaSeq: 3, LiveDocCount: 100, LiveTotalDocLen: 2500})
	_ = b1.AddTerm("gamma", 5)
	_ = b1.AddTerm("alpha", 50)
	_ = b1.AddTerm("beta", 20)
	raw1, sum1, err := b1.BuildBytes()
	if err != nil {
		t.Fatalf("b1.BuildBytes: %v", err)
	}

	b2, _ := NewBuilder(BuilderConfig{BaseGen: 7, DeltaSeq: 3, LiveDocCount: 100, LiveTotalDocLen: 2500})
	_ = b2.AddTerm("beta", 20)
	_ = b2.AddTerm("gamma", 5)
	_ = b2.AddTerm("alpha", 50)
	raw2, sum2, err := b2.BuildBytes()
	if err != nil {
		t.Fatalf("b2.BuildBytes: %v", err)
	}
	if !bytes.Equal(raw1, raw2) || sum1 != sum2 {
		t.Fatal("BuildBytes not deterministic across insertion orders")
	}

	p1 := filepath.Join(dir, "dense.vlxs")
	wSum, err := b1.WriteFile(p1)
	if err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if wSum != sum1 {
		t.Fatalf("WriteFile summary mismatch: got %+v want %+v", wSum, sum1)
	}
	// os.Link must NOT clobber existing immutable sidecar.
	if _, err := b1.WriteFile(p1); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second WriteFile err = %v, want os.ErrExist", err)
	}

	sf1, err := Open(p1, WithExpectedBaseGen(7))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = sf1.Close() }()
	if !sf1.IsDenseTermIDs() || !sf1.HasTermDict() || sf1.VocabSize() != 3 || sf1.MaxDF() != 50 || sf1.DeltaSeq() != 3 {
		t.Fatalf("unexpected dense StatsFile metadata: dense=%v dict=%v V=%d maxDF=%d seq=%d",
			sf1.IsDenseTermIDs(), sf1.HasTermDict(), sf1.VocabSize(), sf1.MaxDF(), sf1.DeltaSeq())
	}
	for i, want := range []struct {
		term string
		df   uint64
	}{{"alpha", 50}, {"beta", 20}, {"gamma", 5}} {
		id, ok := sf1.LookupTermID(want.term)
		if !ok || id != uint32(i) {
			t.Fatalf("LookupTermID(%q) = (%d,%v), want (%d,true)", want.term, id, ok, i)
		}
		if got := sf1.DF(id); got != want.df {
			t.Fatalf("DF(%d) = %d, want %d", id, got, want.df)
		}
		if got := sf1.DFByTerm(want.term); got != want.df {
			t.Fatalf("DFByTerm(%q) = %d, want %d", want.term, got, want.df)
		}
	}
	if _, ok := sf1.LookupTermID("missing"); ok {
		t.Fatal("LookupTermID(missing) returned true")
	}

	// 4. Mode 2: AddTermID sparse numeric-only (including MaxUint32).
	bNum, _ := NewBuilder(BuilderConfig{BaseGen: 8, LiveDocCount: 50, LiveTotalDocLen: 500})
	_ = bNum.AddTermID(math.MaxUint32, 7)
	_ = bNum.AddTermID(10, 25)
	_ = bNum.AddTermID(0, 1)
	sfNum, err := bNum.Build()
	if err != nil {
		t.Fatalf("Build numeric-only: %v", err)
	}
	defer func() { _ = sfNum.Close() }()
	if sfNum.HasTermDict() || sfNum.IsDenseTermIDs() {
		t.Fatalf("numeric sparse flags wrong: dict=%v dense=%v", sfNum.HasTermDict(), sfNum.IsDenseTermIDs())
	}
	if sfNum.DF(0) != 1 || sfNum.DF(10) != 25 || sfNum.DF(math.MaxUint32) != 7 || sfNum.DF(5) != 0 {
		t.Fatalf("numeric sparse DF lookup mismatch")
	}
	if _, ok := sfNum.LookupTermID("alpha"); ok {
		t.Fatal("numeric-only StatsFile should not resolve string terms")
	}

	// 5. Mode 3: AddTermWithID explicit non-lexicographic IDs.
	bExp, _ := NewBuilder(BuilderConfig{BaseGen: 9, LiveDocCount: 40, LiveTotalDocLen: 800})
	_ = bExp.AddTermWithID(500, "alpha", 12)
	_ = bExp.AddTermWithID(3, "zeta", 4)
	_ = bExp.AddTermWithID(42, "middle", 9)
	sfExp, err := bExp.Build()
	if err != nil {
		t.Fatalf("Build explicit: %v", err)
	}
	defer func() { _ = sfExp.Close() }()
	if !sfExp.HasTermDict() || sfExp.IsDenseTermIDs() {
		t.Fatalf("explicit sparse flags wrong: dict=%v dense=%v", sfExp.HasTermDict(), sfExp.IsDenseTermIDs())
	}
	if id, ok := sfExp.LookupTermID("alpha"); !ok || id != 500 || sfExp.DF(500) != 12 || sfExp.DFByTerm("alpha") != 12 {
		t.Fatalf("explicit alpha lookup failed: id=%d ok=%v", id, ok)
	}
	if id, ok := sfExp.LookupTermID("zeta"); !ok || id != 3 || sfExp.DF(3) != 4 || sfExp.DFByTerm("zeta") != 4 {
		t.Fatalf("explicit zeta lookup failed: id=%d ok=%v", id, ok)
	}
	var seenOrder []string
	sfExp.ForEachTerm(func(tb []byte, termID uint32, df uint64) bool {
		seenOrder = append(seenOrder, fmt.Sprintf("%s:%d:%d", tb, termID, df))
		return true
	})
	wantOrder := []string{"alpha:500:12", "middle:42:9", "zeta:3:4"}
	if !slices.Equal(seenOrder, wantOrder) {
		t.Fatalf("ForEachTerm = %v, want %v", seenOrder, wantOrder)
	}
}

func TestBuilderValidationAndDurabilityErrors(t *testing.T) {
	// Invalid configs.
	if _, err := NewBuilder(BuilderConfig{LiveDocCount: 0, LiveTotalDocLen: 10}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero docs with non-zero tokens err = %v, want ErrInvalidStats", err)
	}
	if _, err := NewBuilder(BuilderConfig{
		LiveDocCount: 5, BaseDocCount: 3, ShadowedBaseDocCount: 4, LiveDeltaDocCount: 6,
	}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("shadowed > base err = %v, want ErrInvalidStats", err)
	}
	if _, err := NewBuilder(BuilderConfig{
		LiveDocCount: 99, BaseDocCount: 10, ShadowedBaseDocCount: 2, LiveDeltaDocCount: 1,
	}); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("provenance mismatch err = %v, want ErrInvalidStats", err)
	}

	// Nil builder checks.
	var nilB *Builder
	if err := nilB.AddTerm("a", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTerm err = %v", err)
	}
	if err := nilB.AddTermID(0, 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTermID err = %v", err)
	}
	if err := nilB.AddTermWithID(0, "a", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil AddTermWithID err = %v", err)
	}
	if _, _, err := nilB.BuildBytes(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil BuildBytes err = %v", err)
	}
	if _, err := nilB.WriteFile("x"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil WriteFile err = %v", err)
	}
	if nilB.VocabSize() != 0 {
		t.Fatal("nil VocabSize != 0")
	}

	b, _ := NewBuilder(BuilderConfig{LiveDocCount: 10, LiveTotalDocLen: 100})
	if err := b.AddTerm("", 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("empty term err = %v", err)
	}
	if err := b.AddTerm(string([]byte{0xff, 0xfe}), 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("invalid UTF-8 term err = %v", err)
	}
	if err := b.AddTerm("alpha", 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df err = %v", err)
	}
	if err := b.AddTerm("alpha", 11); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("df > N err = %v, want ErrInvalidStats", err)
	}
	if err := b.AddTerm("alpha", 5); err != nil {
		t.Fatalf("valid AddTerm: %v", err)
	}
	if err := b.AddTerm("alpha", 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate term err = %v", err)
	}
	if err := b.AddTermID(0, 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mixed mode AddTermID err = %v", err)
	}
	if err := b.AddTermWithID(0, "beta", 5); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mixed mode AddTermWithID err = %v", err)
	}
	if _, err := b.WriteFile(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty WriteFile path err = %v", err)
	}

	// 32-bit platform limit check via encodeWithLimit.
	if _, _, err := b.encodeWithLimit(SectionAlign - 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("encodeWithLimit small limit err = %v, want ErrTooLarge", err)
	}

	// ErrDurabilityUnknown when parent dir fsync fails after os.Link.
	dir := t.TempDir()
	target := filepath.Join(dir, "durability.vlxs")
	origSyncDir := syncDirFunc
	syncDirFunc = func(string) error { return errors.New("injected dir fsync failure") }
	t.Cleanup(func() { syncDirFunc = origSyncDir })
	sum, err := b.WriteFile(target)
	if !errors.Is(err, ErrDurabilityUnknown) {
		t.Fatalf("WriteFile with dir sync failure err = %v, want ErrDurabilityUnknown", err)
	}
	if sum.DocCount != 10 || sum.VocabSize != 1 || sum.SHA256 == "" {
		t.Fatalf("WriteFile should return populated Summary on ErrDurabilityUnknown: %+v", sum)
	}
	syncDirFunc = origSyncDir

	// Verify published file is actually readable.
	sf, err := Open(target)
	if err != nil {
		t.Fatalf("Open published file: %v", err)
	}
	_ = sf.Close()

	// SweepOrphanTemps removes only regular files with TempPrefix.
	orphan := filepath.Join(dir, TempPrefix+"deadbeef")
	keep := filepath.Join(dir, "keep.vlxs")
	subDir := filepath.Join(dir, TempPrefix+"subdir")
	_ = os.WriteFile(orphan, []byte("orphan"), 0o600)
	_ = os.WriteFile(keep, []byte("keep"), 0o600)
	_ = os.Mkdir(subDir, 0o700)
	removed, err := SweepOrphanTemps(dir)
	if err != nil || removed != 1 {
		t.Fatalf("SweepOrphanTemps = (%d, %v), want (1, nil)", removed, err)
	}
	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("orphan temp not removed")
	}
	if _, err := os.Stat(keep); err != nil {
		t.Fatal("keep file unexpectedly removed")
	}
	if _, err := os.Stat(subDir); err != nil {
		t.Fatal("subdir unexpectedly removed")
	}
	if _, err := SweepOrphanTemps(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SweepOrphanTemps empty dir err = %v", err)
	}
}

func TestVLXSCorruptionMatrixAndLimits(t *testing.T) {
	b, _ := NewBuilder(BuilderConfig{BaseGen: 5, DeltaSeq: 2, LiveDocCount: 20, LiveTotalDocLen: 200})
	_ = b.AddTerm("alpha", 5)
	_ = b.AddTerm("beta", 12)
	_ = b.AddTerm("gamma", 3)
	validRaw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}

	clone := func() []byte {
		cp := make([]byte, len(validRaw))
		copy(cp, validRaw)
		return cp
	}

	// Open empty path & expected BaseGen mismatch.
	if _, err := Open(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open empty path = %v, want ErrInvalidConfig", err)
	}
	if _, err := OpenBytes(validRaw, WithExpectedBaseGen(999)); !errors.Is(err, ErrBaseGenMismatch) {
		t.Fatalf("WithExpectedBaseGen mismatch = %v, want ErrBaseGenMismatch", err)
	}

	// Header truncation and bad magic/version/checksum.
	if _, err := OpenBytes(validRaw[:10]); !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("truncated header = %v", err)
	}
	if _, err := OpenBytes(validRaw[:len(validRaw)-1]); !errors.Is(err, ErrCorruptStats) {
		t.Fatalf("truncated body = %v", err)
	}
	badMagic := clone()
	badMagic[0] = 'X'
	if _, err := OpenBytes(badMagic); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic = %v", err)
	}
	badVer := clone()
	binary.LittleEndian.PutUint32(badVer[8:12], 99)
	if _, err := OpenBytes(badVer); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("bad version = %v", err)
	}

	// Bit-flip in FileSize (without re-signing) MUST fail as ErrChecksumMismatch, NOT bare ErrTooLarge.
	flipSize := clone()
	binary.LittleEndian.PutUint64(flipSize[80:88], math.MaxUint64)
	if _, err := DecodeHeader(flipSize[:HeaderSize]); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bit-flipped FileSize = %v, want ErrCorruptStats+ErrChecksumMismatch", err)
	}

	// Body checksum corruption.
	badBody := clone()
	badBody[SectionAlign] ^= 0x01
	if _, err := OpenBytes(badBody); !errors.Is(err, ErrCorruptStats) || !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bad body hash = %v", err)
	}

	// 32-bit platform limit check via decodeHeaderWithLimit.
	if _, err := decodeHeaderWithLimit(validRaw[:HeaderSize], SectionAlign); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("decodeHeaderWithLimit = %v, want ErrTooLarge", err)
	}

	// Resigned structural corruptions.
	sec0Off := int(binary.LittleEndian.Uint64(validRaw[headerSectionsOff : headerSectionsOff+8]))
	sec1Off := int(binary.LittleEndian.Uint64(validRaw[headerSectionsOff+16 : headerSectionsOff+24]))

	cases := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{
			name: "unknown header flags",
			mutate: func(img []byte) {
				f := binary.LittleEndian.Uint32(img[12:16])
				binary.LittleEndian.PutUint32(img[12:16], f|0x80)
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero Reserved0",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[120:128], 1)
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero Reserved1",
			mutate: func(img []byte) {
				img[200] = 1
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero header page padding",
			mutate: func(img []byte) {
				img[HeaderSize+10] = 0xAA
			},
			want: ErrCorruptStats,
		},
		{
			name: "non-zero trailing file padding",
			mutate: func(img []byte) {
				img[len(img)-1] = 0x55
			},
			want: ErrCorruptStats,
		},
		{
			name: "AvgDocLenBits negative zero mismatch",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[104:112], math.Float64bits(math.Copysign(0, -1)))
			},
			want: ErrCorruptStats,
		},
		{
			name: "MaxDF mismatch",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[112:120], 11)
			},
			want: ErrCorruptStats,
		},
		{
			name: "FlagDenseTermIDs cleared when dense",
			mutate: func(img []byte) {
				f := binary.LittleEndian.Uint32(img[12:16])
				binary.LittleEndian.PutUint32(img[12:16], f&^FlagDenseTermIDs)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 non-zero record reserved field",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec0Off+32+4:sec0Off+32+8], 1)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 record DF zero",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[sec0Off+32+8:sec0Off+32+16], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 0 unsorted TermIDs",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec0Off+32+16:sec0Off+32+20], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 duplicate EntryIdx",
			mutate: func(img []byte) {
				// Entry 1 points to EntryIdx 0 (same as Entry 0).
				binary.LittleEndian.PutUint32(img[sec1Off+32+16+12:sec1Off+32+16+16], 0)
				binary.LittleEndian.PutUint32(img[sec1Off+32+16+8:sec1Off+32+16+12], 0)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 mismatched TermID",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint32(img[sec1Off+32+8:sec1Off+32+12], 99)
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 invalid UTF-8 in term blob",
			mutate: func(img []byte) {
				blobStart := sec1Off + 32 + 3*16
				img[blobStart] = 0xff
			},
			want: ErrCorruptStats,
		},
		{
			name: "Section 1 unsorted terms",
			mutate: func(img []byte) {
				// Overwrite "alpha" with "zzzzz" so entry 0 > entry 1 ("beta").
				blobStart := sec1Off + 32 + 3*16
				copy(img[blobStart:blobStart+5], "zzzzz")
			},
			want: ErrCorruptStats,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			img := clone()
			tc.mutate(img)
			resignVLXSImage(img)
			if _, err := OpenBytes(img); !errors.Is(err, tc.want) {
				t.Fatalf("OpenBytes(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestConcurrentReadersAndIdempotentClose(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent.vlxs")

	b, _ := NewBuilder(BuilderConfig{BaseGen: 33, LiveDocCount: 500, LiveTotalDocLen: 15000})
	for i := 0; i < 64; i++ {
		_ = b.AddTerm(fmt.Sprintf("item_%03d", i), uint64(1+i))
	}
	if _, err := b.WriteFile(path); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	sf, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	db, _ := delta.NewBuilder(33, 1, delta.BuilderConfig{MinOrdinal: 2000})
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 4444,
		TokenCount: 30,
		Terms:      []delta.TermFreq{{Term: "item_001", TF: 2}, {Term: "extra_term", TF: 1}},
	})
	dBytes, _, _ := db.BuildBytes()
	st, err := delta.OpenStackBytes([][]byte{dBytes})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	ov, err := NewOverlay(sf, st, OverlayOptions{})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			dst := make([]float64, 4)
			tfs := []uint32{1, 2, 3, 4}
			dls := []uint32{10, 20, 30, 40}
			for iter := 0; iter < 500; iter++ {
				tid := uint32((id + iter) % 64)
				_ = sf.DF(tid)
				_ = sf.IDF(tid)
				_ = sf.BM25Score(2, 20, tid, DefaultBM25K1, DefaultBM25B)
				_ = sf.BM25ScoreBatch(tfs, dls, tid, DefaultBM25K1, DefaultBM25B, dst)
				_ = sf.DFByTerm("item_010")
				_, _ = sf.LookupTermID("item_010")
				_ = sf.WithFaultGuard(func() error {
					_ = sf.DF(tid)
					return nil
				})

				_ = ov.DF(tid)
				_ = ov.IDF(tid)
				_ = ov.BM25Score(2, 20, tid, DefaultBM25K1, DefaultBM25B)
				_ = ov.BM25ScoreBatch(tfs, dls, tid, DefaultBM25K1, DefaultBM25B, dst)
				_ = ov.DFByTerm("extra_term")
				_, _ = ov.LookupTermID("extra_term")
				_ = ov.WithFaultGuard(func() error {
					_ = ov.DF(tid)
					return nil
				})
			}
		}(g)
	}

	// Concurrent closers race with readers (idempotent Close must drain cleanly).
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = ov.Close()
			_ = sf.Close()
		}()
	}

	close(start)
	wg.Wait()

	// Post-close idempotency and fail-closed verification.
	if !ov.Closed() || !sf.Closed() {
		t.Fatal("expected Closed() == true after Close")
	}
	if err := ov.Close(); err != nil {
		t.Fatalf("second ov.Close: %v", err)
	}
	if err := sf.Close(); err != nil {
		t.Fatalf("second sf.Close: %v", err)
	}
	if sf.DF(0) != 0 || sf.DFByTerm("item_000") != 0 || ov.DF(0) != 0 || ov.DFByTerm("extra_term") != 0 {
		t.Fatal("closed readers returned non-zero DF")
	}
	if err := sf.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed sf.WithFaultGuard = %v, want ErrClosed", err)
	}
	if err := sf.VerifyIntegrity(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed sf.VerifyIntegrity = %v, want ErrClosed", err)
	}
	if err := ov.WithFaultGuard(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed ov.WithFaultGuard = %v, want ErrClosed", err)
	}
	if _, err := ov.Materialize(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed ov.Materialize = %v, want ErrClosed", err)
	}

	// Nil receivers fail safe.
	var nilSF *StatsFile
	var nilOV *StatsOverlay
	if !nilSF.Closed() || nilSF.Close() != nil || nilSF.DF(0) != 0 || nilSF.IDF(0) != 0 ||
		nilSF.RSJIDF(0) != 0 || nilSF.BM25Score(1, 10, 0, 1.2, 0.75) != 0 ||
		nilSF.BM25BoostedScore(1, 10, 0, 1, 1.2, 0.75) != 0 || nilSF.BM25PlusScore(1, 10, 0, 1.2, 0.75, 1) != 0 ||
		nilSF.LiveDocCount() != 0 || nilSF.LiveTotalDocLen() != 0 || nilSF.AvgDocLen() != 0 ||
		nilSF.VocabSize() != 0 || nilSF.MaxDF() != 0 || nilSF.BaseGen() != 0 || nilSF.DeltaSeq() != 0 ||
		nilSF.Header() != (Header{}) {
		t.Fatal("nil StatsFile did not fail safe")
	}
	if !nilOV.Closed() || nilOV.Close() != nil || nilOV.DF(0) != 0 || nilOV.IDF(0) != 0 ||
		nilOV.RSJIDF(0) != 0 || nilOV.BM25Score(1, 10, 0, 1.2, 0.75) != 0 ||
		nilOV.BM25BoostedScore(1, 10, 0, 1, 1.2, 0.75) != 0 || nilOV.BM25PlusScore(1, 10, 0, 1.2, 0.75, 1) != 0 ||
		nilOV.LiveDocCount() != 0 || nilOV.LiveTotalDocLen() != 0 || nilOV.AvgDocLen() != 0 ||
		nilOV.VocabSize() != 0 || nilOV.OverrideCount() != 0 || nilOV.BaseGen() != 0 || nilOV.DeltaSeq() != 0 ||
		nilOV.BaseDocCount() != 0 || nilOV.ShadowedBaseDocCount() != 0 || nilOV.LiveDeltaDocCount() != 0 ||
		nilOV.IDFByTerm("a") != 0 || nilOV.BM25ScoreByTerm(1, 10, "a", 1.2, 0.75) != 0 ||
		nilOV.BM25PlusScoreByTerm(1, 10, "a", 1.2, 0.75, 1) != 0 {
		t.Fatal("nil StatsOverlay did not fail safe")
	}
	if out := nilSF.BM25ScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25ScoreBatch failed")
	}
	if out := nilSF.BM25PlusScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, 1, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25PlusScoreBatch failed")
	}
	if out := nilSF.BM25ScoreBatchByTerm([]uint32{1}, []uint32{10}, "a", 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsFile BM25ScoreBatchByTerm failed")
	}
	if out := nilOV.BM25ScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25ScoreBatch failed")
	}
	if out := nilOV.BM25PlusScoreBatch([]uint32{1}, []uint32{10}, 0, 1.2, 0.75, 1, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25PlusScoreBatch failed")
	}
	if out := nilOV.BM25ScoreBatchByTerm([]uint32{1}, []uint32{10}, "a", 1.2, 0.75, nil); len(out) != 1 || out[0] != 0 {
		t.Fatal("nil StatsOverlay BM25ScoreBatchByTerm failed")
	}
}

func TestExtendedAPICoverageAndEdgeCases(t *testing.T) {
	// 1. Exercise StatsFile & StatsOverlay scoring variants, Header, early stop iterators, BuildBytes, WithPanicOnFault(false).
	b, err := NewBuilder(BuilderConfig{BaseGen: 55, LiveDocCount: 100, LiveTotalDocLen: 2000})
	if err != nil {
		t.Fatalf("NewBuilder: %v", err)
	}
	_ = b.AddTerm("alpha", 10)
	_ = b.AddTerm("beta", 40)
	_ = b.AddTerm("gamma", 80)
	if b.VocabSize() != 3 {
		t.Fatalf("VocabSize = %d, want 3", b.VocabSize())
	}
	raw, _, err := b.BuildBytes()
	if err != nil {
		t.Fatalf("BuildBytes: %v", err)
	}
	sf, err := OpenBytes(raw, WithPanicOnFault(false))
	if err != nil {
		t.Fatalf("OpenBytes(WithPanicOnFault(false)): %v", err)
	}
	defer func() { _ = sf.Close() }()

	if err := sf.VerifyIntegrity(); err != nil {
		t.Fatalf("VerifyIntegrity(panicOnFault=false): %v", err)
	}
	if err := sf.WithFaultGuard(nil); err != nil {
		t.Fatalf("sf.WithFaultGuard(nil): %v", err)
	}
	hdr := sf.Header()
	if hdr.BaseGen != 55 || hdr.LiveDocCount != 100 || hdr.VocabSize != 3 {
		t.Fatalf("Header mismatch: %+v", hdr)
	}

	// RSJIDF, BM25BoostedScore, BM25PlusScoreBatch on StatsFile.
	if sf.RSJIDF(0) <= 0 || sf.RSJIDF(2) >= 0 {
		t.Fatalf("RSJIDF signs unexpected: rare=%v common=%v", sf.RSJIDF(0), sf.RSJIDF(2))
	}
	if got, want := sf.BM25BoostedScore(2, 20, 0, 1.5, 1.2, 0.75), BM25Boosted(2, 20, sf.IDF(0), 20, 1.5, 1.2, 0.75); math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("BM25BoostedScore mismatch: %v vs %v", got, want)
	}
	tfs := []uint32{1, 3}
	dls := []uint32{15, 30}
	pBatch := sf.BM25PlusScoreBatch(tfs, dls, 0, 1.2, 0.75, 1.0, nil)
	for i := range tfs {
		if want := sf.BM25PlusScore(tfs[i], dls[i], 0, 1.2, 0.75, 1.0); math.Float64bits(pBatch[i]) != math.Float64bits(want) {
			t.Fatalf("sf.BM25PlusScoreBatch[%d] mismatch", i)
		}
	}

	// Early stop in ForEachTermStat & ForEachTerm, plus out-of-bounds TermStatAt / TermAt.
	seen := 0
	sf.ForEachTermStat(func(uint32, uint64) bool {
		seen++
		return false
	})
	if seen != 1 {
		t.Fatalf("ForEachTermStat early stop visited %d, want 1", seen)
	}
	seen = 0
	sf.ForEachTerm(func([]byte, uint32, uint64) bool {
		seen++
		return false
	})
	if seen != 1 {
		t.Fatalf("ForEachTerm early stop visited %d, want 1", seen)
	}
	if _, _, ok := sf.TermStatAt(99); ok {
		t.Fatal("TermStatAt(99) expected false")
	}
	if _, _, _, ok := sf.TermAt(99); ok {
		t.Fatal("TermAt(99) expected false")
	}

	// Overlay scoring variants, BuildBytes, BaseGen, OverrideCount, WithFaultGuard(nil).
	db, _ := delta.NewBuilder(55, 1, delta.BuilderConfig{MinOrdinal: 500})
	_ = db.AddDoc(delta.DeltaDocInput{
		ExternalID: 9001,
		TokenCount: 20,
		Terms:      []delta.TermFreq{{Term: "alpha", TF: 1}, {Term: "omega", TF: 2}},
	})
	dBytes, _, _ := db.BuildBytes()
	st, err := delta.OpenStackBytes([][]byte{dBytes})
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}
	defer func() { _ = st.Close() }()

	ov, err := NewOverlay(sf, st, OverlayOptions{})
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer func() { _ = ov.Close() }()

	if ov.BaseGen() != 55 || ov.OverrideCount() != 2 {
		t.Fatalf("ov metadata mismatch: baseGen=%d overrides=%d", ov.BaseGen(), ov.OverrideCount())
	}
	if err := ov.WithFaultGuard(nil); err != nil {
		t.Fatalf("ov.WithFaultGuard(nil): %v", err)
	}
	if ov.RSJIDF(0) <= 0 || ov.RSJIDF(2) >= 0 {
		t.Fatal("ov.RSJIDF sign mismatch")
	}
	if got, want := ov.BM25BoostedScore(2, 20, 0, 2.0, 1.2, 0.75), BM25Boosted(2, 20, ov.IDF(0), ov.AvgDocLen(), 2.0, 1.2, 0.75); math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("ov.BM25BoostedScore mismatch")
	}
	ovPlus := ov.BM25PlusScoreBatch(tfs, dls, 0, 1.2, 0.75, 1.0, nil)
	ovByTerm := ov.BM25ScoreBatchByTerm(tfs, dls, "alpha", 1.2, 0.75, nil)
	for i := range tfs {
		if want := ov.BM25PlusScoreByTerm(tfs[i], dls[i], "alpha", 1.2, 0.75, 1.0); math.Float64bits(ovPlus[i]) != math.Float64bits(want) {
			t.Fatalf("ov.BM25PlusScoreBatch[%d] mismatch", i)
		}
		if want := ov.BM25ScoreByTerm(tfs[i], dls[i], "alpha", 1.2, 0.75); math.Float64bits(ovByTerm[i]) != math.Float64bits(want) {
			t.Fatalf("ov.BM25ScoreBatchByTerm[%d] mismatch", i)
		}
	}
	ovBytes, ovSum, err := ov.BuildBytes()
	if err != nil || ovSum.VocabSize != 4 || ovSum.DocCount != 101 || len(ovBytes) == 0 {
		t.Fatalf("ov.BuildBytes failed: sum=%+v err=%v", ovSum, err)
	}

	// 2. Base with 0 total tokens + shadowed base ordinal (no DocLens needed when baseTotalDocLen == 0).
	dZero, _ := delta.NewBuilder(60, 1, delta.BuilderConfig{MinOrdinal: 500})
	_ = dZero.ShadowBaseOrdinal(1)
	dZeroBytes, _, _ := dZero.BuildBytes()
	stZero, _ := delta.OpenStackBytes([][]byte{dZeroBytes})
	defer func() { _ = stZero.Close() }()

	sfZero, err := BuildCombined(BaseCorpusStats{BaseGen: 60, DocCount: 3, TotalDocLen: 0}, stZero)
	if err != nil {
		t.Fatalf("BuildCombined zero-len base: %v", err)
	}
	if sfZero.LiveDocCount() != 2 || sfZero.LiveTotalDocLen() != 0 {
		t.Fatalf("zero-len base reconciled mismatch: N=%d DL=%d", sfZero.LiveDocCount(), sfZero.LiveTotalDocLen())
	}
	_ = sfZero.Close()

	// Out-of-bounds shadowed base ordinal on zero-len base fails closed.
	if _, err := BuildCombined(BaseCorpusStats{BaseGen: 60, DocCount: 1, TotalDocLen: 0}, stZero); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("out-of-bounds zero-len base err = %v, want ErrInvalidStats", err)
	}

	// 3. Explicit AddTermID & AddTermWithID validation paths.
	bNum, _ := NewBuilder(BuilderConfig{LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bNum.AddTermID(1, 2)
	if err := bNum.AddTermID(1, 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate AddTermID err = %v", err)
	}
	if err := bNum.AddTermID(2, 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df AddTermID err = %v", err)
	}
	if err := bNum.AddTermID(2, 6); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("df > N AddTermID err = %v", err)
	}
	if err := bNum.AddTerm("a", 1); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("mix AddTerm into AddTermID err = %v", err)
	}

	bExp, _ := NewBuilder(BuilderConfig{LiveDocCount: 5, LiveTotalDocLen: 50})
	_ = bExp.AddTermWithID(1, "alpha", 2)
	if err := bExp.AddTermWithID(1, "beta", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate ID AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "alpha", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("duplicate term AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "", 2); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("empty term AddTermWithID err = %v", err)
	}
	if err := bExp.AddTermWithID(2, "beta", 0); !errors.Is(err, ErrInvalidStats) {
		t.Fatalf("zero df AddTermWithID err = %v", err)
	}

	// 4. mapDeltaErr & mapStoreIOErr coverage.
	if !errors.Is(mapDeltaErr(delta.ErrFault), ErrFault) ||
		!errors.Is(mapDeltaErr(delta.ErrClosed), ErrClosed) ||
		!errors.Is(mapDeltaErr(delta.ErrCorruptDelta), ErrCorruptStats) ||
		!errors.Is(mapDeltaErr(delta.ErrTooLarge), ErrTooLarge) {
		t.Fatal("mapDeltaErr sentinel mapping failed")
	}

	// 5. Additional header & section corruption invariants.
	extraCorrupt := []struct {
		name   string
		mutate func([]byte)
	}{
		{
			name: "provenance shadowed > base",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[64:72], 999)
			},
		},
		{
			name: "provenance sum != liveDocCount",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[72:80], 5)
			},
		},
		{
			name: "maxDF exceeds liveDocCount",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[112:120], 999)
			},
		},
		{
			name: "misaligned section 0 offset",
			mutate: func(img []byte) {
				binary.LittleEndian.PutUint64(img[headerSectionsOff:headerSectionsOff+8], SectionAlign+16)
			},
		},
		{
			name: "section 0 bad record size",
			mutate: func(img []byte) {
				sec0 := int(binary.LittleEndian.Uint64(img[headerSectionsOff : headerSectionsOff+8]))
				binary.LittleEndian.PutUint32(img[sec0+4:sec0+8], 8)
			},
		},
		{
			name: "section 0 non-zero sub-header reserved",
			mutate: func(img []byte) {
				sec0 := int(binary.LittleEndian.Uint64(img[headerSectionsOff : headerSectionsOff+8]))
				img[sec0+10] = 1
			},
		},
		{
			name: "section 1 bad entry size",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+4:sec1+8], 8)
			},
		},
		{
			name: "section 1 non-zero sub-header reserved",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				img[sec1+20] = 1
			},
		},
		{
			name: "section 1 entry empty term",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32+4:sec1+32+8], 0)
			},
		},
		{
			name: "section 1 non-contiguous TermOff",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32:sec1+36], 1)
			},
		},
		{
			name: "section 1 out-of-range EntryIdx",
			mutate: func(img []byte) {
				sec1 := int(binary.LittleEndian.Uint64(img[headerSectionsOff+16 : headerSectionsOff+24]))
				binary.LittleEndian.PutUint32(img[sec1+32+12:sec1+32+16], 99)
			},
		},
	}
	for _, tc := range extraCorrupt {
		t.Run(tc.name, func(t *testing.T) {
			cp := make([]byte, len(raw))
			copy(cp, raw)
			tc.mutate(cp)
			resignVLXSImage(cp)
			if _, err := OpenBytes(cp); !errors.Is(err, ErrCorruptStats) {
				t.Fatalf("OpenBytes(%s) = %v, want ErrCorruptStats", tc.name, err)
			}
		})
	}
}

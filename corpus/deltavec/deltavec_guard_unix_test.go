//go:build unix

package deltavec

import (
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/internal/filterset"
	"golang.org/x/sys/unix"
)

func assertStackCloseDoesNotHang(t *testing.T, st *delta.DeltaStack) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- st.Close()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("DeltaStack.Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("DeltaStack.Close hung after fault (pin leak)")
	}
}

type guardedMapping struct {
	fullBuf   []byte
	bodyStart int
	bodyEnd   int
	imgSlice  []byte
}

func mapBetweenProtNoneGuards(t *testing.T, raw []byte) guardedMapping {
	t.Helper()
	pageSize := os.Getpagesize()
	dataPages := ((len(raw) + pageSize - 1) / pageSize) * pageSize
	total := pageSize + dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, total, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	// Place VDELTA01 image flush against trailing PROT_NONE guard page so any
	// 1-byte SIMD over-read triggers an immediate fault!
	end := pageSize + dataPages
	start := end - len(raw)
	copy(buf[start:end], raw)

	if err := unix.Mprotect(buf[:pageSize], unix.PROT_NONE); err != nil {
		_ = unix.Munmap(buf)
		t.Fatalf("Mprotect leading guard: %v", err)
	}
	if err := unix.Mprotect(buf[pageSize:end], unix.PROT_READ); err != nil {
		_ = unix.Munmap(buf)
		t.Fatalf("Mprotect body PROT_READ: %v", err)
	}
	if err := unix.Mprotect(buf[end:total], unix.PROT_NONE); err != nil {
		_ = unix.Munmap(buf)
		t.Fatalf("Mprotect trailing guard: %v", err)
	}
	return guardedMapping{
		fullBuf:   buf,
		bodyStart: pageSize,
		bodyEnd:   end,
		imgSlice:  buf[start:end:end],
	}
}

func TestSearchProtNoneGuardPagesNoOverreadAndFaultRecovery(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261214, 15))

	// 1. Verify ZERO SIMD over-reads across non-multiple-of-16 dimensions flush
	// against a trailing PROT_NONE guard page for BOTH QuantFloat32 and QuantSQ8.
	for _, quant := range []delta.QuantKind{delta.QuantFloat32, delta.QuantSQ8} {
		for _, dim := range []int{1, 3, 7, 15, 16, 17, 31, 33, 127, 1024} {
			raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
				MinOrdinal: 10,
				VectorDim:  uint16(dim),
				QuantKind:  quant,
			}, func(b *delta.Builder) {
				for i := 0; i < 8; i++ {
					_ = b.AddDoc(delta.DeltaDocInput{
						ExternalID: uint64(1 + i),
						Vector:     makeRandVec(rng, dim),
					})
				}
			})
			gm := mapBetweenProtNoneGuards(t, raw)
			st, err := delta.OpenStackBytes([][]byte{gm.imgSlice}, delta.WithPanicOnFault(true))
			if err != nil {
				_ = unix.Munmap(gm.fullBuf)
				t.Fatalf("OpenStackBytes(%s, dim=%d): %v", quant, dim, err)
			}
			qVec := makeRandVec(rng, dim)
			sc := NewSearchScratch(dim, 4)
			for _, m := range allMetrics() {
				hits, err := SearchInto(st, &Query{Vector: qVec, TopK: 4, Metric: m}, sc)
				if err != nil || len(hits) != 4 {
					_ = st.Close()
					_ = unix.Munmap(gm.fullBuf)
					t.Fatalf("SearchInto(%s, dim=%d, %s): len=%d err=%v", quant, dim, m, len(hits), err)
				}
			}
			assertStackCloseDoesNotHang(t, st)
			_ = unix.Munmap(gm.fullBuf)
		}
	}

	// 2. Build a 3-segment SQ8 stack mapped between PROT_NONE guard pages and
	// verify fault recovery on segment 2 (innermost), segment 1 (middle), and
	// segment 0 (outermost) returns single-wrapped delta.ErrFault with zero pin leaks!
	const dim = 64
	raw0 := buildDeltaBytes(t, 31, 1, delta.BuilderConfig{
		SourceTag:  "guard-stack",
		MinOrdinal: 1000,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 16; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(100 + i), Vector: makeRandVec(rng, dim)})
		}
	})
	raw1 := buildDeltaBytes(t, 31, 2, delta.BuilderConfig{
		SourceTag:  "guard-stack",
		MinOrdinal: 2000,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 16; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(200 + i), Vector: makeRandVec(rng, dim)})
		}
	})
	raw2 := buildDeltaBytes(t, 31, 3, delta.BuilderConfig{
		SourceTag:  "guard-stack",
		MinOrdinal: 3000,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < 16; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(300 + i), Vector: makeRandVec(rng, dim)})
		}
	})

	gm0 := mapBetweenProtNoneGuards(t, raw0)
	defer func() { _ = unix.Munmap(gm0.fullBuf) }()
	gm1 := mapBetweenProtNoneGuards(t, raw1)
	defer func() { _ = unix.Munmap(gm1.fullBuf) }()
	gm2 := mapBetweenProtNoneGuards(t, raw2)
	defer func() { _ = unix.Munmap(gm2.fullBuf) }()

	st, err := delta.OpenStackBytes(
		[][]byte{gm0.imgSlice, gm1.imgSlice, gm2.imgSlice},
		delta.WithExpectedBaseGen(31),
		delta.WithPanicOnFault(true),
	)
	if err != nil {
		t.Fatalf("OpenStackBytes 3-seg: %v", err)
	}

	qVec := makeRandVec(rng, dim)
	sc := NewSearchScratch(dim, 10)
	if hits, err := SearchInto(st, &Query{Vector: qVec, TopK: 10, Metric: MetricCosine}, sc); err != nil || len(hits) != 10 {
		t.Fatalf("non-fault guarded SearchInto: len=%d err=%v", len(hits), err)
	}

	checkErrFault := func(label string, err error) {
		t.Helper()
		if !errors.Is(err, delta.ErrFault) {
			t.Fatalf("%s err = %v, want delta.ErrFault", label, err)
		}
	}

	// Revoke seg2 -> Search, SearchInto, and LiveVectorCount return delta.ErrFault.
	if err := unix.Mprotect(gm2.fullBuf[gm2.bodyStart:gm2.bodyEnd], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg2: %v", err)
	}
	_, err = SearchInto(st, &Query{Vector: qVec, TopK: 10, Metric: MetricCosine}, sc)
	checkErrFault("seg2-SearchInto-Cosine", err)
	_, err = Search(st, &Query{Vector: qVec, TopK: 10, Metric: MetricL2})
	checkErrFault("seg2-Search-L2", err)
	_, err = LiveVectorCount(st)
	checkErrFault("seg2-LiveVectorCount", err)

	// Revoke seg1 -> SearchInto returns delta.ErrFault.
	if err := unix.Mprotect(gm1.fullBuf[gm1.bodyStart:gm1.bodyEnd], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg1: %v", err)
	}
	_, err = SearchInto(st, &Query{Vector: qVec, TopK: 10, Metric: MetricDot}, sc)
	checkErrFault("seg1-SearchInto-Dot", err)

	// Revoke seg0 -> SearchInto returns delta.ErrFault; MergeBaseAndDeltaTopKInto
	// runs inside DeltaStack.WithFaultGuard without SIGBUS or pin leaks.
	if err := unix.Mprotect(gm0.fullBuf[gm0.bodyStart:gm0.bodyEnd], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect seg0: %v", err)
	}
	_, err = SearchInto(st, &Query{Vector: qVec, TopK: 10, Metric: MetricInnerProduct}, sc)
	checkErrFault("seg0-SearchInto-IP", err)

	baseHits := []BaseHit{{BaseOrdinal: 1, ExternalID: 999, Score: 0.25}}
	deltaHits := []DeltaHit{{GlobalOrdinal: 3000, ExternalID: 300, Score: 0.10, DeltaIndex: 2, LocalOrdinal: 0, DeltaSeq: 3, HasLocation: true}}
	if merged, mErr := MergeBaseAndDeltaTopKInto(st, baseHits, deltaHits, MetricCosine, 5, sc); mErr != nil && !errors.Is(mErr, delta.ErrFault) {
		t.Fatalf("MergeBaseAndDeltaTopKInto on PROT_NONE stack returned unexpected error: %v", mErr)
	} else if mErr == nil && len(merged) != 2 {
		t.Fatalf("MergeBaseAndDeltaTopKInto on PROT_NONE stack returned %d hits, want 2", len(merged))
	}

	// Zero pin leaks across all nested fault guards: Close completes promptly.
	assertStackCloseDoesNotHang(t, st)
}

func TestFilterPushdownSkipsProtNoneVectorPage(t *testing.T) {
	// Construct a segment large enough that Section 4 vector data spans multiple
	// OS pages, then PROT_NONE ONLY the final vector data page. Filtering out
	// documents whose vectors sit on the faulted page must SUCCEED with zero
	// faults, proving zero wasted vector reads on filtered-out documents!
	pageSize := os.Getpagesize()
	const dim = 1024
	numDocs := (pageSize*4)/dim + 16 // >= 4 pages of SQ8 vector payload
	rng := rand.New(rand.NewPCG(777, 888))

	raw := buildDeltaBytes(t, 1, 1, delta.BuilderConfig{
		MinOrdinal: 100,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	}, func(b *delta.Builder) {
		for i := 0; i < numDocs; i++ {
			_ = b.AddDoc(delta.DeltaDocInput{
				ExternalID: uint64(1 + i),
				Vector:     makeRandVec(rng, dim),
			})
		}
	})
	gm := mapBetweenProtNoneGuards(t, raw)
	defer func() { _ = unix.Munmap(gm.fullBuf) }()

	st, err := delta.OpenStackBytes([][]byte{gm.imgSlice}, delta.WithPanicOnFault(true))
	if err != nil {
		t.Fatalf("OpenStackBytes: %v", err)
	}

	// Revoke ONLY the final page of the image (holds the last vectors' SQ8 codes;
	// Section 2 DocTable is near the start of the file, pages ahead).
	if err := unix.Mprotect(gm.fullBuf[gm.bodyEnd-pageSize:gm.bodyEnd], unix.PROT_NONE); err != nil {
		t.Fatalf("Mprotect last page PROT_NONE: %v", err)
	}

	qVec := makeRandVec(rng, dim)
	sc := NewSearchScratch(dim, 5)

	// Unfiltered search MUST hit the faulted final vector page and return delta.ErrFault.
	if _, err := SearchInto(st, &Query{Vector: qVec, TopK: 5, Metric: MetricCosine}, sc); !errors.Is(err, delta.ErrFault) {
		t.Fatalf("unfiltered search err = %v, want delta.ErrFault", err)
	}

	// Filtered search accepting ONLY the first 2 documents (whose vectors lie pages
	// before the faulted final page) MUST succeed without touching the faulted page!
	fs := filterset.New(uint32(100 + numDocs + 10))
	fs.Set(100)
	fs.Set(101)
	hits, err := SearchInto(st, &Query{
		Vector:    qVec,
		TopK:      5,
		Metric:    MetricCosine,
		FilterSet: fs,
	}, sc)
	if err != nil || len(hits) != 2 {
		t.Fatalf("filtered search skipping faulted vector page = (%d, %v), want (2, nil)", len(hits), err)
	}
	assertStackCloseDoesNotHang(t, st)
}

func TestSearchTruncatedMmapFileFaultRecovery(t *testing.T) {
	// Verify real file-backed mmap truncation (SIGBUS) returns delta.ErrFault
	// with zero pin leaks.
	dir := t.TempDir()
	path := filepath.Join(dir, "trunc.vdelta")
	const dim = 1024
	rng := rand.New(rand.NewPCG(99, 101))

	b, err := delta.NewBuilder(5, 1, delta.BuilderConfig{
		SourceTag:  "trunc-test",
		MinOrdinal: 10,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		if err := b.AddDoc(delta.DeltaDocInput{ExternalID: uint64(1 + i), Vector: makeRandVec(rng, dim)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.WriteFile(path); err != nil {
		t.Fatal(err)
	}

	st, err := delta.OpenStack([]string{path}, delta.WithExpectedBaseGen(5), delta.WithPanicOnFault(true))
	if err != nil {
		t.Fatal(err)
	}

	// Externally truncate backing file to 0 bytes -> subsequent mapped page
	// access raises SIGBUS, caught by DeltaStack.WithFaultGuard as delta.ErrFault.
	if err := os.Truncate(path, 0); err != nil {
		_ = st.Close()
		t.Fatalf("Truncate: %v", err)
	}

	qVec := makeRandVec(rng, dim)
	sc := NewSearchScratch(dim, 5)
	if _, err := SearchInto(st, &Query{Vector: qVec, TopK: 5, Metric: MetricCosine}, sc); !errors.Is(err, delta.ErrFault) {
		assertStackCloseDoesNotHang(t, st)
		t.Fatalf("truncated mmap SearchInto err = %v, want delta.ErrFault", err)
	}
	// MergeBaseAndDeltaTopKInto runs inside DeltaStack.WithFaultGuard against the
	// truncated mapping without crashing (SIGBUS) or leaking pins.
	if _, mErr := MergeBaseAndDeltaTopKInto(
		st,
		[]BaseHit{{BaseOrdinal: 0, ExternalID: 500, Score: 0.5}},
		[]DeltaHit{{GlobalOrdinal: 10, ExternalID: 1, Score: 0.1, DeltaIndex: 0, LocalOrdinal: 0, DeltaSeq: 1, HasLocation: true}},
		MetricCosine,
		5,
		sc,
	); mErr != nil && !errors.Is(mErr, delta.ErrFault) {
		assertStackCloseDoesNotHang(t, st)
		t.Fatalf("truncated mmap MergeBaseAndDeltaTopKInto err = %v", mErr)
	}
	assertStackCloseDoesNotHang(t, st)
}

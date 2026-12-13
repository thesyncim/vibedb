//go:build unix

package colbert

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

func mapGuardedReadOnly(t *testing.T, src []byte) ([]byte, func()) {
	t.Helper()
	pageSize := os.Getpagesize()
	dataPages := ((len(src) + pageSize - 1) / pageSize) * pageSize
	if dataPages == 0 {
		dataPages = pageSize
	}
	total := dataPages + pageSize
	buf, err := unix.Mmap(-1, 0, total, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatalf("Mmap: %v", err)
	}
	start := dataPages - len(src)
	copy(buf[start:dataPages], src)
	if err := unix.Mprotect(buf[:dataPages], unix.PROT_READ); err != nil {
		_ = unix.Munmap(buf)
		t.Fatalf("Mprotect PROT_READ: %v", err)
	}
	if err := unix.Mprotect(buf[dataPages:total], unix.PROT_NONE); err != nil {
		_ = unix.Munmap(buf)
		t.Fatalf("Mprotect PROT_NONE: %v", err)
	}
	return buf[start:dataPages:dataPages], func() { _ = unix.Munmap(buf) }
}

func runColBERTGuardCase(t *testing.T, dir string, cfg Config, numDocs, toksPerDoc int) {
	t.Helper()
	rng := rand.New(rand.NewSource(int64(8000 + cfg.Dim*10 + int(cfg.Quantization))))
	idx, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	extIDs := make([]uint64, numDocs)
	for i := 0; i < numDocs; i++ {
		extIDs[i] = uint64(i + 1)
		nTok := toksPerDoc
		if nTok <= 0 {
			nTok = 7 + (i % 5)
		}
		if err := idx.Insert(extIDs[i], makeRandomTokens(rng, nTok, cfg.Dim)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}

	p := filepath.Join(dir, fmt.Sprintf("guard_d%d_q%d_n%d.vcolb2", cfg.Dim, cfg.Quantization, numDocs))
	if err := SealV2(p, idx); err != nil {
		t.Fatalf("SealV2: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	guardedContainer, unmapContainer := mapGuardedReadOnly(t, raw)
	defer unmapContainer()

	reg, err := storeio.NewReadOnlyRegionFromBytes(guardedContainer)
	if err != nil {
		t.Fatalf("NewReadOnlyRegionFromBytes: %v", err)
	}
	sealed, err := openSealedV2FromRegion(reg, WithVerifyFullSHA256(true))
	if err != nil {
		t.Fatalf("openSealedV2FromRegion: %v", err)
	}
	defer func() { _ = sealed.Close() }()

	_, secData, _ := sealed.container.Section(vcolbSecTokenData)
	_, secMeta, _ := sealed.container.Section(vcolbSecTokenMeta)
	if len(secData) > 0 {
		gData, unmapData := mapGuardedReadOnly(t, secData)
		defer unmapData()
		switch cfg.Quantization {
		case QuantBinary:
			sealed.binPlanes = gData
		case QuantSQ8:
			sealed.sq8Codes = gData
		case Quant2Bit:
			sealed.q2Planes = gData
		case QuantF32:
			v, err := storeio.ViewFloat32(gData)
			if err != nil {
				t.Fatalf("ViewFloat32: %v", err)
			}
			sealed.f32Tokens = v
		}
	}
	if len(secMeta) > 0 {
		gMeta, unmapMeta := mapGuardedReadOnly(t, secMeta)
		defer unmapMeta()
		switch cfg.Quantization {
		case QuantBinary:
			v, err := storeio.ViewFloat32(gMeta)
			if err != nil {
				t.Fatalf("ViewFloat32(binScale): %v", err)
			}
			sealed.binScale = v
		case QuantSQ8:
			v, err := storeio.ViewRecords[SQ8Meta](gMeta)
			if err != nil {
				t.Fatalf("ViewRecords[SQ8Meta]: %v", err)
			}
			sealed.sq8Meta = v
		case Quant2Bit:
			v, err := storeio.ViewRecords[Q2Meta](gMeta)
			if err != nil {
				t.Fatalf("ViewRecords[Q2Meta]: %v", err)
			}
			sealed.q2Meta = v
		}
	}

	q := makeRandomTokens(rng, 9, cfg.Dim)
	sc := NewSearchScratch()
	lastOrd := uint32(numDocs - 1)
	wantScore, _, err := idx.ScoreDoc(q, extIDs[lastOrd], NewSearchScratch())
	if err != nil {
		t.Fatalf("idx.ScoreDoc: %v", err)
	}
	gotScore, ok, err := sealed.ScoreOrdinal(q, lastOrd, sc)
	if err != nil || !ok || math.Float32bits(gotScore) != math.Float32bits(wantScore) {
		t.Fatalf("boundary ScoreOrdinal(%d) mismatch: got=(%v,%v,%v) want=%v", lastOrd, gotScore, ok, err, wantScore)
	}

	ords := []uint32{0, 1, lastOrd}
	hits, err := sealed.RerankOrdinalsInto(q, ords, 3, sc)
	if err != nil || len(hits) != 3 {
		t.Fatalf("RerankOrdinalsInto under guard page: len=%d err=%v", len(hits), err)
	}
}

func TestSealedV2GuardPageNoOutOfBoundsRead(t *testing.T) {
	dir := t.TempDir()

	// Odd & non-multiple-of-16/32 dims (1, 15, 127, 130) across all 4 quant modes.
	for _, dim := range []int{1, 15, 127, 130} {
		for _, q := range []Quantization{QuantBinary, QuantSQ8, Quant2Bit, QuantF32} {
			t.Run(fmt.Sprintf("%s_dim%d", q.String(), dim), func(t *testing.T) {
				runColBERTGuardCase(t, dir, Config{Dim: dim, Quantization: q}, 16, 0)
			})
		}
	}

	// Exact 65536-byte (64 KiB) binary token slab (512 docs * 8 tokens * 16 bytes = 65536 bytes).
	t.Run("Binary_128_Exact64KiBSlab", func(t *testing.T) {
		runColBERTGuardCase(t, dir, Config{Dim: 128, Quantization: QuantBinary}, 512, 8)
	})
}

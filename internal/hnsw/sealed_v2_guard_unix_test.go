//go:build unix

package hnsw

import (
	"fmt"
	"math"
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

func runHNSWGuardCase(t *testing.T, dir string, cfg Config, numV int) {
	t.Helper()
	vecs := makeClusteredVectors(numV, cfg.Dim, 6, 0.2, 777+int64(cfg.Dim))
	query := makeClusteredVectors(1, cfg.Dim, 6, 0.2, 888+int64(cfg.Dim))[0]

	idx, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i, v := range vecs {
		if err := idx.Insert(uint64(i+1), v); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}

	p := filepath.Join(dir, fmt.Sprintf("guard_d%d_q%d_n%d.vhnsw2", cfg.Dim, cfg.Quantization, numV))
	if err := SealV2(p, idx); err != nil {
		t.Fatalf("SealV2: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// 1. Guard page flush against end of full container image.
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

	// 2. Also remap hot vector/meta/neighbor slabs flush against individual
	// PROT_NONE guard pages so byte len(slab) is literally PROT_NONE!
	if _, secSQ8, ok := sealed.container.Section(vhnswSecSQ8Vectors); ok && len(secSQ8) > 0 {
		g, unmap := mapGuardedReadOnly(t, secSQ8)
		defer unmap()
		sealed.store.sq8 = g
	}
	if _, secMeta, ok := sealed.container.Section(vhnswSecSQ8Meta); ok && len(secMeta) > 0 {
		g, unmap := mapGuardedReadOnly(t, secMeta)
		defer unmap()
		v, err := storeio.ViewRecords[sq8Meta](g)
		if err != nil {
			t.Fatalf("ViewRecords[sq8Meta]: %v", err)
		}
		sealed.store.meta = v
	}
	if _, secSQ4, ok := sealed.container.Section(vhnswSecSQ4Vectors); ok && len(secSQ4) > 0 {
		g, unmap := mapGuardedReadOnly(t, secSQ4)
		defer unmap()
		sealed.store.sq4 = g
	}
	if _, secF32, ok := sealed.container.Section(vhnswSecF32Vectors); ok && len(secF32) > 0 {
		g, unmap := mapGuardedReadOnly(t, secF32)
		defer unmap()
		v, err := storeio.ViewFloat32(g)
		if err != nil {
			t.Fatalf("ViewFloat32: %v", err)
		}
		sealed.store.f32 = v
	}
	if _, secL0, ok := sealed.container.Section(vhnswSecL0Neighbors); ok && len(secL0) > 0 {
		g, unmap := mapGuardedReadOnly(t, secL0)
		defer unmap()
		v, err := storeio.ViewUint32(g)
		if err != nil {
			t.Fatalf("ViewUint32(l0): %v", err)
		}
		sealed.l0Neighbors = v
	}

	k := 8
	if numV < k {
		k = numV
	}
	ef := 32
	want, err := idx.SearchInto(query, k, ef, nil)
	if err != nil {
		t.Fatalf("idx.SearchInto: %v", err)
	}
	got, err := sealed.SearchInto(query, k, ef, nil)
	if err != nil {
		t.Fatalf("sealed.SearchInto under guard page: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].ID || math.Float32bits(got[i].Distance) != math.Float32bits(want[i].Distance) {
			t.Fatalf("hit[%d] mismatch under guard page: got=%+v want=%+v", i, got[i], want[i])
		}
	}

	ords := []uint32{0, uint32(numV - 1)}
	outD := make([]float32, len(ords))
	outF := make([]bool, len(ords))
	if err := sealed.ScoreExactOrdinalsBatchWithScratch(query, ords, nil, outD, outF); err != nil {
		t.Fatalf("ScoreExactOrdinalsBatchWithScratch under guard page: %v", err)
	}
	if !outF[0] || !outF[1] {
		t.Fatalf("boundary ordinals not found: %v", outF)
	}
}

func TestSealedV2GuardPageNoOutOfBoundsRead(t *testing.T) {
	dir := t.TempDir()

	// Odd & non-multiple-of-16/32 dims (1, 15, 127, 130) across SQ8, SQ4, and F32!
	for _, dim := range []int{1, 15, 127, 130} {
		t.Run(fmt.Sprintf("SQ8_dim%d", dim), func(t *testing.T) {
			runHNSWGuardCase(t, dir, Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 8, EfConstruction: 32, EfSearch: 24, Seed: 1}, 32)
		})
		t.Run(fmt.Sprintf("SQ4_dim%d", dim), func(t *testing.T) {
			runHNSWGuardCase(t, dir, Config{Dim: dim, Metric: MetricCosine, Quantization: QuantSQ4, KeepFloat32: false, M: 8, EfConstruction: 32, EfSearch: 24, Seed: 2}, 32)
		})
		t.Run(fmt.Sprintf("F32_dim%d", dim), func(t *testing.T) {
			runHNSWGuardCase(t, dir, Config{Dim: dim, Metric: MetricL2, Quantization: QuantNone, M: 8, EfConstruction: 32, EfSearch: 24, Seed: 3}, 32)
		})
	}

	// Exact 65536-byte (64 KiB) SQ8 vector slab (512 vectors * 128 dims = 65536 bytes)
	// flush against PROT_NONE guard page (zero inter-section padding tail!).
	t.Run("SQ8_Exact64KiBSlab", func(t *testing.T) {
		runHNSWGuardCase(t, dir, Config{Dim: 128, Metric: MetricCosine, Quantization: QuantSQ8, KeepFloat32: false, M: 8, EfConstruction: 32, EfSearch: 24, Seed: 4}, 512)
	})
}

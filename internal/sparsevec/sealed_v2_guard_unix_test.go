//go:build unix

package sparsevec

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

func runSparseGuardCase(t *testing.T, dir string, cfg Config, numDocs, nnz int) {
	t.Helper()
	rng := rand.New(rand.NewSource(int64(9000 + numDocs*7 + int(cfg.Quantization))))
	idx, err := NewIndex(cfg)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	for i := 0; i < numDocs; i++ {
		if err := idx.Insert(uint64(i+1), makeRandomSparseVec(rng, cfg.Dim, nnz, false)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
	}

	p := filepath.Join(dir, fmt.Sprintf("guard_q%d_n%d_nnz%d.vspv2", cfg.Quantization, numDocs, nnz))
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

	if _, sec, ok := sealed.container.Section(vspvSecPostDocs); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		v, err := storeio.ViewUint32(g)
		if err != nil {
			t.Fatalf("ViewUint32(postDocs): %v", err)
		}
		sealed.postDocIDs = v
	}
	if _, sec, ok := sealed.container.Section(vspvSecPostW16); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		v, err := storeio.ViewUint16(g)
		if err != nil {
			t.Fatalf("ViewUint16(postW16): %v", err)
		}
		sealed.postW16 = v
	}
	if _, sec, ok := sealed.container.Section(vspvSecPostW8); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		sealed.postW8 = g
	}
	if _, sec, ok := sealed.container.Section(vspvSecBlkMaxDoc); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		v, err := storeio.ViewUint32(g)
		if err != nil {
			t.Fatalf("ViewUint32(blkMaxDoc): %v", err)
		}
		sealed.blkMaxDoc = v
	}
	if _, sec, ok := sealed.container.Section(vspvSecBlkMaxW); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		v, err := storeio.ViewFloat32(g)
		if err != nil {
			t.Fatalf("ViewFloat32(blkMaxW): %v", err)
		}
		sealed.blkMaxW = v
	}
	if _, sec, ok := sealed.container.Section(vspvSecBlkScale); ok && len(sec) > 0 {
		g, unmap := mapGuardedReadOnly(t, sec)
		defer unmap()
		v, err := storeio.ViewFloat32(g)
		if err != nil {
			t.Fatalf("ViewFloat32(blkScale): %v", err)
		}
		sealed.blkScale = v
	}

	firstTerm := sealed.terms[0].TermID
	lastTerm := sealed.terms[len(sealed.terms)-1].TermID
	q := SparseVec{
		Dim:     cfg.Dim,
		Indices: []uint32{firstTerm, lastTerm},
		Values:  []float32{1.5, 2.25},
	}
	if firstTerm == lastTerm {
		q.Indices = []uint32{firstTerm}
		q.Values = []float32{1.5}
	}

	want, err := idx.SearchInto(q, 10, nil, NewSearchScratch())
	if err != nil {
		t.Fatalf("idx.SearchInto: %v", err)
	}
	got, err := sealed.SearchInto(q, 10, nil, NewSearchScratch())
	if err != nil {
		t.Fatalf("sealed.SearchInto under guard page: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("len=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i].DocID != want[i].DocID || math.Float32bits(got[i].Score) != math.Float32bits(want[i].Score) {
			t.Fatalf("hit[%d] mismatch under guard page: got=%+v want=%+v", i, got[i], want[i])
		}
	}
}

func TestSealedV2GuardPageNoOutOfBoundsRead(t *testing.T) {
	dir := t.TempDir()

	// Odd & boundary doc counts (1, 15, 127, 130, 260) across QuantU16 and QuantU8.
	for _, numDocs := range []int{1, 15, 127, 130, 260} {
		for _, q := range []Quantization{QuantU16, QuantU8} {
			t.Run(fmt.Sprintf("%s_docs%d", q.String(), numDocs), func(t *testing.T) {
				runSparseGuardCase(t, dir, Config{Dim: 128, Quantization: q}, numDocs, 8)
			})
		}
	}

	// Exact 65536-byte (64 KiB) postDocIDs slab (1024 docs * 16 postings * 4 bytes = 65536 bytes).
	t.Run("U16_Exact64KiBPostingsSlab", func(t *testing.T) {
		runSparseGuardCase(t, dir, Config{Dim: 128, Quantization: QuantU16}, 1024, 16)
	})
}

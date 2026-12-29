//go:build !norepl

package main

import (
	"errors"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

func promotionRootFixture(t testing.TB, size int) (*os.File, storeio.InlineSuperblock) {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "root-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	table, err := durable.Create(f, durable.Options{PageSize: 4096, MaxPageSize: size})
	if err != nil {
		t.Fatal(err)
	}
	if err := table.Close(); err != nil {
		t.Fatal(err)
	}
	root, _, _, err := storeio.RecoverInlineStateRoot(f, 4096, make([]byte, size))
	if err != nil {
		t.Fatal(err)
	}
	return f, root
}
func TestPromotionRootScratch(t *testing.T) {
	for _, size := range []int{imageblock.Size, 2 * imageblock.Size} {
		f, root := promotionRootFixture(t, size)
		if err := verifyPromotionRoot(f, root); err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(0); err != nil {
			t.Fatal(err)
		}
		if err := verifyPromotionRoot(f, root); err == nil {
			t.Fatal("truncated image accepted")
		}
		root.State.MaxPageSize = ^uint32(0)
		if err := verifyPromotionRoot(f, root); !errors.Is(err, storeio.ErrSuperblockCorrupt) {
			t.Fatal(err)
		}
	}
}
func BenchmarkPromotionRoot(b *testing.B) {
	f, root := promotionRootFixture(b, imageblock.Size)
	b.ReportAllocs()
	for b.Loop() {
		if err := verifyPromotionRoot(f, root); err != nil {
			b.Fatal(err)
		}
	}
}

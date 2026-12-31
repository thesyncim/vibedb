package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
)

func TestPreparedWideBlockOwnership(t *testing.T) {
	// The encoder and input can immediately be used by another writer.
	// The previous output and its views live through their last reader.
	keys, wb := makeLogWideBatch(193, 1, -1, "")
	var first, next PreparedWideBlock
	var scratch WideBlockScratch
	if err := first.Prepare(keys, wb, nil, []int{3, 4}, 0, &scratch); err != nil {
		t.Fatal(err)
	}
	for _, view := range [][]byte{first.FirstKey(), first.LastKey(), first.Stripe(), first.blk.keyBlock, first.blk.skipMeta} {
		if len(view) == 0 || len(view) != cap(view) {
			t.Fatalf("unclipped block section len=%d cap=%d", len(view), cap(view))
		}
	}
	original := bytes.Clone(first.arena)
	var readers sync.WaitGroup
	readers.Go(func() {
		for range 24 {
			if !bytes.Equal(first.arena, original) {
				t.Error("another preparation mutated a live block")
				return
			}
		}
	})
	defer readers.Wait()
	clear(keys[0])
	clear(keys[len(keys)-1])
	wb.Cols[0].I64[0] = 123456
	for _, order := range [][]int{{3, 0}, {0}, {1, 4, 0}} {
		if err := next.Prepare(nil, wb, order, []int{3}, 500, &scratch); err != nil {
			t.Fatal(err)
		}
		if n, rows, err := columnbatch.ValidateWideStripe(next.Stripe()); err != nil || n != len(wb.Cols) || rows != wb.Rows {
			t.Fatalf("bad stripe for %v: %d columns %d rows %v", order, n, rows, err)
		}
		if _, err := storeio.OpenWideBlockSkipView(next.blk.skipMeta, len(wb.Cols)); err != nil {
			t.Fatal(err)
		}
		if binary.BigEndian.Uint64(next.FirstKey()) != 500 || binary.BigEndian.Uint64(next.LastKey()) != 500+uint64(wb.Rows-1) {
			t.Fatal("wrong clustered bounds")
		}
		if n := next.ResetBounded(cap(next.arena)); n == 0 || next.Rows() != 0 || next.Stripe() != nil {
			t.Fatalf("unexpected retained storage %d", n)
		}
		for _, col := range scratch.sort.sorted.Cols[:cap(scratch.sort.sorted.Cols)] {
			if col.Name != "" || col.Arena != nil {
				t.Fatal("retained a borrowed column name or byte arena")
			}
		}
	}
	if !bytes.Equal(first.arena, original) || binary.BigEndian.Uint64(first.FirstKey()) != 1 || binary.BigEndian.Uint64(first.LastKey()) != uint64(wb.Rows) {
		t.Fatal("input and scratch must be reusable independently of output")
	}

	if err := next.Prepare(nil, wb, []int{0}, nil, 500, &scratch); err != nil {
		t.Fatal(err)
	}
	if err := next.Prepare(nil, wb, []int{0}, nil, math.MaxUint64, &scratch); !errors.Is(err, storeio.ErrInvalidWrite) || next.Rows() != 0 || next.FirstKey() != nil || next.Stripe() != nil {
		t.Fatalf("invalid result remained visible after failure: %v", err)
	}
	wb.Cols[3].Refs[1] = columnbatch.PackRef(len(wb.Cols[3].Arena), 1)
	if err := next.Prepare(nil, wb, []int{3, 0}, nil, 1, &scratch); !errors.Is(err, columnbatch.ErrBoundsExceeded) {
		t.Fatalf("unvalidated reference reached sorter: %v", err)
	}
	if kept := next.ResetBounded(cap(next.arena) - 1); kept != 0 || next.arena != nil {
		t.Fatalf("retained %d bytes beyond budget", kept)
	}
}

func TestPreparedWideBlockZeroAlloc(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("allocation assertions run outside the race detector")
	}
	keys, wb := makeLogWideBatch(1024, 1, -1, "")
	var block PreparedWideBlock
	var scratch WideBlockScratch
	for _, order := range [][]int{{0}, {3, 0}, {3, 4, 1}, {1, 3}, nil} {
		prepare := func() {
			if err := block.Prepare(keys, wb, order, []int{3, 4}, 1, &scratch); err != nil {
				t.Fatal(err)
			}
			if block.Rows() != wb.Rows {
				t.Fatalf("prepared %d rows, want %d", block.Rows(), wb.Rows)
			}
			block.ResetBounded(storeio.ColumnarWideMaxStripeBytes)
			scratch.ResetBounded()
		}
		prepare()
		// Count the whole loop to catch infrequent allocations that
		// AllocsPerRun would otherwise round down to zero per call.
		if n := testing.AllocsPerRun(1, func() {
			for range 8 {
				prepare()
			}
		}); n != 0 {
			t.Fatalf("order %v: %.2f allocs in 8 preparations", order, n)
		}
	}
	if n := testing.AllocsPerRun(1, func() {
		if err := block.Prepare(nil, wb, []int{-1}, nil, 0, &scratch); !errors.Is(err, columnbatch.ErrInvalidColumn) {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("invalid cluster: %.2f allocs", n)
	}
}

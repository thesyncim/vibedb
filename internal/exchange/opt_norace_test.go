//go:build !race

package exchange

import (
	"context"
	"testing"
)

func TestExchangeWarmPathsZeroAlloc(t *testing.T) {
	// 1. BlockBuilder + BlockDecoder (dense, sparse nulls, incompressible)
	for _, tc := range []struct {
		name           string
		rows           int
		cols           int
		nullEvery      int
		incompressible bool
	}{
		{"256x6_realistic", 256, 6, 4, false},
		{"256x6_incompressible", 256, 6, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, _ := makeBenchmarkRows(tc.rows, tc.cols, tc.nullEvery, tc.incompressible)
			storage := make([]byte, 0, MaxBatchBytes)
			var builder BlockBuilder
			var dec BlockDecoder
			outRow := make([]Cell, tc.cols)

			// Warm up builder, LZ4 pool, and decoder buffers.
			for range 2 {
				if err := builder.Reset(storage, uint32(tc.cols), uint32(tc.rows), MaxBatchBytes); err != nil {
					t.Fatal(err)
				}
				for i := range rows {
					if err := builder.AppendRow(rows[i]); err != nil {
						t.Fatal(err)
					}
				}
				encoded, _ := builder.Bytes()
				blk, err := dec.Open(encoded)
				if err != nil {
					t.Fatal(err)
				}
				for blk.NextInto(outRow) {
				}
			}

			if allocs := testing.AllocsPerRun(50, func() {
				if err := builder.Reset(storage, uint32(tc.cols), uint32(tc.rows), MaxBatchBytes); err != nil {
					t.Fatal(err)
				}
				for i := range rows {
					if err := builder.AppendRow(rows[i]); err != nil {
						t.Fatal(err)
					}
				}
				encoded, _ := builder.Bytes()
				blk, err := dec.Open(encoded)
				if err != nil {
					t.Fatal(err)
				}
				for blk.NextInto(outRow) {
				}
			}); allocs != 0 {
				t.Fatalf("warm %s encode+decode allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}

	// 2. Mailbox Push + Pull + Ack steady state
	t.Run("mailbox_push_pull_ack", func(t *testing.T) {
		spec := testSpec()
		spec.Producers = 1
		spec.QueuedBatches = 1
		spec.BufferedRows = 1
		spec.BufferedBytes = 256
		spec.TotalRows = MaxMailboxRows
		spec.TotalBytes = MaxMailboxBytes
		box := newMailbox(spec)
		data := make([]byte, 256)
		ctx := context.Background()
		var seq uint32

		if allocs := testing.AllocsPerRun(200, func() {
			if err := box.Push(ctx, Batch{Sequence: seq, Rows: 1, Data: data}); err != nil {
				t.Fatal(err)
			}
			got, err := box.Pull(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := box.Ack(got.Producer, got.Sequence); err != nil {
				t.Fatal(err)
			}
			seq++
		}); allocs != 0 {
			t.Fatalf("Mailbox Push+Pull+Ack allocated %.2f allocs/op, want 0", allocs)
		}
	})

	// 3. Registry.Lookup
	t.Run("registry_lookup", func(t *testing.T) {
		spec := testSpec()
		reg := NewRegistry(RegistryOptions{MaxMailboxes: 8, MaxReservedBufferBytes: 4096})
		defer reg.Close()
		if _, err := reg.Open(spec); err != nil {
			t.Fatal(err)
		}
		if allocs := testing.AllocsPerRun(200, func() {
			if _, ok := reg.Lookup(spec.Key); !ok {
				t.Fatal("Lookup miss")
			}
		}); allocs != 0 {
			t.Fatalf("Registry.Lookup allocated %.2f allocs/op, want 0", allocs)
		}
	})
}

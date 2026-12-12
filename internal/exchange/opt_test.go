package exchange

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestMailboxDeadlineExpiryReleasesQueuedMemory(t *testing.T) {
	spec := testSpec()
	spec.DeadlineUnixNano = time.Now().Add(25 * time.Millisecond).UnixNano()
	box := newMailbox(spec)

	payload := bytes.Repeat([]byte("z"), 32)
	if err := box.Push(context.Background(), Batch{
		Producer: 0, Sequence: 0, Rows: 2, Data: payload,
	}); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if st := box.Statistics(); st.QueuedBatches != 1 || st.QueuedBytes != 32 {
		t.Fatalf("pre-expiry stats = %+v, want 1 batch / 32 bytes", st)
	}

	time.Sleep(35 * time.Millisecond)

	// Observing expiry via Err() (before Cancel/Reap) must drop queued batches immediately.
	if err := box.Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Err() = %v, want DeadlineExceeded", err)
	}
	st := box.Statistics()
	if st.QueuedBatches != 0 || st.QueuedRows != 0 || st.QueuedBytes != 0 {
		t.Fatalf("post-expiry stats = %+v, want zero queued ownership", st)
	}
	box.mu.Lock()
	for i, b := range box.queue {
		if b.Data != nil {
			box.mu.Unlock()
			t.Fatalf("queue slot %d still retains Batch.Data after deadline expiry", i)
		}
	}
	box.mu.Unlock()
}

func TestMailboxCancelBroadcastsToManyWaiters(t *testing.T) {
	const numProducers = 16
	spec := testSpec()
	spec.Producers = numProducers
	spec.QueuedBatches = 1
	spec.ProducerBatches = 1
	spec.BufferedRows = 16
	spec.BufferedBytes = 1024
	spec.TotalRows = 1024
	spec.TotalBytes = 65536
	box := newMailbox(spec)

	// Fill the single queue slot with producer 0.
	if err := box.Push(context.Background(), Batch{
		Producer: 0, Sequence: 0, Rows: 1, Data: []byte("full"),
	}); err != nil {
		t.Fatalf("initial Push: %v", err)
	}

	// Park 15 other producers on backpressure.
	errs := make(chan error, numProducers-1)
	var wg sync.WaitGroup
	for p := uint16(1); p < numProducers; p++ {
		wg.Add(1)
		go func(prod uint16) {
			defer wg.Done()
			errs <- box.Push(context.Background(), Batch{
				Producer: prod, Sequence: 0, Rows: 1, Data: []byte("wait"),
			})
		}(p)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		box.mu.Lock()
		pw := box.pushWaiters
		box.mu.Unlock()
		if pw == numProducers-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d producers to block (got %d)", numProducers-1, pw)
		}
		runtime.Gosched()
	}

	boom := errors.New("stage aborted")
	box.Cancel(boom)
	wg.Wait()
	close(errs)
	for err := range errs {
		if !errors.Is(err, boom) {
			t.Fatalf("blocked producer returned %v, want %v", err, boom)
		}
	}
	if st := box.Statistics(); st.QueuedBatches != 0 || st.QueuedBytes != 0 {
		t.Fatalf("stats after cancel = %+v, want zero", st)
	}
}

func TestBlockSWARVarintBoundariesAndCorruptLengths(t *testing.T) {
	// Exercise every column fast-path combination (all-present small, all-null,
	// mixed-null small, all-present mixed small+large >=128, mixed-null large >=16384)
	// across row counts spanning SWAR 8-byte and bitset 64-bit word boundaries.
	rowCounts := []int{1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 130}
	big128 := bytes.Repeat([]byte("M"), 128)
	big16384 := bytes.Repeat([]byte("L"), 16384)
	small127 := bytes.Repeat([]byte("S"), 127)

	var builder BlockBuilder
	var dec BlockDecoder
	outBuf := make([]byte, 0, 256<<10)

	for _, nRows := range rowCounts {
		if err := builder.Reset(outBuf[:0], 5, uint32(nRows), MaxBatchBytes); err != nil {
			t.Fatalf("Reset(rows=%d): %v", nRows, err)
		}
		want := make([][]Cell, nRows)
		for r := range nRows {
			row := make([]Cell, 5)
			// Col 0: all-present small (<128, including 0 and 127)
			if r%3 == 0 {
				row[0] = Cell{Bytes: []byte{}}
			} else if r%3 == 1 {
				row[0] = Cell{Bytes: small127}
			} else {
				row[0] = Cell{Bytes: []byte("tiny")}
			}
			// Col 1: all-null
			row[1] = Cell{Null: true}
			// Col 2: mixed-null small
			if r%2 == 0 {
				row[2] = Cell{Null: true}
			} else {
				row[2] = Cell{Bytes: []byte("odd-row")}
			}
			// Col 3: all-present mixed small + 128-byte (2-byte uvarint) at boundaries
			if r%9 == 0 {
				row[3] = Cell{Bytes: big128}
			} else {
				row[3] = Cell{Bytes: []byte("abc")}
			}
			// Col 4: mixed-null + 16384-byte (3-byte uvarint)
			if r == nRows-1 {
				row[4] = Cell{Bytes: big16384}
			} else if r%5 == 0 {
				row[4] = Cell{Null: true}
			} else {
				row[4] = Cell{Bytes: []byte("x")}
			}
			want[r] = row
			if err := builder.AppendRow(row); err != nil {
				t.Fatalf("AppendRow(rows=%d, r=%d): %v", nRows, r, err)
			}
		}

		encoded, gotRows := builder.Bytes()
		if int(gotRows) != nRows {
			t.Fatalf("rows=%d, want %d", gotRows, nRows)
		}
		// Verify wire exactness against independent reference encoder.
		ref := referenceEncodeVBXB(5, want)
		if !bytes.Equal(encoded, ref) {
			t.Fatalf("rows=%d wire bytes differ from referenceEncodeVBXB", nRows)
		}

		blk, err := dec.Open(encoded)
		if err != nil {
			t.Fatalf("Open(rows=%d): %v", nRows, err)
		}
		got := make([]Cell, 5)
		for r := range nRows {
			if !blk.NextInto(got) {
				t.Fatalf("NextInto(rows=%d, r=%d) = false", nRows, r)
			}
			for c := range 5 {
				if got[c].Null != want[r][c].Null || !bytes.Equal(got[c].Bytes, want[r][c].Bytes) {
					t.Fatalf("rows=%d r=%d c=%d mismatch", nRows, r, c)
				}
			}
		}
		if blk.NextInto(got) {
			t.Fatalf("rows=%d expected EOF", nRows)
		}
	}

	// Corrupt uncompressed blocks targeting SWAR length sum overflow & non-canonical uvarints.
	t.Run("swar_sum_exceeds_payload", func(t *testing.T) {
		// 1 col, 8 rows (all present: bitset=0xff), 8 length bytes each=127 (sum=1016), only 10 data bytes.
		raw := make([]byte, blockHeader+1+8+10)
		binary.BigEndian.PutUint32(raw[0:4], blockMagic)
		binary.BigEndian.PutUint32(raw[4:8], 1)
		binary.BigEndian.PutUint32(raw[8:12], 8)
		raw[13] = blockVersion
		raw[16] = 0xff
		for i := range 8 {
			raw[17+i] = 127
		}
		if _, err := OpenBlock(raw); !errors.Is(err, ErrBlockData) {
			t.Fatalf("expected ErrBlockData on SWAR length overflow, got %v", err)
		}
	})

	t.Run("non_canonical_uvarint_after_swar_chunk", func(t *testing.T) {
		// 1 col, 9 rows (bitset = 0xff, 0x01), 8 zero lengths (SWAR chunk) + non-canonical 2-byte zero [0x80, 0x00].
		raw := make([]byte, blockHeader+2+8+2)
		binary.BigEndian.PutUint32(raw[0:4], blockMagic)
		binary.BigEndian.PutUint32(raw[4:8], 1)
		binary.BigEndian.PutUint32(raw[8:12], 9)
		raw[13] = blockVersion
		raw[16] = 0xff
		raw[17] = 0x01
		raw[26] = 0x80
		raw[27] = 0x00
		if _, err := OpenBlock(raw); !errors.Is(err, ErrBlockData) {
			t.Fatalf("expected ErrBlockData on non-canonical uvarint, got %v", err)
		}
	})
}

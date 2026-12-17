package promotionbatch

import (
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestTailWindow(t *testing.T) {
	var w Window
	const put = storeio.RecoveryRecordKindPut
	const del = storeio.RecoveryRecordKindDelete
	var calls int
	check := func(id uint32, rows []storeio.RecoveryBatchEntry) error {
		calls++
		switch calls {
		case 1:
			if id != 0 || len(rows) != 2 || string(rows[0].Key) != "a" || rows[0].Kind != del || string(rows[1].Key) != "z" || string(rows[1].Value) != "last" {
				t.Fatalf("%d: %+v", id, rows)
			}
		case 2:
			if id != 1 || len(rows) != 1 || string(rows[0].Key) != "a" || string(rows[0].Value) != "old" {
				t.Fatal(id, rows)
			}
		case 3:
			if id != 0 || len(rows) != 1 || len(rows[0].Value) != WindowBytes {
				t.Fatal(id, len(rows))
			}
		default:
			t.Fatal("unexpected flush")
		}
		return nil
	}
	add := func(id uint32, k string, v []byte, kind uint16) {
		t.Helper()
		if err := w.Add(id, []storeio.RecoveryBatchEntry{{Kind: kind, Key: []byte(k), Value: v}}, check); err != nil {
			t.Fatal(err)
		}
		clear(v) // decoder storage is borrowed
	}
	add(1, "a", []byte("old"), put)
	add(0, "z", []byte("old"), put)
	add(0, "a", []byte("old"), put)
	add(0, "a", nil, del)
	add(0, "z", []byte("last"), put)
	add(0, "q", make([]byte, WindowBytes), put)
	if err := w.Flush(check); err != nil || calls != 3 {
		t.Fatal(calls, err)
	}
	add(1, "x", nil, del)
	add(0, "y", nil, del)
	stop := errors.New("stop")
	if err := w.Flush(func(id uint32, _ []storeio.RecoveryBatchEntry) error {
		if id != 0 {
			t.Fatal("continued after error")
		}
		return stop
	}); err != stop {
		t.Fatal(err)
	}
	if len(w.writes)+len(w.rows)+len(w.data) != 0 {
		t.Fatal("retained failed cut")
	}
}

func BenchmarkTailWindow(b *testing.B) {
	var w Window
	var key [1]byte
	rows := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: key[:], Value: make([]byte, 32)}}
	calls, n := 0, 0
	visit := func(_ uint32, rows []storeio.RecoveryBatchEntry) error { calls++; n += len(rows); return nil }
	b.ReportAllocs()
	for b.Loop() {
		for i := range 256 {
			key[0] = byte(i / 2 % 16)
			if err := w.Add(uint32(i%2), rows, visit); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Flush(visit); err != nil {
			b.Fatal(err)
		}
	}
	if calls != 2*b.N || n != 32*b.N {
		b.Fatal(calls, n)
	}
	b.ReportMetric(float64(calls)/float64(b.N), "batches/op")
}

func TestTailWindowBoundaries(t *testing.T) {
	for _, size := range []int{1, 1024} {
		var w Window
		var seq int
		check := func(id uint32, rows []storeio.RecoveryBatchEntry) error {
			if id != 1 || len(rows) != 1 || int(rows[0].Value[0]) != seq%256 {
				t.Fatalf("window %d, sequence %d: unexpected output", size, seq)
			}
			return nil
		}
		value := make([]byte, size)
		rows := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("x"), Value: value}}
		for i := range 1025 {
			value[0] = byte(i)
			if err := w.Add(1, rows, check); err != nil {
				t.Fatal(err)
			}
			if len(w.writes) > WindowRows || len(w.data) > WindowBytes {
				t.Fatal("unbounded window")
			}
			seq = i
		}
		if err := w.Flush(check); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPeerFlush(t *testing.T) {
	var p Peer
	defer p.Close()
	var w Window
	add := func(table uint32, key, value string) {
		t.Helper()
		if err := w.Add(table, []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte(key), Value: []byte(value)}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	ok := func(uint32, []storeio.RecoveryBatchEntry) error { return nil }
	add(0, "a", "single")
	if err := p.Flush(&w, ok, nil); err != nil || p.start != nil {
		t.Fatal("worker on single table", err)
	}
	for range 3 {
		add(0, "a", "old")
		add(1, "a", "other")
		add(0, "a", "new")
		add(0, "b", "z")
		left, right := errors.New("left"), errors.New("right")
		entered, release := make(chan struct{}), make(chan struct{})
		local := func(id uint32, rows []storeio.RecoveryBatchEntry) error {
			defer close(release)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				return errors.New("no overlap")
			}
			if id != 0 || len(rows) != 2 || string(rows[0].Value) != "new" {
				return errors.New("wrong local batch")
			}
			return left
		}
		remote := func(id uint32, rows []storeio.RecoveryBatchEntry) error {
			close(entered)
			<-release
			if id != 1 || len(rows) != 1 || string(rows[0].Value) != "other" {
				return errors.New("wrong peer batch")
			}
			return right
		}
		if err := p.Flush(&w, local, remote); !errors.Is(err, left) || !errors.Is(err, right) {
			t.Fatal(err)
		}
		if len(w.writes) != 0 || len(w.data) != 0 || p.window.data != nil || p.window.writes != nil {
			t.Fatal("retained failed cut")
		}
	}
}

func BenchmarkPeerFlush(b *testing.B) {
	var p Peer
	defer p.Close()
	var w Window
	visit := func(uint32, []storeio.RecoveryBatchEntry) error { return nil }
	rows := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: []byte("key"), Value: []byte("value")}}
	b.ReportAllocs()
	for b.Loop() {
		for i := range uint32(2) {
			if err := w.Add(i, rows, visit); err != nil {
				b.Fatal(err)
			}
		}
		if err := p.Flush(&w, visit, visit); err != nil {
			b.Fatal(err)
		}
	}
}

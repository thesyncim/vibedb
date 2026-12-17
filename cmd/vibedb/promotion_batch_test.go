package main

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func TestTailWindow(t *testing.T) {
	var w tailWindow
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
			if id != 0 || len(rows) != 1 || len(rows[0].Value) != tailWindowBytes {
				t.Fatal(id, len(rows))
			}
		default:
			t.Fatal("unexpected flush")
		}
		return nil
	}
	add := func(id uint32, k string, v []byte, kind uint16) {
		t.Helper()
		if err := w.add(id, []storeio.RecoveryBatchEntry{{Kind: kind, Key: []byte(k), Value: v}}, check); err != nil {
			t.Fatal(err)
		}
		clear(v) // decoder storage is borrowed
	}
	add(1, "a", []byte("old"), put)
	add(0, "z", []byte("old"), put)
	add(0, "a", []byte("old"), put)
	add(0, "a", nil, del)
	add(0, "z", []byte("last"), put)
	add(0, "q", make([]byte, tailWindowBytes), put)
	if err := w.flush(check); err != nil || calls != 3 {
		t.Fatal(calls, err)
	}
	add(1, "x", nil, del)
	add(0, "y", nil, del)
	stop := errors.New("stop")
	if err := w.flush(func(id uint32, _ []storeio.RecoveryBatchEntry) error {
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
	var w tailWindow
	var key [1]byte
	rows := []storeio.RecoveryBatchEntry{{Kind: storeio.RecoveryRecordKindPut, Key: key[:], Value: make([]byte, 32)}}
	calls, n := 0, 0
	visit := func(_ uint32, rows []storeio.RecoveryBatchEntry) error { calls++; n += len(rows); return nil }
	b.ReportAllocs()
	for b.Loop() {
		for i := range 256 {
			key[0] = byte(i / 2 % 16)
			if err := w.add(uint32(i%2), rows, visit); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.flush(visit); err != nil {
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
		var w tailWindow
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
			if err := w.add(1, rows, check); err != nil {
				t.Fatal(err)
			}
			if len(w.writes) > tailWindowRows || len(w.data) > tailWindowBytes {
				t.Fatal("unbounded window")
			}
			seq = i
		}
		if err := w.flush(check); err != nil {
			t.Fatal(err)
		}
	}
}

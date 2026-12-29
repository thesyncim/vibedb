//go:build !norepl && (linux || darwin)

package main

import (
	"io"
	"os"
	"testing"
	"time"
)

func TestVoterIdlePartialFrame(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if _, err = w.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	input := standbyInput{input: r, interval: time.Millisecond, reconcile: func() bool {
		attempts++
		if attempts == 1 {
			return false
		}
		if _, err := w.Write([]byte("b")); err != nil {
			t.Fatal(err)
		}
		return true
	}}
	var pair [2]byte
	if _, err := io.ReadFull(input.buffered(), pair[:]); err != nil || string(pair[:]) != "ab" || attempts != 2 || input.reconcile != nil {
		t.Fatal(pair, attempts, err)
	}
}

func BenchmarkVoterPipeFrame(b *testing.B) {
	for _, idle := range []bool{false, true} {
		b.Run(map[bool]string{true: "standby", false: "plain"}[idle], func(b *testing.B) {
			r, w, e := os.Pipe()
			if e != nil {
				b.Fatal(e)
			}
			defer r.Close()
			defer w.Close()
			var reader io.Reader = r
			if idle {
				reader = (&standbyInput{input: r, interval: 2 * time.Second, reconcile: func() bool { b.Fatal("unexpected stall"); return false }}).buffered()
			}
			var frame [44]byte
			b.ReportAllocs()
			for b.Loop() {
				if _, e := w.Write(frame[:]); e != nil {
					b.Fatal(e)
				}
				if _, e := io.ReadFull(reader, frame[:4]); e != nil {
					b.Fatal(e)
				}
				if _, e := io.ReadFull(reader, frame[4:]); e != nil {
					b.Fatal(e)
				}
			}
		})
	}
}

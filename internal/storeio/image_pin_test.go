package storeio

import (
	"bytes"
	"os"
	"testing"
)

func TestPinnedSplitRetry(t *testing.T) {
	s, r, p := splitPackFixture(t, true)
	wrapImageSpill(t, s)
	dst := p
	dst.Header.Capacity = 4 << 20
	var d ImageDelta
	var expected, actual []byte
	sink := SplitOutput{Write: func(raw []byte) error { expected = append(expected, raw...); return nil }}
	want, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	tail := s.tail
	for _, fail := range []bool{true, false} {
		var pin SplitPin
		if !s.Pin(r, p, &pin) {
			t.Fatal("pin failed")
		}
		out := SplitOutput{Write: func(raw []byte) error {
			if fail {
				return os.ErrClosed
			}
			actual = append(actual, raw...)
			return nil
		}}
		next, err := pin.Stream("items", p, dst, &out)
		pin.Release()
		if s.tail != tail {
			t.Fatal("transient suffix changed ring")
		}
		if fail {
			if err != os.ErrClosed {
				t.Fatal(err)
			}
		} else if err != nil || next != want || !bytes.Equal(expected, actual) {
			t.Fatal(next, want, err)
		}
	}
}

func BenchmarkSplitPin(b *testing.B) {
	s, r, p := splitPackFixture(b, true)
	entry := []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("k"), Value: make([]byte, 48<<10)}}
	for range 56 {
		gen := r.LiveEndGeneration()
		s.Capture(r, gen)
		if err := r.Recycle(gen+1, false); err != nil {
			b.Fatal(err)
		}
		s.Confirm(r, gen+1)
		for range 9 {
			if _, err := r.AppendBatch(r.LiveEndGeneration()+1, entry); err != nil {
				b.Fatal(err)
			}
		}
		if err := r.Sync(false); err != nil {
			b.Fatal(err)
		}
	}
	dst := p
	dst.Header.Capacity = 32 << 20
	for _, name := range []string{"locked-replay", "pin-only", "pin-and-replay"} {
		b.Run(name, func(b *testing.B) {
			var d ImageDelta
			var pin SplitPin
			sink := SplitOutput{Write: func([]byte) error { return nil }}
			if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &sink); err != nil || sink.Size <= uint64(MaxImageDelta) {
				b.Fatal(err, sink.Size)
			}
			b.ReportAllocs()
			for b.Loop() {
				sink.Size = 0
				var measure SplitOutput
				if name == "locked-replay" {
					if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &measure); err != nil {
						b.Fatal(err)
					}
					if _, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &sink); err != nil {
						b.Fatal(err)
					}
					continue
				}
				if !s.Pin(r, p, &pin) {
					b.Fatal("pin failed")
				}
				if name == "pin-and-replay" {
					_, err := pin.Stream("items", p, dst, &measure)
					if err == nil {
						_, err = pin.Stream("items", p, dst, &sink)
					}
					if err != nil {
						pin.Release()
						b.Fatal(err)
					}
				}
				pin.Release()
			}
		})
	}
}

func TestPinnedSplitConcurrentRotation(t *testing.T) {
	for _, mode := range []string{"advance", "close", "full"} {
		t.Run(mode, func(t *testing.T) {
			s, r, p := splitPackFixture(t, true)
			wrapImageSpill(t, s)
			dst := p
			dst.Header.Capacity = 4 << 20
			var d ImageDelta
			var expected, actual []byte
			out := SplitOutput{Write: func(raw []byte) error { expected = append(expected, raw...); return nil }}
			want, err := s.AppendTo(&d, r, "items", p, dst, TxnMarkerHeader{}, &out)
			if err != nil {
				t.Fatal(err)
			}
			var pin SplitPin
			cut := r.Position()
			if !s.Pin(r, p, &pin) {
				t.Fatal("pin failed")
			}
			defer pin.Release()
			if mode == "full" {
				// Simulate the tail reaching the reservation without filling the disk.
				s.tail = s.pin.suffix
			}
			done := make(chan error, 1)
			go func() {
				for range 4 {
					g := r.LiveEndGeneration()
					s.Capture(r, g)
					if err := r.Recycle(g+1, false); err != nil {
						done <- err
						return
					}
					s.Confirm(r, g+1)
					if _, err := r.AppendBatch(g+2, []RecoveryBatchEntry{{Kind: RecoveryRecordKindPut, Key: []byte("x"), Value: []byte("next")}}); err != nil {
						done <- err
						return
					}
					if err := r.Sync(false); err != nil {
						done <- err
						return
					}
				}
				if mode == "close" {
					s.Close()
				}
				done <- nil
			}()
			out = SplitOutput{Write: func(raw []byte) error { actual = append(actual, raw...); return nil }}
			end, err := pin.Stream("items", p, dst, &out)
			if e := <-done; e != nil {
				t.Fatal(e)
			}
			if err != nil || end != want || !bytes.Equal(expected, actual) {
				t.Fatal("concurrent rotation", err)
			}
			actual = actual[:0]
			if _, err := pin.Stream("items", p, dst, &out); err != nil || !bytes.Equal(expected, actual) {
				t.Fatal("retry after rotation", err)
			}
			pin.Release()
			if mode != "advance" {
				if s.file != nil {
					t.Fatal("file still attached")
				}
				return
			}
			s.Acknowledge(cut)
			next, err := s.Append(&d, r, "items", cut, end, TxnMarkerHeader{})
			if err != nil || next.Sequence != end.Sequence+4 {
				t.Fatal("lost subsequent rotations", err, next)
			}
		})
	}
}

func TestPinnedSplitDefersReclaim(t *testing.T) {
	s, r, p := splitPackFixture(t, true)
	var pin SplitPin
	if !s.Pin(r, p, &pin) {
		t.Fatal("pin failed")
	}
	defer pin.Release()
	s.Acknowledge(r.Position())
	if s.file == nil {
		t.Fatal("spill reclaimed during replay")
	}
	dst := p
	dst.Header.Capacity = 4 << 20
	out := SplitOutput{Write: func([]byte) error { return nil }}
	if _, err := pin.Stream("items", p, dst, &out); err != nil {
		t.Fatal(err)
	}
	pin.Release()
	if s.file != nil || s.pin != nil {
		t.Fatal("spill retained after release")
	}
}

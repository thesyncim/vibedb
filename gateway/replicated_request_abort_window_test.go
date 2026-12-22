package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAbortWindowJoinsAndOrdersFailures(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	window := []abortWork{{ordinal: 0}, {ordinal: 1}, {ordinal: 2}}
	started := make(chan struct{})
	finished := make(chan struct{})
	err := releaseAbortWindow(context.Background(), window, func(w abortWork) error {
		switch w.ordinal {
		case 0:
			close(started)
			select {
			case <-finished:
				return first
			case <-time.After(5 * time.Second):
				return errors.New("serialized")
			}
		case 1:
			<-started
			close(finished)
			return second
		}
		return nil
	})
	if err != first || window[1].err != second {
		t.Fatal(err)
	}
}

func BenchmarkAbortWindow(b *testing.B) {
	for _, size := range []int{1, 4} {
		name := "sequential"
		if size == 4 {
			name = "parallel"
		}
		b.Run(name, func(b *testing.B) {
			var window [4]abortWork
			b.ReportAllocs()
			for b.Loop() {
				for i := 0; i < 4; i += size {
					_ = releaseAbortWindow(context.Background(), window[i:i+size], func(abortWork) error { time.Sleep(time.Millisecond); return nil })
				}
			}
		})
	}
}

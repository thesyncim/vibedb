package driver

import (
	"context"
	"errors"
	"testing"
)

func TestGraphProbeCancellation(t *testing.T) {
	var w graphWalk
	ctx, cancel := context.WithCancel(t.Context())
	w.ctx = ctx
	// More than the old per-walk edge limit with constant scratch.
	for i := 0; i < (1<<20)+128; i++ {
		if err := w.step(); err != nil {
			t.Fatal(err)
		}
	}
	cancel()
	w.probes = 127
	if err := w.step(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

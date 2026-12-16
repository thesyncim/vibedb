package driver

import (
	"errors"
	"testing"
)

func TestGraphProbeBudget(t *testing.T) {
	var w graphWalk
	w.probes = maxGraphProbes
	if err := w.step(); !errors.Is(err, ErrGraphLimit) {
		t.Fatal(err)
	}
}

//go:build nowasm

package wasmext

import (
	"context"
	"errors"
	"testing"
)

func TestNoWASMStubsReturnDisabled(t *testing.T) {
	ctx := context.Background()

	mod, err := Compile(ctx, nil, Config{})
	if !errors.Is(err, ErrDisabled) || mod != nil {
		t.Fatalf("Compile = (%v, %v), want (nil, ErrDisabled)", mod, err)
	}

	var nilMod *Module
	if _, err := nilMod.ResolveFunc("f"); !errors.Is(err, ErrDisabled) {
		t.Fatalf("ResolveFunc err = %v, want ErrDisabled", err)
	}
	if _, err := nilMod.ResolveBatchHandles(); !errors.Is(err, ErrDisabled) {
		t.Fatalf("ResolveBatchHandles err = %v, want ErrDisabled", err)
	}
	if !nilMod.Closed() {
		t.Fatal("Closed() = false, want true")
	}

	pool, err := NewInstancePool(ctx, nilMod, PoolConfig{})
	if !errors.Is(err, ErrDisabled) || pool != nil {
		t.Fatalf("NewInstancePool = (%v, %v), want (nil, ErrDisabled)", pool, err)
	}
	if _, err := pool.Acquire(ctx); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Acquire err = %v, want ErrDisabled", err)
	}

	runner, err := NewBatchRunner(ctx, nilMod, PoolConfig{})
	if !errors.Is(err, ErrDisabled) || runner != nil {
		t.Fatalf("NewBatchRunner = (%v, %v), want (nil, ErrDisabled)", runner, err)
	}
	if err := runner.EvalI64Batch(ctx, nil, nil); !errors.Is(err, ErrDisabled) {
		t.Fatalf("EvalI64Batch err = %v, want ErrDisabled", err)
	}
	if _, err := runner.EvalF32Dot(ctx, nil, nil); !errors.Is(err, ErrDisabled) {
		t.Fatalf("EvalF32Dot err = %v, want ErrDisabled", err)
	}

	var inst *Instance
	if _, err := inst.CallI64(ctx, FuncHandle{}, 1); !errors.Is(err, ErrDisabled) {
		t.Fatalf("CallI64 err = %v, want ErrDisabled", err)
	}
}

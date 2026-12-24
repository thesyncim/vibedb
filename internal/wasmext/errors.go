//go:build !nowasm

package wasmext

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/tetratelabs/wazero/sys"
)

// TrapCode categorizes deterministic guest runtime traps and cancellations.
type TrapCode uint8

const (
	TrapNone TrapCode = iota
	TrapUnreachable
	TrapCanceled
	TrapOutOfBoundsMemory
	TrapIntegerDivideByZero
	TrapIntegerOverflow
	TrapInvalidConversionToInt
	TrapCallStackOverflow
	TrapIndirectCall
	TrapProcExit
	TrapRuntime
)

func (c TrapCode) String() string {
	switch c {
	case TrapNone:
		return "none"
	case TrapUnreachable:
		return "unreachable"
	case TrapCanceled:
		return "context canceled or deadline exceeded"
	case TrapOutOfBoundsMemory:
		return "out of bounds memory access"
	case TrapIntegerDivideByZero:
		return "integer divide by zero"
	case TrapIntegerOverflow:
		return "integer overflow"
	case TrapInvalidConversionToInt:
		return "invalid conversion to integer"
	case TrapCallStackOverflow:
		return "call stack exhausted"
	case TrapIndirectCall:
		return "indirect call trap"
	case TrapProcExit:
		return "wasi proc_exit"
	case TrapRuntime:
		return "wasm runtime trap"
	default:
		return fmt.Sprintf("trap(%d)", c)
	}
}

// Sentinel errors for callers using errors.Is.
var (
	ErrUnreachable            = errors.New("wasmext: unreachable")
	ErrCanceled               = errors.New("wasmext: execution canceled or timed out")
	ErrOutOfBoundsMemory      = errors.New("wasmext: out of bounds memory access")
	ErrIntegerDivideByZero    = errors.New("wasmext: integer divide by zero")
	ErrIntegerOverflow        = errors.New("wasmext: integer overflow")
	ErrInvalidConversionToInt = errors.New("wasmext: invalid conversion to integer")
	ErrCallStackOverflow      = errors.New("wasmext: call stack exhausted")
	ErrIndirectCall           = errors.New("wasmext: indirect call trap")
	ErrProcExit               = errors.New("wasmext: proc_exit")
	ErrModuleClosed           = errors.New("wasmext: module closed")
	ErrInstanceClosed         = errors.New("wasmext: instance closed")
	ErrInstancePoisoned       = errors.New("wasmext: instance poisoned after trap")
	ErrPoolClosed             = errors.New("wasmext: instance pool closed")
	ErrExportNotFound         = errors.New("wasmext: export not found")
	ErrSignatureMismatch      = errors.New("wasmext: function signature mismatch")
	ErrMemoryLimitExceeded    = errors.New("wasmext: linear memory limit exceeded")
	ErrInvalidBatchLayout     = errors.New("wasmext: invalid columnar batch layout")
	ErrOutputBufferTooSmall   = errors.New("wasmext: output buffer too small")
	ErrScratchUnavailable     = errors.New("wasmext: guest scratch buffer missing or invalid")
	ErrGuestBatchFailure      = errors.New("wasmext: guest batch kernel returned error")
)

func sentinelForTrap(code TrapCode) error {
	switch code {
	case TrapUnreachable:
		return ErrUnreachable
	case TrapCanceled:
		return ErrCanceled
	case TrapOutOfBoundsMemory:
		return ErrOutOfBoundsMemory
	case TrapIntegerDivideByZero:
		return ErrIntegerDivideByZero
	case TrapIntegerOverflow:
		return ErrIntegerOverflow
	case TrapInvalidConversionToInt:
		return ErrInvalidConversionToInt
	case TrapCallStackOverflow:
		return ErrCallStackOverflow
	case TrapIndirectCall:
		return ErrIndirectCall
	case TrapProcExit:
		return ErrProcExit
	default:
		return nil
	}
}

// TrapError represents an isolated WebAssembly guest fault or deadline
// termination. The host process and other pooled instances remain unaffected.
type TrapError struct {
	Code     TrapCode
	ExitCode uint32
	Message  string
	Cause    error
}

func (e *TrapError) Error() string {
	if e.Code == TrapProcExit {
		return fmt.Sprintf("wasmext trap: proc_exit(%d)", e.ExitCode)
	}
	if e.Message != "" {
		return fmt.Sprintf("wasmext trap [%s]: %s", e.Code, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("wasmext trap [%s]: %v", e.Code, e.Cause)
	}
	return fmt.Sprintf("wasmext trap [%s]", e.Code)
}

func (e *TrapError) Unwrap() error {
	if e.Cause != nil {
		return e.Cause
	}
	return sentinelForTrap(e.Code)
}

func (e *TrapError) Is(target error) bool {
	if s := sentinelForTrap(e.Code); s != nil && target == s {
		return true
	}
	return false
}

// classifyWazeroError maps wazero runtime/trap/exit errors into typed TrapErrors.
func classifyWazeroError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var exitErr *sys.ExitError
	if errors.As(err, &exitErr) {
		code := exitErr.ExitCode()
		if code == sys.ExitCodeContextCanceled || code == sys.ExitCodeDeadlineExceeded || ctx.Err() != nil {
			return &TrapError{Code: TrapCanceled, ExitCode: code, Cause: err}
		}
		return &TrapError{Code: TrapProcExit, ExitCode: code, Cause: err}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return &TrapError{Code: TrapCanceled, Cause: err}
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "out of bounds memory access"):
		return &TrapError{Code: TrapOutOfBoundsMemory, Cause: err}
	case strings.Contains(msg, "integer divide by zero"):
		return &TrapError{Code: TrapIntegerDivideByZero, Cause: err}
	case strings.Contains(msg, "integer overflow"):
		return &TrapError{Code: TrapIntegerOverflow, Cause: err}
	case strings.Contains(msg, "invalid conversion to integer"):
		return &TrapError{Code: TrapInvalidConversionToInt, Cause: err}
	case strings.Contains(msg, "call stack overflow") || strings.Contains(msg, "stack overflow"):
		return &TrapError{Code: TrapCallStackOverflow, Cause: err}
	case strings.Contains(msg, "indirect call"):
		return &TrapError{Code: TrapIndirectCall, Cause: err}
	case strings.Contains(msg, "unreachable"):
		return &TrapError{Code: TrapUnreachable, Cause: err}
	default:
		return &TrapError{Code: TrapRuntime, Cause: err}
	}
}

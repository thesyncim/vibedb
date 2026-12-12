package wasmext

import (
	"errors"
	"fmt"
)

// TrapCode categorizes deterministic WebAssembly runtime traps.
type TrapCode uint8

const (
	TrapNone TrapCode = iota
	TrapUnreachable
	TrapOutOfFuel
	TrapOutOfBoundsMemory
	TrapIntegerDivideByZero
	TrapIntegerOverflow
	TrapInvalidConversionToInt
	TrapCallStackOverflow
	TrapUndefinedElement
	TrapUninitializedElement
	TrapIndirectCallTypeMismatch
	TrapProcExit
	TrapHostError
)

func (c TrapCode) String() string {
	switch c {
	case TrapNone:
		return "none"
	case TrapUnreachable:
		return "unreachable"
	case TrapOutOfFuel:
		return "out of fuel"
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
	case TrapUndefinedElement:
		return "undefined element"
	case TrapUninitializedElement:
		return "uninitialized element"
	case TrapIndirectCallTypeMismatch:
		return "indirect call type mismatch"
	case TrapProcExit:
		return "wasi proc_exit"
	case TrapHostError:
		return "host function error"
	default:
		return fmt.Sprintf("trap(%d)", c)
	}
}

// Sentinel errors for callers using errors.Is.
var (
	ErrUnreachable              = errors.New("wasmext: unreachable")
	ErrOutOfFuel                = errors.New("wasmext: out of fuel")
	ErrOutOfBoundsMemory        = errors.New("wasmext: out of bounds memory access")
	ErrIntegerDivideByZero      = errors.New("wasmext: integer divide by zero")
	ErrIntegerOverflow          = errors.New("wasmext: integer overflow")
	ErrInvalidConversionToInt   = errors.New("wasmext: invalid conversion to integer")
	ErrCallStackOverflow        = errors.New("wasmext: call stack exhausted")
	ErrUndefinedElement         = errors.New("wasmext: undefined element")
	ErrUninitializedElement     = errors.New("wasmext: uninitialized element")
	ErrIndirectCallTypeMismatch = errors.New("wasmext: indirect call type mismatch")
	ErrProcExit                 = errors.New("wasmext: proc_exit")
	ErrModuleClosed             = errors.New("wasmext: module closed")
	ErrInstanceClosed           = errors.New("wasmext: instance closed")
	ErrInstancePoisoned         = errors.New("wasmext: instance poisoned after trap")
	ErrPoolClosed               = errors.New("wasmext: instance pool closed")
	ErrPoolExhausted            = errors.New("wasmext: instance pool exhausted")
	ErrExportNotFound           = errors.New("wasmext: export not found")
	ErrSignatureMismatch        = errors.New("wasmext: function signature mismatch")
	ErrMemoryLimitExceeded      = errors.New("wasmext: linear memory limit exceeded")
	ErrInvalidBatchLayout       = errors.New("wasmext: invalid columnar batch layout")
	ErrOutputBufferTooSmall     = errors.New("wasmext: output buffer too small")
	ErrScratchUnavailable       = errors.New("wasmext: guest scratch buffer missing or invalid")
	ErrGuestBatchFailure        = errors.New("wasmext: guest batch kernel returned error")
)

func sentinelForTrap(code TrapCode) error {
	switch code {
	case TrapUnreachable:
		return ErrUnreachable
	case TrapOutOfFuel:
		return ErrOutOfFuel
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
	case TrapUndefinedElement:
		return ErrUndefinedElement
	case TrapUninitializedElement:
		return ErrUninitializedElement
	case TrapIndirectCallTypeMismatch:
		return ErrIndirectCallTypeMismatch
	case TrapProcExit:
		return ErrProcExit
	default:
		return nil
	}
}

// TrapError represents an isolated guest execution fault. The host process and
// other pooled instances remain completely unaffected.
type TrapError struct {
	Code     TrapCode
	FuncIdx  uint32
	PC       uint32
	ExitCode int32
	Message  string
	Cause    error
}

func (e *TrapError) Error() string {
	if e.Code == TrapProcExit {
		return fmt.Sprintf("wasmext trap: proc_exit(%d)", e.ExitCode)
	}
	if e.Message != "" {
		return fmt.Sprintf("wasmext trap [%s] at func=%d pc=%d: %s", e.Code, e.FuncIdx, e.PC, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("wasmext trap [%s] at func=%d pc=%d: %v", e.Code, e.FuncIdx, e.PC, e.Cause)
	}
	return fmt.Sprintf("wasmext trap [%s] at func=%d pc=%d", e.Code, e.FuncIdx, e.PC)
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

// DecodeError reports malformed WebAssembly binary encoding.
type DecodeError struct {
	Section SectionID
	Offset  int
	Message string
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("wasmext decode error (section=%d, offset=%d): %s", e.Section, e.Offset, e.Message)
}

// ValidationError reports structural or type validation failures during compile.
type ValidationError struct {
	FuncIdx uint32
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("wasmext validation error (func=%d): %s", e.FuncIdx, e.Message)
}

// LinkError reports unresolved or mismatched host imports.
type LinkError struct {
	Module  string
	Name    string
	Message string
}

func (e *LinkError) Error() string {
	return fmt.Sprintf("wasmext link error (%s.%s): %s", e.Module, e.Name, e.Message)
}

package ext

import (
	"errors"
	"fmt"
)

// PostgreSQL SQLSTATE codes returned by extension DDL and runtime errors.
const (
	SQLStateFeatureNotSupported = "0A000"
	SQLStateUndefinedFile       = "58P01"
	SQLStateDuplicateObject     = "42710"
	SQLStateUndefinedObject     = "42704"
	SQLStateDependentObjects    = "2BP01"
	SQLStateInvalidParamValue   = "22023"
	SQLStateDataException       = "22000"
	SQLStateInvalidTextRepr     = "22P02"
)

// Sentinel errors for extension lifecycle and evaluation failures.
var (
	ErrExtensionNotAvailable   = errors.New("extension is not available")
	ErrExtensionExists         = errors.New("extension already exists")
	ErrExtensionNotFound       = errors.New("extension does not exist")
	ErrDependentExtensions     = errors.New("cannot drop extension because other extensions depend on it")
	ErrDependencyCycle         = errors.New("extension dependency cycle detected")
	ErrInvalidExtensionVersion = errors.New("extension version is not available")
	ErrInvalidExtensionName    = errors.New("invalid extension name")
	ErrInvalidArgument         = errors.New("invalid extension function argument")
	ErrDimensionMismatch       = errors.New("different vector dimensions")
	ErrFunctionNotFound        = errors.New("extension function does not exist")
)

// Error is a structured extension error carrying a PostgreSQL SQLSTATE code
// so wire and driver layers classify it without parsing error strings.
type Error struct {
	Code    string
	Message string
	Hint    string
	Err     error
}

// Error formats the human-readable error message.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "extension error"
}

// Unwrap returns the underlying sentinel error for errors.Is / errors.As.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// SQLState returns the 5-character PostgreSQL SQLSTATE code.
func (e *Error) SQLState() string {
	if e == nil || e.Code == "" {
		return SQLStateDataException
	}
	return e.Code
}

func errNotAvailable(name string) error {
	return &Error{
		Code:    SQLStateFeatureNotSupported,
		Message: fmt.Sprintf("extension %q is not available", name),
		Hint:    "The extension must first be installed on the system where PostgreSQL is running.",
		Err:     ErrExtensionNotAvailable,
	}
}

func errAlreadyExists(name string) error {
	return &Error{
		Code:    SQLStateDuplicateObject,
		Message: fmt.Sprintf("extension %q already exists", name),
		Err:     ErrExtensionExists,
	}
}

func errNotFound(name string) error {
	return &Error{
		Code:    SQLStateUndefinedObject,
		Message: fmt.Sprintf("extension %q does not exist", name),
		Err:     ErrExtensionNotFound,
	}
}

func errMissingRequired(name, required string) error {
	return &Error{
		Code:    SQLStateUndefinedObject,
		Message: fmt.Sprintf("required extension %q is not installed (required by %q)", required, name),
		Hint:    "Use CREATE EXTENSION ... CASCADE to install required extensions too.",
		Err:     ErrExtensionNotFound,
	}
}

func errDependentObjects(name string, dependents []string) error {
	return &Error{
		Code:    SQLStateDependentObjects,
		Message: fmt.Sprintf("cannot drop extension %q because other extensions depend on it: %v", name, dependents),
		Hint:    "Use DROP EXTENSION ... CASCADE to drop the dependent extensions too.",
		Err:     ErrDependentExtensions,
	}
}

func errInvalidVersion(name, want, have string) error {
	return &Error{
		Code:    SQLStateInvalidParamValue,
		Message: fmt.Sprintf("extension %q has no version %q (available version: %q)", name, want, have),
		Err:     ErrInvalidExtensionVersion,
	}
}

func errInvalidArg(msg string) error {
	return &Error{
		Code:    SQLStateInvalidParamValue,
		Message: msg,
		Err:     ErrInvalidArgument,
	}
}

func errInvalidText(msg string) error {
	return &Error{
		Code:    SQLStateInvalidTextRepr,
		Message: msg,
		Err:     ErrInvalidArgument,
	}
}

func errDimMismatch(a, b int) error {
	return &Error{
		Code:    SQLStateDataException,
		Message: fmt.Sprintf("different vector dimensions %d and %d", a, b),
		Err:     ErrDimensionMismatch,
	}
}

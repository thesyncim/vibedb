//go:build norepl

package schemainstall

import "errors"

// Sentinel errors preserved under -tags norepl so pgwire error mapping keeps
// exact semantics without linking cluster or replication dependencies.
var (
	ErrConflict       = errors.New("schemainstall: request conflicts with durable state")
	ErrBound          = errors.New("schemainstall: configured bound reached")
	ErrOutcomeUnknown = errors.New("schemainstall: outcome is unknown")
)

// Package scratchlease re-exports github.com/thesyncim/vibemem/scratchlease.
package scratchlease

import vmsl "github.com/thesyncim/vibemem/scratchlease"

// Pool retains up to eight idle pointers. Its zero value is empty.
type Pool[T any] = vmsl.Pool[T]

// Elastic caches up to 64 idle buffers. Its zero value is empty.
type Elastic[T any] = vmsl.Elastic[T]

// WithFirst provides one inline buffer and retains up to 64 more on demand.
type WithFirst[T any] = vmsl.WithFirst[T]

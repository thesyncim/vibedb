package store

import "github.com/thesyncim/vibemem/intern"

// ValueInterner maps distinct raw value spans to dense uint32 identifiers
// backed by an append-only pointer-free arena in
// github.com/thesyncim/vibemem/intern.
type ValueInterner = intern.ValueInterner

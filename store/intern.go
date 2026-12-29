package store

import "github.com/thesyncim/vibemem/intern"

// KeyInterner maps object-key content to dense uint32 identifiers backed by
// an append-only pointer-free arena in github.com/thesyncim/vibemem/intern.
type KeyInterner = intern.KeyInterner

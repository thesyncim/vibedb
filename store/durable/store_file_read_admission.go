package durable

import "errors"

// ErrReadNotAdmitted reports that a ReadAdmission refused a located value
// before any of its bytes were copied. It is a caller resource refusal, never
// a storage failure.
var ErrReadNotAdmitted = errors.New("vibedb: read response was not admitted")

// ReadAdmissionScratchBytes is the fixed stack scratch an admitted read may
// decode one inline row into before admitting its exact length. A caller that
// bounds read memory charges it at admission, before the read starts.
const ReadAdmissionScratchBytes = 512

// ReadAdmission charges a point read for the exact value it is about to
// copy. AdmitRead runs after the key is located and the value length is known
// and before any value byte is appended; it may run while the reader holds a
// publication epoch or snapshot lease, so it must not block. It is called
// once per located value, and a second time with the JSON length when the
// caller asked for the document of a binary row; a missing key never calls it.
type ReadAdmission interface {
	AdmitRead(valueBytes int) bool
}

// Package replication encodes commands and their completion records for
// replicated state machines.
//
// The consensus layer supplies the term and log index and treats the
// command as opaque bytes. This package defines the bounded formats.
// Other packages transport, persist and apply commands and store results.
//
// Mutation order matters. Two writes to the same key retain their original
// positions. Encoders preserve every ordinal, including repeated keys.
//
// Decoders borrow their input. Keep it alive and unchanged through the last
// use of a view or iterator. Copying a view keeps the entire envelope alive.
// Before queuing or caching a result, copy only the fields you need into
// independent storage and discard the view. Borrowed slices have limited
// capacity so appending cannot overwrite a neighboring field. Treat the
// existing elements as read-only.
package replication

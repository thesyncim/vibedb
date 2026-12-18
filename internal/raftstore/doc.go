// Package raftstore persists Raft state in bounded write-ahead logs.
// [Store] manages an individual log. [NodeStore] manages a shared node log.
//
// Each individual WAL has an authenticated family manifest. To compact it,
// capture the active slot and build a sibling generation from a newer
// certified base. Sync and reopen the new generation before selecting it.
// Selection protects both the WAL and its matching SQL apply position.
//
// Activation first settles that SQL snapshot. It then atomically replaces
// the logical WAL file, syncs its parent directory and publishes the new
// active generation. Each generation authenticates its link to its parent.
//
// Offline replay verifies every captured source record but writes only the
// suffix after the new checkpoint. It reuses one preallocated staging area.
// Allow room for the source and replacement to coexist until activation.
// A deterministic stage and temporary source descriptors keep interrupted
// attempts from retaining a full generation each.
//
// Replay needs a fixed scan buffer, one source record in encrypted and
// decrypted form, one chunk and its bounded encoding, and a fixed number
// of entry descriptors.
//
// Durability is qualified on Linux and macOS. On other targets [Create]
// and [Open] fail before touching WAL files.
package raftstore

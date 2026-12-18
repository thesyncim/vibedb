// Package storeio reads and writes the pages used by store/durable.
//
// It manages the device, superblock, common page headers, directory and
// leaf layouts, checksums and copy-on-write commits. Start with
// docs/format.md for a tour of the disk layout. For an exact byte offset
// or encoding rule, follow the encoder and decoder for that page kind
// and check their golden tests. Those define the format when prose and
// code disagree.
package storeio

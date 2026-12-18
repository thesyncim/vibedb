// Package buildgate checks whether two peers can communicate and whether a
// build may modify an existing database.
//
// A grammar ID identifies an exact encoding. Its bytes have no version
// ordering. At startup the package derives the current wire and disk IDs
// from manifest/current.txt and the request ledger semantics digest.
// Changing either input changes the IDs.
//
// [CheckCompatibility] requires matching IDs and checks that each peer
// provides every capability the other requires. This path allocates no heap
// memory. Use [DiagnoseCompatibility] for details about a mismatch.
// [CheckCompatibilityWithBridge] also accepts explicitly trusted grammar
// pairs when the caller enables that policy.
//
// Disk adoption has a separate check. [AdoptDisk] inspects the target
// without writing to it. Mutation or repair requires a permit bound to
// that exact target identity.
package buildgate

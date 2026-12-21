package raftauthority

// RF3PolicyVersion selects the contract for new physical clusters only.
// Retained manifests and voter markers must keep their original version.
const RF3PolicyVersion = uint32(2)

// RF3GrantMillis binds each deployment version to exactly one promise.
// Zero denotes an unsupported version. Changing a live cluster's promise
// would invalidate the restart quarantine derived from its durable policy.
func RF3GrantMillis(version uint32) uint64 {
	switch version {
	case 1:
		return 5000
	case RF3PolicyVersion:
		return 500
	default:
		return 0
	}
}

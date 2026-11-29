package splitcontroller

import (
	"encoding/hex"
	"path/filepath"
	"strconv"
)

// SplitChildRegistryDirectory names the directory beneath a member root where
// that member's split children are created. Gateways planning a split and
// shards preparing or adopting its children share this one rule, so a
// descendant's member root is a pure function of its ancestors' roots.
const SplitChildRegistryDirectory = "split-children"

// SplitChildRegistryRoot is the child registry root of a member root.
func SplitChildRegistryRoot(memberRoot string) string {
	return filepath.Join(memberRoot, SplitChildRegistryDirectory)
}

// SplitChildRuntimeRoot is the directory holding one split child's WAL and SQL
// stage beneath a child registry root. An adopted child serves with this
// directory as its member root.
func SplitChildRuntimeRoot(registryRoot string, operation [32]byte, child uint8) string {
	var encoded [2 * len(operation)]byte
	hex.Encode(encoded[:], operation[:])
	return filepath.Join(registryRoot, string(encoded[:]), "child-"+strconv.Itoa(int(child)))
}

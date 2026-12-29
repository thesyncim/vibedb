package replread

import (
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
)

// ValidatePointReadTarget checks that relation refers to the live JSON base
// relation and that the caller-supplied primary paths, key, and raw value
// satisfy the descriptor bounds.
func ValidatePointReadTarget(
	base StoreIdentityView,
	relation replication.RelationID,
	primaryPaths [][]byte,
	key []byte,
	found bool,
	raw []byte,
	matchPaths func([][]byte, []string) bool,
	mismatchErr error,
) (RelationDescriptor, error) {
	if relation == 0 || int(relation) > len(base.Relations) ||
		int(base.RelationCount) != len(base.Relations) {
		return RelationDescriptor{}, fmt.Errorf("%w: relation %d is outside the live manifest", mismatchErr, relation)
	}
	descriptor := base.Relations[int(relation)-1]
	if relation != 1 || descriptor.Relation != uint16(relation) ||
		descriptor.Kind != RelationKindJSON ||
		descriptor.Table != base.UserTable {
		return RelationDescriptor{}, fmt.Errorf("%w: relation %d is not the live JSON base relation", mismatchErr, relation)
	}
	if !matchPaths(primaryPaths, base.UserPrimaryKeys) {
		return RelationDescriptor{}, fmt.Errorf("%w: primary path does not match the live relation", mismatchErr)
	}
	if len(key) == 0 || len(key) > descriptor.MaxKeyBytes {
		return RelationDescriptor{}, fmt.Errorf("%w: point key exceeds the live relation bound", mismatchErr)
	}
	if !found && len(raw) != 0 {
		return RelationDescriptor{}, fmt.Errorf("%w: a point miss cannot carry a value", mismatchErr)
	}
	if found && (len(raw) == 0 || len(raw) > descriptor.MaxDocBytes) {
		return RelationDescriptor{}, fmt.Errorf("%w: point value exceeds the live relation bound", mismatchErr)
	}
	return descriptor, nil
}

// ValidatePointReadDescriptorBounds verifies primary paths, key, and value
// bounds after live catalog metadata and manifest checks succeed.
func ValidatePointReadDescriptorBounds(
	descriptor RelationDescriptor,
	userPrimaryKeys []string,
	primaryPaths [][]byte,
	key []byte,
	found bool,
	raw []byte,
	matchPaths func([][]byte, []string) bool,
	mismatchErr error,
) error {
	if !matchPaths(primaryPaths, userPrimaryKeys) {
		return fmt.Errorf("%w: primary path does not match the live relation", mismatchErr)
	}
	if len(key) == 0 || len(key) > descriptor.MaxKeyBytes {
		return fmt.Errorf("%w: point key exceeds the live relation bound", mismatchErr)
	}
	if !found && len(raw) != 0 {
		return fmt.Errorf("%w: a point miss cannot carry a value", mismatchErr)
	}
	if found && (len(raw) == 0 || len(raw) > descriptor.MaxDocBytes) {
		return fmt.Errorf("%w: point value exceeds the live relation bound", mismatchErr)
	}
	return nil
}

// LayoutPrimaryKeysMatch reports whether a table layout's primary key(s) match want.
func LayoutPrimaryKeysMatch(primaryKey string, primaryKeys []string, want []string) bool {
	if len(want) == 1 && len(primaryKeys) <= 1 {
		return primaryKey == want[0]
	}
	return slices.Equal(primaryKeys, want)
}

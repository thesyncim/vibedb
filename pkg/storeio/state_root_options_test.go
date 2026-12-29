package storeio

import "testing"

// Catalog-content flags (tin declarations) follow the catalog: a later
// generation may set or clear them. Every other option is fixed at creation.
func TestOptionsFollowSeparatesCatalogFromFixedOptions(t *testing.T) {
	for _, tc := range []struct {
		name          string
		older, newer  uint32
		wantFollowing bool
	}{
		{"unchanged", StateOptionSchema, StateOptionSchema, true},
		{"tin declared", StateOptionSchema, StateOptionSchema | StateOptionTinIndexes, true},
		{"tin retained", StateOptionTinIndexes, StateOptionTinIndexes, true},
		{"tin cleared", StateOptionTinIndexes, 0, true},
		{"fixed option added", 0, StateOptionSkipIndexes, false},
		{"fixed option removed", StateOptionOpaqueValues, 0, false},
	} {
		if got := optionsFollow(tc.older, tc.newer); got != tc.wantFollowing {
			t.Fatalf("%s: optionsFollow(%b,%b)=%t", tc.name, tc.older, tc.newer, got)
		}
	}
}

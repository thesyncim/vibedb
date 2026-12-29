//go:build norepl

package driver

import (
	"github.com/thesyncim/vibedb/query"
)

// Minimal routing stubs for standalone norepl builds.

type clusterRouting struct{}

func (*clusterRouting) Binding(string) *placementBinding                 { return nil }
func (*clusterRouting) ValidatePlacementLocality(string, []string) error { return nil }
func (*clusterRouting) ValidateUniqueIndexLocality(string, string, []string) error {
	return nil
}

type placementBinding struct{}

type insertPreflightState struct {
	Text []byte
}

func (*insertPreflightState) Add(*placementBinding, []byte, int) error {
	return nil
}

func (*conn) clusterBinding(string) *placementBinding { return nil }

func (*conn) routeInsertSeedsWithBinding(*placementBinding, []seedDocument) error {
	return nil
}

func (*conn) routeInsertStagedWithBinding(*placementBinding, []stagedTxMutation) error {
	return nil
}

func (*conn) checkUpsertShardKeyImmutable(string, []byte, []byte) error {
	return nil
}

func (*conn) routeUpdate(*query.DMLStatement, []any, []byte) error {
	return nil
}

func (*conn) routeUpdateInto(_ *query.DMLStatement, _ []any, _ []byte, text []byte) ([]byte, error) {
	return text, nil
}

func (*conn) routeDelete(*query.DMLStatement, []any) error {
	return nil
}

package replread

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver"
	"github.com/thesyncim/vibedb/query"
)

// ValidateAndCompileCluster validates cfg and compiles its immutable routing table.
func ValidateAndCompileCluster(cfg distribution.ClusterConfig) (*repldriver.ClusterRouting, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return repldriver.NewClusterRouting(cfg)
}

// RouteInsertDocs validates that every document in items routes to a single
// physical shard under binding, reusing scratch text storage.
func RouteInsertDocs[T any](
	binding *repldriver.PlacementBinding,
	items []T,
	scratch []byte,
	docOf func(T) []byte,
) ([]byte, error) {
	if binding == nil {
		return scratch, nil
	}
	state := repldriver.InsertPreflightState{Text: scratch[:0]}
	defer func() { scratch = state.Text[:0] }()
	for i := range items {
		if err := state.Add(binding, docOf(items[i]), i); err != nil {
			return state.Text[:0], err
		}
	}
	return state.Text[:0], nil
}

// CheckUpsertShardKeyImmutable proves that a conflicting INSERT post-image
// remains on the current row's physical shard.
func CheckUpsertShardKeyImmutable(
	binding *repldriver.PlacementBinding,
	router *distribution.Router,
	current []byte,
	replacement []byte,
) error {
	if binding == nil {
		return nil
	}
	documents := [1][]byte{current}
	route, err := binding.InsertPreflight(documents[:])
	if err != nil {
		return err
	}
	return binding.CheckShardKeyImmutable(router, route, replacement)
}

// RouteUpdateInto enforces single-shard routing and shard-key immutability for
// a placed whole-document UPDATE using caller-owned text scratch.
func RouteUpdateInto(
	binding *repldriver.PlacementBinding,
	router *distribution.Router,
	statement *query.DMLStatement,
	args []any,
	document []byte,
	text []byte,
) ([]byte, error) {
	if binding == nil {
		return text, nil
	}
	program := binding.CompileBoundConstraintProgram(repldriver.MutationWhere(statement))
	route, err := program.SingleShardRoute(router, args)
	if err != nil {
		return text, err
	}
	return binding.CheckShardKeyImmutableInto(router, route, document, text[:0])
}

// RouteDelete enforces single-shard routing for a placed DELETE.
func RouteDelete(
	binding *repldriver.PlacementBinding,
	router *distribution.Router,
	statement *query.DMLStatement,
	args []any,
) error {
	if binding == nil {
		return nil
	}
	program := binding.CompileBoundConstraintProgram(repldriver.MutationWhere(statement))
	_, err := program.SingleShardRoute(router, args)
	return err
}

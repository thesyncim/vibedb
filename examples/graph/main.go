// Run with go run ./examples/graph.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/thesyncim/vibedb"
	"github.com/thesyncim/vibedb/graph"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	// Node IDs belong to this graph. Keep the IDs returned by AddNode.
	routes := graph.NewVGraphBuilder(1)
	porto, err := routes.AddNode(graph.NodeMeta{})
	if err != nil {
		return err
	}
	coimbra, err := routes.AddNode(graph.NodeMeta{})
	if err != nil {
		return err
	}
	lisbon, err := routes.AddNode(graph.NodeMeta{})
	if err != nil {
		return err
	}
	firstLeg := graph.Edge{Target: coimbra, Span: graph.InvalidSpanID}
	if err = routes.AddEdge(porto, firstLeg); err != nil {
		return err
	}
	toLisbon := graph.Edge{Target: lisbon, Span: graph.InvalidSpanID}
	if err = routes.AddEdge(coimbra, toLisbon); err != nil {
		return err
	}
	image, err := routes.SealBytes()
	if err != nil {
		return err
	}
	original, err := graph.OpenVGraphBytes(image)
	if err != nil {
		return err
	}
	defer original.Close()

	db := vibedb.OpenMemory()
	defer db.Close()
	distance, err := db.Prepare(ctx, "SELECT graph_distance(?, ?)")
	if err != nil {
		return err
	}
	defer distance.Close()
	args := []any{int64(porto), int64(lisbon)}
	if err = show(ctx, db, distance, args, original); err != nil {
		return err
	}

	// Replace the first leg with a direct service. Readers of the original
	// graph still see the two-leg route.
	edit, err := graph.NewDeltaBuilder(original, 2)
	if err != nil {
		return err
	}
	defer edit.Discard()
	removed, err := edit.TombstoneBaseEdgeMatching(porto, firstLeg)
	if err != nil {
		return err
	}
	if !removed {
		return fmt.Errorf("expected a Porto to Coimbra service")
	}
	if err = edit.AddEdge(porto, toLisbon); err != nil {
		return err
	}
	updated, err := edit.Build()
	if err != nil {
		return err
	}
	defer updated.Close()
	return show(ctx, db, distance, args, updated)
}

func show(ctx context.Context, db *vibedb.Session, distance *vibedb.Prepared, args []any, view graph.View) error {
	reader := graph.NewDistanceReader(view)
	defer reader.Close()
	if err := db.BindGraph(reader); err != nil {
		return err
	}
	defer db.BindGraph(nil)
	var rows vibedb.Cursor
	if err := distance.QueryInto(ctx, args, &rows); err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		return fmt.Errorf("missing distance result")
	}
	hops, ok := rows.Cell(0).Int64()
	if !ok {
		return fmt.Errorf("Lisbon is unreachable")
	}
	fmt.Printf("Generation %d, Porto to Lisbon, hops = %d\n", view.Generation(), hops)
	return nil
}

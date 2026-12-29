// Run with go run ./examples/graph.
package main

import (
	"fmt"
	"io"
	"log"
	"os"

	"github.com/thesyncim/vibegraph/graph"
)

func main() {
	if err := run(os.Stdout); err != nil {
		log.Fatal(err)
	}
}

const (
	metro graph.EdgeType = iota
	ferry
	bus
)

// In this toy timetable each leg has a fixed duration by mode.
// The cost of a path is the sum of its legs, with no waiting time.
func minutes(e graph.Edge) uint64 {
	return [...]uint64{metro: 4, ferry: 25, bus: 10}[e.Type]
}

func leg(to graph.NodeID, mode graph.EdgeType) graph.Edge {
	return graph.Edge{Target: to, Type: mode, Span: graph.InvalidSpanID}
}

func run(out io.Writer) error {
	// Each service runs in one direction. Keep the names outside the graph.
	// Harbor --metro--> Market --metro--> Central --metro--> Airport
	//    |                                                      ^
	//    +------------------------ferry-------------------------+
	builder := graph.NewVGraphBuilder(1)
	names := [...]string{"Harbor", "Market", "Central", "Airport"}
	var stops [len(names)]graph.NodeID
	for i := range names {
		id, err := builder.AddNode(graph.NodeMeta{})
		if err != nil {
			return err
		}
		stops[i] = id
	}
	harbor, market := stops[0], stops[1]
	central, airport := stops[2], stops[3]
	first := leg(market, metro)
	for _, service := range []struct {
		from graph.NodeID
		edge graph.Edge
	}{
		{harbor, first},
		{market, leg(central, metro)},
		{central, leg(airport, metro)},
		{harbor, leg(airport, ferry)},
	} {
		if err := builder.AddEdge(service.from, service.edge); err != nil {
			return err
		}
	}
	image, err := builder.SealBytes()
	if err != nil {
		return err
	}
	weekday, err := graph.OpenVGraphBytes(image)
	if err != nil {
		return err
	}
	defer weekday.Close()

	// Reuse both buffers. ShortestPathInto appends to the path it receives.
	var scratch graph.ShortestPathScratch
	var path []graph.NodeID
	show := func(label string, network graph.Analyzer, filter graph.EdgeFilter, weight func(graph.Edge) uint64) {
		var found bool
		var cost uint64
		path, cost, found = network.ShortestPathInto(harbor, airport, graph.DirOut, filter, weight, &scratch, path[:0])
		fmt.Fprint(out, label, ": ")
		if !found {
			fmt.Fprintln(out, "no route")
			return
		}
		for i, id := range path {
			if i > 0 {
				fmt.Fprint(out, " -> ")
			}
			fmt.Fprint(out, names[id])
		}
		if weight == nil {
			fmt.Fprintln(out)
		} else {
			fmt.Fprintf(out, " (%d min)\n", cost)
		}
	}
	all := graph.EdgeFilter{}
	show("Fewest legs", weekday, all, nil)
	show("Ferry only", weekday, graph.EdgeFilter{HasType: true, Type: ferry}, minutes)
	show("Fastest", weekday, all, minutes)

	// Track repairs close Harbor -> Market. A bus skips Market and
	// connects to the last metro leg. Weekday readers keep their view.
	edit, err := graph.NewDeltaBuilder(weekday, 2)
	if err != nil {
		return err
	}
	defer edit.Discard()
	removed, err := edit.TombstoneBaseEdgeMatching(harbor, first)
	if err != nil {
		return err
	}
	if !removed {
		return fmt.Errorf("missing Harbor to Market metro service")
	}
	if err := edit.AddEdge(harbor, leg(central, bus)); err != nil {
		return err
	}
	weekend, err := edit.Build()
	if err != nil {
		return err
	}
	defer weekend.Close()

	show("Weekend", weekend, all, minutes)
	show("Weekend, metro only", weekend, graph.EdgeFilter{HasType: true, Type: metro}, minutes)
	show("Weekday again", weekday, all, minutes)
	return nil
}

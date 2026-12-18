package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Run 1: sold a seat, 1 left
	// Run 2: sold a seat, 0 left
	// Run 3: sold out
	// On disk: rail.vdb  rail.vdb.jobs  rail.vdb.lock  rail.vdb.tables/
}

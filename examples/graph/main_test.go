package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Fewest legs: Harbor -> Airport
	// Ferry only: Harbor -> Airport (25 min)
	// Fastest: Harbor -> Market -> Central -> Airport (12 min)
	// Weekend: Harbor -> Central -> Airport (14 min)
	// Weekend, metro only: no route
	// Weekday again: Harbor -> Market -> Central -> Airport (12 min)
}

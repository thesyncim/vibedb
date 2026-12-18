package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// SQL      Leaving Harbor: metro to Market (4 min), ferry to Airport (25 min)
	// Search   Guides that mention a lounge: Airport (0.71), Central (0.68)
	// Vectors  Closest to food by the sea: Harbor (0.07), Market (0.22)
	// Graph    Harbor to Airport: Harbor > Market > Central > Airport (12 min)
	// Together A lounge from Harbor: Airport in 12 min, Central in 8 min
	//
	// Track repairs: reroute leg 10 as a bus to Central, in a transaction.
	//   Inside the transaction: Harbor > Central > Airport (14 min)
	//   After ROLLBACK:         Harbor > Market > Central > Airport (12 min)
	//   After COMMIT:           Harbor > Central > Airport (14 min)
	//   Search for closed:      Market
}

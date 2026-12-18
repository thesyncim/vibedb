package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// lounge               -> Airport (0.71), Central (0.68)
	// cafes                -> Market (1.23)
	// market AND NOT ferry -> Market (0.71)
	// "luggage lockers"    -> Central (1.18)
	// ferr*                -> Harbor (1.18)
	// escalator            -> no match
	// Market opens a lounge with one UPDATE.
	// lounge               -> Airport (0.37), Market (0.35), Central (0.35)
}

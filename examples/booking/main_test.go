package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Train 7 has 1 seat left.
	// Ana books a seat: confirmed, 0 left
	// Sam books a seat: sold out
}

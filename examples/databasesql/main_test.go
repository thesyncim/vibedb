package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Departures with free seats
	//   09:00  Lisbon  train 7   2 seats
	//   09:30  Braga   train 12  40 seats
	// Ana books 2 seats to Lisbon.
	// Sam asks for 1 seat to Lisbon: sold out.
	// Recorded: 1 booking, 2 seats
	// Departures with free seats
	//   09:30  Braga   train 12  40 seats
}

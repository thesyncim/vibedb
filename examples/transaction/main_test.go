package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Start:          09:00 has 0 free (Ana). 10:00 has 0 free.
	// Rebook Ana: the 10:00 is full, rolled back
	// After rollback: 09:00 has 0 free (Ana). 10:00 has 0 free.
	// Sam cancels his 10:00 ticket
	// Rebook Ana: committed
	// End:            09:00 has 1 free. 10:00 has 0 free (Ana).
}

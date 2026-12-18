package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Porto to Lisbon via Coimbra: 2 hops
	// Service 1 now runs direct: 1 hop
	// Service 1 is withdrawn: no route
}

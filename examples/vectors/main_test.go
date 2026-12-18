package main

import "os"

func Example() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
	// Output:
	// Food by the sea:  Harbor (0.07), Market (0.22)
	// Not Harbor again: Market (0.22), Central (0.39)
	// After Pier opens: Pier (0.00), Harbor (0.07)
	// After a restart:  Pier (0.00), Harbor (0.07)
}

// Command vibedb provides standalone snapshot operations for VibeDB databases.
package main

import (
	"os"

	"github.com/thesyncim/vibekit/runtimeopt"
)

func main() {
	_ = runtimeopt.Tune(runtimeopt.Config{})
	os.Exit(run(os.Args))
}

func run(args []string) int {
	if len(args) >= 2 && args[1] == "snapshot" {
		return runSnapshot(args[2:])
	}
	if len(args) < 2 {
		usage()
		return 2
	}
	return usageError(os.Stderr, "", "unknown command %q", args[1])
}

// usageLines is the synopsis of every vibedb command, in the order usage
// prints them; usageError prints the lines of the failing command.
var usageLines = [...]string{
	"vibedb snapshot --root DIR (--db FILE | --from HTTPS_URL) [--every INTERVAL]",
	"vibedb snapshot --root DIR (--listen ADDR --cert FILE --key FILE | --restore NEW_DIR [--version ID])",
}

func usage() { printUsageLines(os.Stderr, "") }

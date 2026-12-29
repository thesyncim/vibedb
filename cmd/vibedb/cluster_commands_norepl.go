//go:build norepl

package main

import (
	"fmt"
	"io"
	"os"
)

func runImport([]string) int {
	fmt.Fprintln(os.Stderr, "vibedb import: unavailable in norepl builds")
	return 1
}

func runClusterSubcommand(subcommand string, _ []string) int {
	switch subcommand {
	case "promote", "dev", "init-operator", "init-node", "rotate-cert", "policy",
		"version", "upgrade", "pitr", "backup", "doctor",
		"nodes", "join", "rebalance", "decommission", "status":
		fmt.Fprintf(os.Stderr, "vibedb cluster %s: unavailable in norepl builds\n", subcommand)
		return 1
	default:
		return usageError(os.Stderr, "cluster", "unknown cluster subcommand %q", subcommand)
	}
}

func lookupCommandUsage(string) func(io.Writer) {
	return nil
}

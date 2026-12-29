//go:build norepl

package main

import (
	"fmt"
	"os"
)

func runVerifyBackup([]string) int {
	fmt.Fprintln(os.Stderr, "error: subcommand backup is unavailable in norepl builds")
	return 1
}

func runVerifyPITR([]string) int {
	fmt.Fprintln(os.Stderr, "error: subcommand pitr is unavailable in norepl builds")
	return 1
}

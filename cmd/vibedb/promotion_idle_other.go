//go:build !norepl && !linux && !darwin

package main

import (
	"os"
	"time"
)

func voterReadable(*os.File, time.Duration) (bool, error) { return true, nil }

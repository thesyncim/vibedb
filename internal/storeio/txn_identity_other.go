//go:build (!linux && !darwin) || (!amd64 && !arm64)

package storeio

import "os"

func markerDirectory(*os.Root) *os.File               { return nil }
func (*TxnMarker) matchesEntry(*os.File, string) bool { return false }
func (*TxnMarker) matchesTable(*os.File) bool         { return false }

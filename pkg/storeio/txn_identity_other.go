//go:build !((linux || darwin) && (amd64 || arm64))

package storeio

import "github.com/thesyncim/vibekit/txnmarker"

func RegularEntryIdentity(path string) (dev, ino uint64, ok bool) {
	return txnmarker.RegularEntryIdentity(path)
}

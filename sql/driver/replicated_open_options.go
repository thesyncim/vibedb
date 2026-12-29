//go:build !norepl

package driver

import (
	"os"

	"github.com/thesyncim/vibedb/internal/repldriver"
)

// ReplicatedOpenOptions aliases repldriver.ReplicatedOpenOptions.
type ReplicatedOpenOptions = repldriver.ReplicatedOpenOptions

func replicatedOpeningOptions(options []ReplicatedOpenOptions) (ReplicatedOpenOptions, error) {
	return repldriver.ValidateReplicatedOpenOptions(options)
}

func lockReplicatedWriter(options ReplicatedOpenOptions, file *os.File) error {
	return options.LockWriter(file)
}

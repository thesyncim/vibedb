//go:build !nocolbert

package driver

import (
	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibevec/colbert"
)

func init() {
	ext.SetColBERTMaxSimFunc(colbert.MaxSimF32)
}

//go:build !nocolbert

package driver

import (
	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb/internal/colbert"
)

func init() {
	ext.SetColBERTMaxSimFunc(colbert.MaxSimF32)
}

//go:build !noext

package gatewayruntime

import (
	"crypto/tls"

	"github.com/thesyncim/vibedb/pgwire"
)

func configurePGTLS(pgOpts *pgwire.Options, cfg *tls.Config) {
	if cfg != nil {
		pgOpts.TLSConfig = clonePGTLSConfigWithALPN(cfg)
		pgOpts.RequireTLS = true
	}
}

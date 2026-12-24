//go:build norepl

package serviceauthz

import "context"

// FrontendConnectionContextCarrier lets protocol servers preserve connection
// context without pulling in cluster/replication dependencies under -tags norepl.
type FrontendConnectionContextCarrier interface {
	FrontendConnectionContext(context.Context) context.Context
}

// FrontendConnectionContextFromConn returns ctx (or carrier-provided context)
// when built with -tags norepl.
func FrontendConnectionContextFromConn(ctx context.Context, conn any) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	carrier, ok := conn.(FrontendConnectionContextCarrier)
	if !ok || carrier == nil {
		return ctx
	}
	return carrier.FrontendConnectionContext(ctx)
}

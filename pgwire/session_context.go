package pgwire

import "context"

// FrontendConnectionContextCarrier lets protocol servers preserve connection
// context across TLS and PostgreSQL startup without depending on cluster or
// authorization packages. The optional interface is intentionally structural
// so ordinary net.Conn users remain source compatible.
type FrontendConnectionContextCarrier interface {
	FrontendConnectionContext(context.Context) context.Context
}

// FrontendConnectionContextFromConn returns ctx, or the carrier-provided
// context when conn implements FrontendConnectionContextCarrier.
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

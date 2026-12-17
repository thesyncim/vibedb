//go:build !unix

package gatewayruntime

import "net"

// Keep the existing late bind on platforms without a Unix TCP descriptor.
type promotionPort struct{ address string }

func reservePromotionPort(address string) (*promotionPort, error) {
	return &promotionPort{address}, nil
}
func (p *promotionPort) listen() (net.Listener, error) { return net.Listen("tcp", p.address) }
func (p *promotionPort) close() error                  { return nil }

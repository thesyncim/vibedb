//go:build !unix

package pgwire

import "net"

// ListenReusePort falls back to binding a single standard listener on
// platforms without Unix SO_REUSEPORT support.
func ListenReusePort(network, addr string, _ int) ([]net.Listener, error) {
	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, err
	}
	return []net.Listener{ln}, nil
}

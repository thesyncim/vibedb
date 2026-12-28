package rf3cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

var (
	soakPeerIdentityOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}
	soakCertBaseTime    = time.Now().UTC().Add(-time.Hour)
)

type tlsAuthority struct {
	mu          sync.Mutex
	certificate *x509.Certificate
	key         *ecdsa.PrivateKey
	roots       *x509.CertPool
	serial      int64
}

func newTLSAuthority() (*tlsAuthority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "vibedb-rf3-soak-ca"},
		NotBefore:             soakCertBaseTime.Add(-24 * time.Hour),
		NotAfter:              soakCertBaseTime.Add(365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(raw)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &tlsAuthority{certificate: cert, key: key, roots: roots, serial: 1}, nil
}

func (a *tlsAuthority) profile(identity rafttransport.PeerIdentity) (*rafttransport.PeerTLS, error) {
	a.mu.Lock()
	a.serial++
	serial := a.serial
	a.mu.Unlock()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	ext, err := rafttransport.PeerIdentityExtension(soakPeerIdentityOID, identity)
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber:    big.NewInt(serial),
		Subject:         pkix.Name{CommonName: "vibedb-rf3-soak-node"},
		NotBefore:       soakCertBaseTime.Add(-24 * time.Hour),
		NotAfter:        soakCertBaseTime.Add(365 * 24 * time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		ExtraExtensions: []pkix.Extension{ext},
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, a.certificate, &key.PublicKey, a.key)
	if err != nil {
		return nil, err
	}
	return rafttransport.NewPeerTLS(rafttransport.PeerTLSOptions{
		IdentityOID: soakPeerIdentityOID,
		Identity:    identity,
		Certificate: tls.Certificate{
			Certificate: [][]byte{raw, a.certificate.Raw},
			PrivateKey:  key,
		},
		Roots: a.roots,
		Now:   time.Now,
	})
}

type trackedRaftConn struct {
	net.Conn
	fn   *faultNet
	from int
	to   int
	once sync.Once
}

func (tc *trackedRaftConn) Close() error {
	err := tc.Conn.Close()
	tc.once.Do(func() {
		tc.fn.mu.Lock()
		delete(tc.fn.raftConns, tc)
		tc.fn.mu.Unlock()
	})
	return err
}

type faultNet struct {
	mu           sync.RWMutex
	raftAddrs    [rf3Voters]string
	rpcAddrs     [rf3Voters]string
	virtualToIdx bytemap.Table[uint32]
	raftConns    map[*trackedRaftConn]struct{}
	nodeDown     [rf3Voters]atomic.Bool
	isolated     [rf3Voters]atomic.Bool
	delayNS      [rf3Voters]atomic.Int64
}

func newFaultNet() *faultNet {
	fn := &faultNet{
		raftConns: make(map[*trackedRaftConn]struct{}),
	}
	fn.virtualToIdx.Reserve(rf3Voters)
	for i := 0; i < rf3Voters; i++ {
		fn.virtualToIdx.PutString(logicalRPCAddr(i), uint32(i))
	}
	return fn
}

func (fn *faultNet) isolate(nodeIdx int) {
	fn.isolated[nodeIdx].Store(true)
	fn.mu.RLock()
	toClose := make([]*trackedRaftConn, 0, len(fn.raftConns))
	for c := range fn.raftConns {
		if c.from == nodeIdx || c.to == nodeIdx {
			toClose = append(toClose, c)
		}
	}
	fn.mu.RUnlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (fn *faultNet) heal(nodeIdx int) {
	fn.isolated[nodeIdx].Store(false)
}

func logicalRPCAddr(nodeIdx int) string {
	return fmt.Sprintf("127.0.0.1:%d", 19101+nodeIdx)
}

func (fn *faultNet) setAddrs(nodeIdx int, raftAddr, rpcAddr string) {
	fn.mu.Lock()
	fn.raftAddrs[nodeIdx] = raftAddr
	fn.rpcAddrs[nodeIdx] = rpcAddr
	fn.mu.Unlock()
}

func (fn *faultNet) dialRaft(ctx context.Context, fromIdx, toIdx int) (net.Conn, error) {
	if fn.nodeDown[fromIdx].Load() || fn.nodeDown[toIdx].Load() ||
		fn.isolated[fromIdx].Load() || fn.isolated[toIdx].Load() {
		return nil, errors.New("rf3cluster: peer node is unavailable or isolated")
	}
	if err := fn.maybeDelay(ctx, fromIdx, toIdx); err != nil {
		return nil, err
	}
	fn.mu.RLock()
	addr := fn.raftAddrs[toIdx]
	fn.mu.RUnlock()
	if addr == "" {
		return nil, errors.New("rf3cluster: peer address unavailable")
	}
	raw, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	tc := &trackedRaftConn{Conn: raw, fn: fn, from: fromIdx, to: toIdx}
	fn.mu.Lock()
	if fn.isolated[fromIdx].Load() || fn.isolated[toIdx].Load() || fn.nodeDown[fromIdx].Load() || fn.nodeDown[toIdx].Load() {
		fn.mu.Unlock()
		_ = raw.Close()
		return nil, errors.New("rf3cluster: peer node isolated during dial")
	}
	fn.raftConns[tc] = struct{}{}
	fn.mu.Unlock()
	return tc, nil
}

func (fn *faultNet) dialRPC(ctx context.Context, virtualAddr string) (net.Conn, error) {
	fn.mu.RLock()
	idx, ok := fn.virtualToIdx.GetString(virtualAddr)
	var realAddr string
	if ok {
		realAddr = fn.rpcAddrs[idx]
	}
	fn.mu.RUnlock()
	if !ok {
		return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", virtualAddr)
	}
	if fn.nodeDown[idx].Load() {
		return nil, errors.New("rf3cluster: target shard node is down")
	}
	if err := fn.maybeDelay(ctx, int(idx), int(idx)); err != nil {
		return nil, err
	}
	if realAddr == "" {
		return nil, errors.New("rf3cluster: target rpc address unavailable")
	}
	return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", realAddr)
}

func (fn *faultNet) maybeDelay(ctx context.Context, a, b int) error {
	d := fn.delayNS[a].Load()
	if db := fn.delayNS[b].Load(); db > d {
		d = db
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(time.Duration(d))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

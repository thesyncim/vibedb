//go:build !norepl

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/loopbackport"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type devChild struct {
	command     *exec.Cmd
	ready       chan error
	done        chan struct{}
	diagnostics *devDiagnostics
	waitMu      sync.Mutex
	waitErr     error
}

type devChildExit struct {
	name string
	err  error
}

// RF1 runs one member per role. RF3 embeds its gateway on each physical node.
// Both layouts share readiness, exit handling and cleanup of partial starts.
func serveDevCluster(ctx context.Context, m devClusterManifest, shardBinary string, diagnostics io.Writer, metricsListens, nodeArgs []string) error {
	count := len(m.NodeManifests)
	label := "physical node"
	switch m.Nodes {
	case devClusterRF1:
		if m.PhysicalNodes != 0 || len(m.Members) != 1 || len(m.LedgerMembers) != 1 || len(m.DataMembers) != 1 {
			return errDevCluster
		}
		if len(metricsListens) != 0 {
			return fmt.Errorf("%w: metrics endpoints require RF3 physical nodes", errDevCluster)
		}
		count, label = 3, "child"
	case devClusterRF3:
		if count != int(m.PhysicalNodes) || count != devClusterPhysicalNodes3 && count != devClusterPhysicalNodes6 {
			return errDevCluster
		}
		if len(metricsListens) != 0 && len(metricsListens) != count {
			return fmt.Errorf("%w: --metrics-http-listens needs exactly %d endpoints", errDevCluster, count)
		}
	default:
		return errDevCluster
	}

	children := make([]*devChild, 0, count)
	exits := make(chan devChildExit, count)
	defer func() {
		stopDevChildren(children)
		if diagnostics != nil {
			for index, child := range children {
				fmt.Fprintf(diagnostics, "development %s %d (%s), last %d bytes:\n%s\n",
					label, index+1, filepath.Base(child.command.Path), devChildDiagnosticBytes, child.diagnostics.String())
			}
		}
	}()
	start := func(name string, args []string, marker string) error {
		child, err := startDevChild(shardBinary, args, marker)
		if err != nil {
			return err
		}
		children = append(children, child)
		watchDevChildExit(exits, name, child)
		return nil
	}
	if m.Nodes == devClusterRF1 {
		for _, role := range []struct {
			name   string
			member devClusterMember
		}{{"catalog", m.Members[0]}, {"request-ledger", m.LedgerMembers[0]}, {"data", m.DataMembers[0]}} {
			args := []string{"serve-rf3", "-manifest", role.member.ServeManifest}
			name := fmt.Sprintf("%s shard member %d", role.name, role.member.Member)
			if err := start(name, args, "vibedb-shard RF1-development-only-no-HA ready"); err != nil {
				return err
			}
		}
	} else {
		ddlSocket, err := devPhysicalDDLSocket(m)
		if err != nil {
			return err
		}
		for index, node := range m.NodeManifests {
			args := []string{"serve-node", "-manifest", node.ServeManifest, "-reload-prepared-groups"}
			args = append(args, nodeArgs...)
			if len(metricsListens) != 0 {
				args = append(args, "-metrics-http-listen", metricsListens[index])
			}
			if err := start(fmt.Sprintf("physical node %d", index+1), args, "vibedb-shard RF3 ready"); err != nil {
				return err
			}
		}
		if ddlSocket != "" {
			stopDDL, err := startDevDDL(ctx, m, shardBinary, children, ddlSocket, nodeArgs)
			if err != nil {
				return err
			}
			defer stopDDL()
		}
	}
	for _, child := range children {
		if err := waitDevReadyOrExit(ctx, child, exits); err != nil {
			return err
		}
	}
	if m.Nodes == devClusterRF1 {
		fmt.Fprintf(os.Stdout, "VibeDB development RF1 ready (no HA): %s\n", m.DataMembers[0].Native)
	} else {
		fmt.Fprintf(os.Stdout, "VibeDB development RF3 physical cluster ready: %s (%d nodes)\n", m.ClientEndpoint, m.PhysicalNodes)
	}
	select {
	case <-ctx.Done():
		return nil
	case exit := <-exits:
		return errors.Join(fmt.Errorf("%s exited", exit.name), exit.err)
	}
}

// Every PostgreSQL listener must resolve DDL to the same supervisor on the
// first physical node. Only that supervisor can change the local inventory.
func devPhysicalDDLSocket(manifest devClusterManifest) (string, error) {
	if len(manifest.NodeManifests) == 0 {
		return "", errDevCluster
	}
	var socket string
	for index, node := range manifest.NodeManifests {
		raw, err := readDevFile(node.ServeManifest, 4<<20)
		if err != nil {
			return "", err
		}
		fields, err := devManifestFields(raw, nil)
		if err != nil {
			return "", errors.Join(errDevCluster, err)
		}
		gatewayRaw, ok := fields.get("gateway")
		if !ok || len(gatewayRaw) == 0 {
			return "", errDevCluster
		}
		var gatewayConfig devGatewayConfig
		if err := vibejson.Unmarshal(gatewayRaw, &gatewayConfig); err != nil {
			return "", errors.Join(errDevCluster, err)
		}
		if gatewayConfig.PGListen == "" {
			if gatewayConfig.PGDDLSocket != "" {
				return "", fmt.Errorf("%w: PostgreSQL DDL socket without listener on physical node %d", errDevCluster, index+1)
			}
			continue
		}
		want := filepath.Join(filepath.Dir(manifest.NodeManifests[0].ServeManifest), "pg-ddl.sock")
		if gatewayConfig.PGDDLSocket != want || index > 0 && (!gatewayConfig.ControlParticipantOnly ||
			gatewayConfig.DDLOwnerNode != manifest.GatewayNode || gatewayConfig.DDLOwnerAddress != manifest.ClientEndpoint) {
			return "", fmt.Errorf("%w: PostgreSQL DDL ownership must resolve to physical node 1", errDevCluster)
		}
		socket = gatewayConfig.PGDDLSocket
	}
	return socket, nil
}

func watchDevChildExit(exits chan<- devChildExit, name string, child *devChild) {
	go func() {
		<-child.done
		err := child.waitError()
		if tail := child.diagnostics.String(); tail != "" {
			err = errors.Join(err, fmt.Errorf("last child output (at most %d bytes):\n%s", devChildDiagnosticBytes, tail))
		}
		exits <- devChildExit{name: name, err: err}
	}()
}

func waitDevReadyOrExit(ctx context.Context, child *devChild, exits <-chan devChildExit) error {
	timer := time.NewTimer(devReadyTimeout)
	defer timer.Stop()
	select {
	case err := <-child.ready:
		return err
	case exit := <-exits:
		return errors.Join(fmt.Errorf("%s exited before cluster readiness", exit.name), exit.err)
	case <-timer.C:
		return errors.New("development cluster readiness timeout")
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
func startDevChild(binary string, args []string, marker string) (*devChild, error) {
	return startDevChildInput(binary, args, marker, nil)
}
func startDevChildInput(binary string, args []string, marker string, input io.Reader, extra ...*os.File) (*devChild, error) {
	if len(marker) == 0 || len(marker) > devChildReadyMarkerBytes {
		return nil, errors.New("invalid development child readiness marker")
	}
	diagnostics := &devDiagnostics{maximum: devChildDiagnosticBytes}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	command := exec.Command(binary, args...)
	command.Stdin = input
	command.ExtraFiles = extra
	// Own both streams so exec.Wait cannot hang on an inherited stdout pipe
	// held by a descendant after the supervised process has exited.
	command.Stdout = writer
	command.Stderr = writer
	child := &devChild{command: command, ready: make(chan error, 1), done: make(chan struct{}), diagnostics: diagnostics}
	if err = command.Start(); err != nil {
		reader.Close()
		writer.Close()
		return nil, err
	}
	writer.Close()
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		defer reader.Close()
		captureDevChildOutput(reader, diagnostics, marker, child.ready)
	}()
	go func() {
		err := command.Wait()
		// Preserve final fatal output before publishing the exit, but bound
		// draining if a descendant inherited either stream.
		timer := time.AfterFunc(devChildLogDrainTimeout, func() { _ = reader.Close() })
		<-drained
		timer.Stop()
		child.waitMu.Lock()
		child.waitErr = err
		child.waitMu.Unlock()
		close(child.done)
	}()
	return child, nil
}

func captureDevChildOutput(reader io.Reader, diagnostics *devDiagnostics, marker string, ready chan<- error) {
	var buffer [4096 + devChildReadyMarkerBytes]byte
	markerBytes := []byte(marker)
	overlap, found := 0, false
	for {
		n, err := reader.Read(buffer[overlap : overlap+4096])
		if n != 0 {
			_, _ = diagnostics.Write(buffer[overlap : overlap+n])
			total := overlap + n
			if !found && bytes.Contains(buffer[:total], markerBytes) {
				found = true
				ready <- nil
			}
			if !found {
				overlap = min(len(marker)-1, total)
				copy(buffer[:overlap], buffer[total-overlap:total])
			} else {
				overlap = 0
			}
		}
		if err != nil {
			if !found {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				ready <- errors.Join(errors.New(diagnostics.String()), err)
			}
			return
		}
	}
}

func (child *devChild) waitError() error {
	child.waitMu.Lock()
	defer child.waitMu.Unlock()
	return child.waitErr
}
func waitDevReady(ctx context.Context, child *devChild) error {
	timer := time.NewTimer(devReadyTimeout)
	defer timer.Stop()
	select {
	case err := <-child.ready:
		return err
	case <-timer.C:
		return errors.New("development cluster readiness timeout")
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
func stopDevChildren(children []*devChild) {
	stopDevChildrenWithin(children, 10*time.Second)
}

// All children share one shutdown deadline. Waiting a fresh grace period per
// child can outlive the supervisor's own stop budget and leave writers orphaned.
func stopDevChildrenWithin(children []*devChild, grace time.Duration) {
	live := make([]*devChild, 0, len(children))
	for i := len(children) - 1; i >= 0; i-- {
		child := children[i]
		if child == nil || child.command == nil || child.command.Process == nil {
			continue
		}
		live = append(live, child)
		_ = child.command.Process.Signal(syscall.SIGTERM)
	}
	if len(live) == 0 {
		return
	}
	done := make(chan struct{})
	go func() {
		for _, child := range live {
			<-child.done
		}
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
		return
	case <-timer.C:
		for _, child := range live {
			select {
			case <-child.done:
			default:
				_ = child.command.Process.Kill()
			}
		}
		<-done
	}
}

type devDiagnostics struct {
	mu      sync.Mutex
	data    []byte
	maximum int
	write   int
	count   int
}

func (d *devDiagnostics) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	inputBytes := len(p)
	if d.maximum <= 0 || len(p) == 0 {
		return inputBytes, nil
	}
	if d.data == nil {
		d.data = make([]byte, d.maximum)
	}
	if len(p) >= d.maximum {
		copy(d.data, p[len(p)-d.maximum:])
		d.write, d.count = 0, d.maximum
		return inputBytes, nil
	}
	first := copy(d.data[d.write:], p)
	copy(d.data, p[first:])
	d.write = (d.write + len(p)) % d.maximum
	d.count = min(d.maximum, d.count+len(p))
	return inputBytes, nil
}
func (d *devDiagnostics) String() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.count == 0 {
		return ""
	}
	start := (d.write - d.count + d.maximum) % d.maximum
	var tail strings.Builder
	tail.Grow(d.count)
	first := min(d.count, d.maximum-start)
	tail.Write(d.data[start : start+first])
	tail.Write(d.data[:d.count-first])
	return tail.String()
}

func reserveDevPorts(count int, reservedAddresses ...string) ([]string, error) {
	return reserveDevPortsUsing(count, reservedAddresses, net.Listen)
}

func reserveDevPortsUsing(count int, reservedAddresses []string, listen func(string, string) (net.Listener, error)) (addresses []string, err error) {
	if count < 0 {
		return nil, errDevCluster
	}
	var seen bytemap.Set
	seen.Reserve(len(reservedAddresses))
	for _, address := range reservedAddresses {
		if address == "" {
			continue
		}
		if !validDevPGAddress(address) || !seen.AddString(address) {
			return nil, fmt.Errorf("%w: requested listener endpoints must be distinct literal loopback addresses", errDevCluster)
		}
	}
	listeners := make([]net.Listener, 0, count+seen.Len())
	defer func() {
		for index := len(listeners) - 1; index >= 0; index-- {
			err = errors.Join(err, listeners[index].Close())
		}
		if err != nil {
			addresses = nil
		}
	}()
	// Hold every caller-requested binding (PostgreSQL and observability HTTP)
	// while choosing internal ports so no shard or gateway listener collides
	// with them. Binding the actual addresses also handles address-family
	// aliases according to the same socket rules used by the child processes.
	for _, address := range reservedAddresses {
		if address == "" {
			continue
		}
		listener, listenErr := listen("tcp", address)
		if listenErr != nil {
			return nil, fmt.Errorf("reserve requested listener %q: %w", address, listenErr)
		}
		listeners = append(listeners, listener)
	}
	addresses = make([]string, count)
	for index := range addresses {
		listener, listenErr := loopbackport.Listen(listen)
		if listenErr != nil {
			return nil, listenErr
		}
		listeners = append(listeners, listener)
		addresses[index] = listener.Addr().String()
	}
	return addresses, nil
}

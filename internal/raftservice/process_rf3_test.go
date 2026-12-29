//go:build darwin || linux

package raftservice_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	processAuthorityEnv        = "VIBEDB_RF3_TEST_AUTHORITY"
	processRestartEnvironment  = "VIBEDB_RF3_RESTART"
	processHelperEnvironment   = "VIBEDB_RF3_PROCESS_HELPER"
	processMemberEnvironment   = "VIBEDB_RF3_PROCESS_MEMBER"
	processRootEnvironment     = "VIBEDB_RF3_PROCESS_ROOT"
	processPeersEnvironment    = "VIBEDB_RF3_PROCESS_PEERS"
	processRosterEnvironment   = "VIBEDB_RF3_PROCESS_ROSTER"
	processPeerKeysEnvironment = "VIBEDB_RF3_PROCESS_PEER_KEYS"
	processCAEnvironment       = "VIBEDB_RF3_PROCESS_CA"
	processCertEnvironment     = "VIBEDB_RF3_PROCESS_CERT"
	processKeyEnvironment      = "VIBEDB_RF3_PROCESS_CERT_KEY"
	processWALIDEnvironment    = "VIBEDB_RF3_PROCESS_WAL_KEY_ID"
	processWrappedEnvironment  = "VIBEDB_RF3_PROCESS_WAL_WRAPPED"
	processMaterialEnvironment = "VIBEDB_RF3_PROCESS_WAL_MATERIAL"
	processRoleEnvironment     = "VIBEDB_RF3_PROCESS_ROLE"

	processPeerListenerFD   = 3
	processNativeListenerFD = 4
	processControlFD        = 5
	processStatusFD         = 6
	processVoters           = 3
	processMaxStatusBytes   = 8 << 10
	processStableLeaderTime = 1100 * time.Millisecond
)

type processRuntimeRole uint8

const (
	processDataRole processRuntimeRole = iota
	processCatalogRole
)

func (role processRuntimeRole) environmentValue() string {
	if role == processCatalogRole {
		return "catalog"
	}
	return "data"
}

func processRuntimeRoleFromEnvironment() (processRuntimeRole, error) {
	switch os.Getenv(processRoleEnvironment) {
	case "", "data":
		return processDataRole, nil
	case "catalog":
		return processCatalogRole, nil
	default:
		return 0, errors.New("invalid process runtime role")
	}
}

var processPeerIdentityOID = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1, 1}

var errProcessStrictAllocation = errors.New("RF3 process gate requires strict durable allocation")

// TestRF3NativeServingThreeProcessRecoveryEvidence exercises real OS process
// isolation, follower catch-up, client-side response suppression, exact replay,
// and acknowledged-result survival. It deliberately does not claim a child-side
// cut between quorum/apply/socket write or natural election; those require the
// next fault-hook and membership qualification. Two fresh clusters keep every
// destructive kill within the implemented fixed-membership boundary.
func TestRF3NativeServingThreeProcessRecoveryEvidence(t *testing.T) {
	if os.Getenv(processHelperEnvironment) != "" {
		return
	}
	t.Run("follower catch-up and post-apply response loss", func(t *testing.T) {
		cluster, err := startProcessRF3Cluster(t)
		if errors.Is(err, errProcessStrictAllocation) {
			t.Skip(err)
		}
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			cluster.close(t)
			cluster.logDiagnostics(t)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		ctx = processAuthorizedContext(t, ctx)
		leader := cluster.elect(t, ctx, 1)
		client := newFaultProcessClient(t, cluster)
		session := newProcessNativeSession(t, cluster.route(), client, 0x91,
			serviceauthz.CapabilityDataWrite)
		if _, err := session.Open(ctx, 2_000_000_000_000_000_000); err != nil {
			t.Fatalf("open native session: %v", err)
		}

		follower := uint64(1)
		if follower == leader {
			follower = 2
		}
		beforeFollower, err := cluster.probe(ctx, follower)
		if err != nil {
			t.Fatalf("probe follower before stop: %v", err)
		}
		cluster.signal(t, follower, syscall.SIGSTOP)
		firstKey := processOrderedKey(t, `"caught-up"`)
		first, err := session.Put(ctx, firstKey, []byte(`{"id":"caught-up","value":1}`))
		if err != nil {
			t.Fatalf("Put with one stopped follower: %v", err)
		}
		cluster.signal(t, follower, syscall.SIGCONT)
		cluster.waitCommittedApplied(
			t, ctx, follower, first.Outcome.AppliedIndex, beforeFollower.CheckpointApplied,
		)

		client.resetAttempts()
		leader = cluster.waitLeader(t, ctx)
		client.arm(leader, faultAfterDecodedResponseBeforeClientDelivery)
		secondKey := processOrderedKey(t, `"retry-exact"`)
		started := time.Now()
		second, err := session.Put(ctx, secondKey, []byte(`{"id":"retry-exact","value":2}`))
		if err != nil {
			t.Fatalf("Put across post-apply leader kill: %v", err)
		}
		if elapsed := time.Since(started); elapsed > 20*time.Second {
			t.Fatalf("post-apply failover took %v", elapsed)
		}
		attempts, hidden := client.snapshot()
		if len(attempts) < 2 || len(hidden) == 0 {
			t.Fatalf("proposal attempts=%d hidden completion bytes=%d", len(attempts), len(hidden))
		}
		for ordinal := 1; ordinal < len(attempts); ordinal++ {
			if !bytes.Equal(attempts[0], attempts[ordinal]) {
				t.Fatalf("retry %d changed exact command bytes", ordinal)
			}
		}
		if !bytes.Equal(hidden, second.Completion.Bytes()) {
			t.Fatal("retry returned a different deterministic completion")
		}
		if second.Completion.ResultCode != replicatedstate.ResultApplied || session.Status().Pending {
			t.Fatalf("Put result=%+v session=%+v", second, session.Status())
		}

		// Replaying the captured canonical bytes through the native executor is
		// another deterministic lookup, not a second logical application.
		replayed, err := client.executor.Propose(ctx, cluster.route(), attempts[0])
		if err != nil {
			t.Fatalf("replay acknowledged exact command: %v", err)
		}
		if !bytes.Equal(replayed.Completion, hidden) {
			t.Fatal("acknowledged replay completion changed")
		}
	})

	t.Run("acknowledged response then kill before next proposal", func(t *testing.T) {
		cluster, err := startProcessRF3Cluster(t)
		if errors.Is(err, errProcessStrictAllocation) {
			t.Skip(err)
		}
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			cluster.close(t)
			cluster.logDiagnostics(t)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		ctx = processAuthorizedContext(t, ctx)
		leader := cluster.elect(t, ctx, 1)
		client := newFaultProcessClient(t, cluster)
		session := newProcessNativeSession(t, cluster.route(), client, 0x92,
			serviceauthz.CapabilityDataWrite)
		if _, err := session.Open(ctx, 2_000_000_000_000_000_000); err != nil {
			t.Fatalf("open native session: %v", err)
		}
		key := processOrderedKey(t, `"ack-survives"`)
		acknowledged, err := session.Put(ctx, key, []byte(`{"id":"ack-survives","value":3}`))
		if err != nil {
			t.Fatalf("acknowledged Put: %v", err)
		}
		if acknowledged.Outcome.AppliedIndex == 0 {
			t.Fatal("Put did not report a durable applied index")
		}

		client.resetAttempts()
		client.arm(leader, faultKillBeforeClientProposal)
		started := time.Now()
		deleted, err := session.Delete(ctx, key)
		if err != nil {
			t.Fatalf("Delete after pre-admission leader kill: %v", err)
		}
		if elapsed := time.Since(started); elapsed > 20*time.Second {
			t.Fatalf("bounded failover took %v", elapsed)
		}
		attempts, _ := client.snapshot()
		if len(attempts) < 2 {
			t.Fatalf("pre-admission cut produced %d proposal attempts", len(attempts))
		}
		for ordinal := 1; ordinal < len(attempts); ordinal++ {
			if !bytes.Equal(attempts[0], attempts[ordinal]) {
				t.Fatalf("retry %d changed exact Delete bytes", ordinal)
			}
		}
		if deleted.Completion.ResultCode != replicatedstate.ResultApplied || session.Status().Pending {
			t.Fatalf("Delete result=%+v session=%+v", deleted, session.Status())
		}
	})
}

// TestRF3NativeServingProcessHelper is entered only by the parent test binary.
// All authority, listener, roster, and key inputs are required environment or
// inherited descriptors; there is deliberately no production credential or
// endpoint fallback.
func TestRF3NativeServingProcessHelper(t *testing.T) {
	if os.Getenv(processHelperEnvironment) != "1" {
		return
	}
	status := os.NewFile(processStatusFD, "rf3-process-status")
	control := os.NewFile(processControlFD, "rf3-process-control")
	if status == nil || control == nil {
		t.Fatal("missing inherited process control descriptors")
	}
	defer status.Close()
	defer control.Close()
	sendStatus := func(format string, values ...any) {
		message := strings.ReplaceAll(fmt.Sprintf(format, values...), "\n", "; ")
		if len(message) > processMaxStatusBytes {
			message = message[:processMaxStatusBytes]
		}
		_, _ = fmt.Fprintln(status, message)
	}

	member, err := strconv.ParseUint(os.Getenv(processMemberEnvironment), 10, 64)
	if err != nil || member == 0 || member > processVoters {
		sendStatus("E invalid member")
		t.Fatalf("invalid process member %q", os.Getenv(processMemberEnvironment))
	}
	role, err := processRuntimeRoleFromEnvironment()
	if err != nil {
		sendStatus("E role: %v", err)
		t.Fatal(err)
	}
	peerListener, err := inheritedProcessListener(processPeerListenerFD, "rf3-peer-listener")
	if err != nil {
		sendStatus("E peer listener: %v", err)
		t.Fatal(err)
	}
	nativeListener, err := inheritedProcessListener(processNativeListenerFD, "rf3-native-listener")
	if err != nil {
		_ = peerListener.Close()
		sendStatus("E native listener: %v", err)
		t.Fatal(err)
	}

	var (
		runtime    *raftmember.Runtime
		base       clusterdriver.ReplicatedShardStoreIdentity
		readSource raftservice.ReadSource
		buildErr   error
	)
	if role == processDataRole {
		runtime, base, readSource, buildErr = buildProcessRuntime(
			os.Getenv(processRootEnvironment), member,
		)
	} else {
		runtime, base, readSource, buildErr = buildProcessRuntimeForRole(
			os.Getenv(processRootEnvironment), member, role,
		)
	}
	if errors.Is(buildErr, storeio.ErrStrictAllocationUnsupported) ||
		errors.Is(buildErr, raftstore.ErrPlatformUnsupported) {
		_ = peerListener.Close()
		_ = nativeListener.Close()
		sendStatus("S %v", buildErr)
		return
	}
	if buildErr != nil {
		_ = peerListener.Close()
		_ = nativeListener.Close()
		sendStatus("E runtime: %v", buildErr)
		t.Fatal(buildErr)
	}

	links := &processPeerLinks{Listener: peerListener, live: make(map[*processPeerConn]struct{})}
	var metrics raftservice.ProgressMetrics
	peer, pulse, err := buildProcessPeer(runtime, base, readSource, links, member, &metrics)
	if err != nil {
		_ = runtime.Close()
		_ = nativeListener.Close()
		sendStatus("E peer: %v", err)
		t.Fatal(err)
	}
	server, err := shardservice.NewReplicatedServer(peer.Owner(), 64<<20, 15*time.Second)
	if err != nil {
		_ = runtime.Close()
		_ = nativeListener.Close()
		sendStatus("E native server: %v", err)
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	peerDone := make(chan error, 1)
	nativeDone := make(chan error, 1)
	go func() { peerDone <- peer.Run(ctx) }()
	go func() {
		if os.Getenv("VIBEDB_RF3_GUEST") == "1" {
			nativeDone <- serveGuestCoordinator(ctx, server, nativeListener)
			return
		}
		nativeDone <- server.ServeLoopbackDevelopment(ctx, nativeListener, 64)
	}()
	select {
	case <-peer.Started():
	case <-time.After(15 * time.Second):
		cancel()
		sendStatus("E peer start timeout")
		t.Fatal("peer start timeout")
	}
	if !peer.Running() {
		cancel()
		sendStatus("E peer did not publish")
		t.Fatal("peer did not publish")
	}

	stopPulse := make(chan struct{})
	go processPulse(stopPulse, pulse)
	commands := make(chan byte, 1)
	controlErrors := make(chan error, 1)
	go readProcessControl(control, commands, controlErrors)
	sendStatus("R %x", runtime.Identity().RelationManifestDigest)

	running := true
	peerReturned := false
	nativeReturned := false
	for running {
		select {
		case command := <-commands:
			switch command {
			case 'A':
				sendStatus("A %d", metrics.Snapshot().AuthorityReadHits)
			case 'P', 'H':
				links.partition(command == 'P')
				sendStatus("%c", command)
			case 'C':
				campaignCtx, campaignCancel := context.WithTimeout(ctx, 10*time.Second)
				err := peer.Owner().Campaign(campaignCtx, runtime.Identity().Group)
				campaignCancel()
				if err != nil {
					sendStatus("E campaign: %v", err)
				} else {
					sendStatus("C")
				}
			case 'D':
				probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
				state, err := peer.Owner().Probe(probeCtx, runtime.Identity().Group)
				probeCancel()
				if err != nil {
					sendStatus("D error=%v", err)
				} else {
					sendStatus(
						"D member=%d term=%d leader=%d commit=%d applied=%d checkpoint=%d",
						state.Status.MemberID, state.Status.Term, state.Status.LeaderID,
						state.Status.Commit, state.Status.Applied, state.Status.CheckpointApplied,
					)
				}
			case 'Q':
				sendStatus("Q")
				running = false
			default:
				sendStatus("E unknown control %d", command)
			}
		case err := <-controlErrors:
			sendStatus("E control stopped: %v", err)
			t.Errorf("process control stopped before shutdown: %v", err)
			running = false
		case err := <-peerDone:
			peerReturned = true
			if ctx.Err() == nil {
				sendStatus("E peer stopped: %v", err)
				t.Errorf("authenticated peer runtime stopped before shutdown: %v", err)
			}
			running = false
		case err := <-nativeDone:
			nativeReturned = true
			if ctx.Err() == nil {
				sendStatus("E native stopped: %v", err)
				t.Errorf("native shard server stopped before shutdown: %v", err)
			}
			running = false
		}
	}
	serverStats := server.Stats()
	_, _ = fmt.Fprintf(os.Stderr,
		"rf3 proposal diagnostics unknown-submit=%d unknown-abandoned=%d invalid-completion=%d invalid-deterministic=%d completion-reasons=%d deterministic-reasons=%d deterministic-code=%d deterministic-applied=%d deterministic-state-applied=%d\n",
		serverStats.ProposalUnknownSubmit, serverStats.ProposalUnknownAbandoned,
		serverStats.ProposalInvalidCompletion, serverStats.ProposalInvalidDeterministic,
		serverStats.ProposalInvalidCompletionReasons,
		serverStats.ProposalInvalidDeterministicReasons,
		serverStats.ProposalInvalidDeterministicCode,
		serverStats.ProposalInvalidDeterministicApplied,
		serverStats.ProposalInvalidDeterministicState,
	)
	close(stopPulse)
	cancel()
	select {
	case <-peer.Done():
	case <-time.After(15 * time.Second):
		t.Fatal("peer runtime did not join")
	}
	if !peerReturned {
		select {
		case <-peerDone:
		case <-time.After(15 * time.Second):
			t.Fatal("authenticated peer runtime Run did not return")
		}
	}
	if !nativeReturned {
		select {
		case <-nativeDone:
		case <-time.After(15 * time.Second):
			t.Fatal("native shard server did not join")
		}
	}
}

type processCredential struct {
	certificate string
	key         string
}

type processChild struct {
	member     uint64
	command    *exec.Cmd
	control    *os.File
	statusFile *os.File
	status     *bufio.Reader
	exited     chan struct{}
	diagnostic *boundedProcessDiagnostic

	mu      sync.Mutex
	waitErr error
	paused  bool
	killed  bool
}

type processRF3Cluster struct {
	children        [processVoters]*processChild
	peerAddresses   [processVoters]string
	nativeAddresses [processVoters]string
	commandFence    raftservice.CommandFence
	routeValue      gateway.ReplicatedRoute
	closed          bool
	mu              sync.Mutex
}

func startProcessRF3Cluster(t testing.TB) (*processRF3Cluster, error) {
	return startProcessRF3ClusterForRole(t, processDataRole)
}

func startProcessCatalogRF3Cluster(t testing.TB) (*processRF3Cluster, error) {
	return startProcessRF3ClusterForRole(t, processCatalogRole)
}

func startProcessRF3ClusterForRole(
	t testing.TB, role processRuntimeRole,
) (*processRF3Cluster, error) {
	t.Helper()
	if role != processDataRole && role != processCatalogRole {
		return nil, errors.New("invalid RF3 process role")
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	root := t.TempDir()
	credentials, caPath, err := writeProcessCredentials(root)
	if err != nil {
		return nil, err
	}
	cluster := &processRF3Cluster{}
	t.Cleanup(func() { cluster.close(t) })

	peerListeners := make([]*net.TCPListener, processVoters)
	nativeListeners := make([]*net.TCPListener, processVoters)
	defer func() {
		for index := 0; index < processVoters; index++ {
			if peerListeners[index] != nil {
				_ = peerListeners[index].Close()
			}
			if nativeListeners[index] != nil {
				_ = nativeListeners[index].Close()
			}
		}
	}()
	for index := 0; index < processVoters; index++ {
		if os.Getenv("VIBEDB_RF3_VM_RUNNER") != "" {
			cluster.peerAddresses[index] = fmt.Sprintf("192.0.2.%d:8100", index+2)
			cluster.nativeAddresses[index] = fmt.Sprintf("192.0.2.%d:8200", index+2)
			continue
		}
		peerListeners[index], err = net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
		if err != nil {
			return nil, err
		}
		nativeListeners[index], err = net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
		if err != nil {
			return nil, err
		}
		cluster.peerAddresses[index] = peerListeners[index].Addr().String()
		cluster.nativeAddresses[index] = nativeListeners[index].Addr().String()
	}

	roster := processRosterText()
	material := make([]byte, 32)
	for index := range material {
		material[index] = byte(index + 1)
	}
	for index := 0; index < processVoters; index++ {
		member := uint64(index + 1)
		command := exec.Command(executable, "-test.run=^TestRF3NativeServingProcessHelper$", "-test.v")

		// The helper receives only this gate's explicit authority and keying
		// material. It cannot accidentally inherit a developer's production
		// credentials or satisfy a missing test input from the parent process.
		command.Env = []string{
			processHelperEnvironment + "=1",
			processAuthorityEnv + "=" + os.Getenv(processAuthorityEnv),
			processRoleEnvironment + "=" + role.environmentValue(),
			processMemberEnvironment + "=" + strconv.FormatUint(member, 10),
			processRootEnvironment + "=" + filepath.Join(root, fmt.Sprintf("member-%d", member)),
			processPeersEnvironment + "=" + strings.Join(cluster.peerAddresses[:], ","),
			processRosterEnvironment + "=" + roster,
			processCAEnvironment + "=" + caPath,
			processPeerKeysEnvironment + "=" + processCredentialPins(t, credentials[:]),
			processCertEnvironment + "=" + credentials[index].certificate,
			processKeyEnvironment + "=" + credentials[index].key,
			processWALIDEnvironment + "=rf3-process-test-key",
			processWrappedEnvironment + "=" + hex.EncodeToString([]byte("explicit-test-wrapped-key")),
			processMaterialEnvironment + "=" + hex.EncodeToString(material),
		}
		if err := os.MkdirAll(filepath.Join(root, fmt.Sprintf("member-%d", member)), 0o700); err != nil {
			return nil, err
		}
		if runner := os.Getenv("VIBEDB_RF3_VM_RUNNER"); runner != "" {
			vm := exec.Command(runner, "boot", executable)
			vm.Env = command.Env
			command = vm
		}
		child, err := startRF3Child(member, command, peerListeners[index], nativeListeners[index])
		if err != nil {
			return nil, err
		}
		cluster.children[index] = child
		if peerListeners[index] == nil {
			continue
		}
		peerListeners[index].Close()
		peerListeners[index] = nil
		nativeListeners[index].Close()
		nativeListeners[index] = nil
	}
	for _, child := range cluster.children {
		if err := cluster.ready(child); err != nil {
			return cluster, err
		}
	}
	cluster.routeValue, err = processRoleRoute(role, cluster.nativeAddresses, cluster.commandFence)
	if err != nil {
		return cluster, err
	}
	return cluster, nil
}

func startRF3Child(member uint64, command *exec.Cmd, peer, native *net.TCPListener) (*processChild, error) {
	if peer != nil {
		peerFile, err := peer.File()
		if err != nil {
			return nil, err
		}
		defer peerFile.Close()
		nativeFile, err := native.File()
		if err != nil {
			return nil, err
		}
		defer nativeFile.Close()
		command.ExtraFiles = []*os.File{peerFile, nativeFile}
	}
	controlRead, controlWrite, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer controlRead.Close()
	statusRead, statusWrite, err := os.Pipe()
	if err != nil {
		controlWrite.Close()
		return nil, err
	}
	defer statusWrite.Close()
	command.ExtraFiles = append(command.ExtraFiles, controlRead, statusWrite)
	diagnostic := newBoundedProcessDiagnostic(64 << 10)
	command.Stdout = diagnostic
	command.Stderr = diagnostic
	if err := command.Start(); err != nil {
		controlWrite.Close()
		statusRead.Close()
		return nil, err
	}
	child := &processChild{
		member: member, command: command, control: controlWrite,
		statusFile: statusRead, status: bufio.NewReader(statusRead),
		exited: make(chan struct{}), diagnostic: diagnostic,
	}

	go func() {
		err := command.Wait()
		child.mu.Lock()
		child.waitErr = err
		child.mu.Unlock()
		close(child.exited)
	}()
	return child, nil
}

func (cluster *processRF3Cluster) ready(child *processChild) error {
	timeout := 30 * time.Second
	if os.Getenv("VIBEDB_RF3_VM_RUNNER") != "" {
		timeout = 90 * time.Second
	}
	line, err := child.readStatus(timeout)
	if err != nil {
		return fmt.Errorf(
			"member %d readiness: %w%s", child.member, err, child.exitedDiagnostic(),
		)
	}
	switch {
	case strings.HasPrefix(line, "R "):
		encoded := line[2:]
		var digest [32]byte
		if len(encoded) != hex.EncodedLen(len(digest)) {
			return fmt.Errorf(
				"member %d readiness manifest length = %d", child.member, len(encoded),
			)
		}
		decoded, decodeErr := hex.Decode(digest[:], []byte(encoded))
		if decodeErr != nil {
			return fmt.Errorf(
				"member %d readiness manifest: %w", child.member, decodeErr,
			)
		}
		if decoded != len(digest) || digest == ([32]byte{}) {
			return fmt.Errorf(
				"member %d readiness manifest is incomplete", child.member,
			)
		}
		fence := processCommandFence(digest)
		if cluster.commandFence == (raftservice.CommandFence{}) {
			cluster.commandFence = fence
		} else if cluster.commandFence != fence {
			return fmt.Errorf(
				"member %d advertised another portable relation manifest", child.member,
			)
		}
	case strings.HasPrefix(line, "S "):
		return fmt.Errorf("%w: %s", errProcessStrictAllocation, line[2:])
	default:
		return fmt.Errorf("member %d readiness: %s", child.member, line)
	}
	return nil
}

// Restart only a reaped child with its original test credentials, addresses
// and data directory. No bootstrap files are recreated on this path.
func (cluster *processRF3Cluster) restart(t testing.TB, member uint64) {
	t.Helper()
	old := cluster.child(member)
	if old == nil || !old.hasExited() {
		t.Fatal("restart requires an exited member")
	}
	old.control.Close()
	old.statusFile.Close()
	rebind := func(address string) *net.TCPListener {
		addr, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			t.Fatal(err)
		}
		// While nothing listens there, an outgoing connection of this machine,
		// such as a peer that dials the member, can hold the port for a moment.
		ln, err := net.ListenTCP("tcp", addr)
		for deadline := time.Now().Add(10 * time.Second); errors.Is(err, syscall.EADDRINUSE) && time.Now().Before(deadline); {
			time.Sleep(10 * time.Millisecond)
			ln, err = net.ListenTCP("tcp", addr)
		}
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	peer := rebind(cluster.peerAddresses[member-1])
	defer peer.Close()
	native := rebind(cluster.nativeAddresses[member-1])
	defer native.Close()
	cmd := exec.Command(old.command.Path, old.command.Args[1:]...)
	cmd.Env = append(slices.Clone(old.command.Env), processRestartEnvironment+"=1")
	child, err := startRF3Child(member, cmd, peer, native)
	if err != nil {
		t.Fatal(err)
	}
	cluster.children[member-1] = child
	if err := cluster.ready(child); err != nil {
		t.Fatal(err)
	}
}

func (cluster *processRF3Cluster) route() gateway.ReplicatedRoute {
	route := cluster.routeValue
	route.Replicas = append([]gateway.ReplicatedEndpoint(nil), route.Replicas...)
	return route
}

func (cluster *processRF3Cluster) elect(t testing.TB, ctx context.Context, member uint64) uint64 {
	t.Helper()
	cluster.campaign(t, member)
	return cluster.waitLeader(t, ctx)
}

func (cluster *processRF3Cluster) campaign(t testing.TB, member uint64) {
	t.Helper()
	child := cluster.child(member)
	if child == nil {
		t.Fatalf("campaign missing member %d", member)
	}
	if _, err := child.control.Write([]byte{'C'}); err != nil {
		t.Fatalf("campaign member %d: %v", member, err)
	}
	line, err := child.readStatus(15 * time.Second)
	if err != nil || line != "C" {
		t.Fatalf("campaign member %d response=%q err=%v", member, line, err)
	}
}

func (cluster *processRF3Cluster) waitLeader(t testing.TB, ctx context.Context) uint64 {
	t.Helper()
	return cluster.waitLeaderExcept(t, ctx, 0)
}

func (cluster *processRF3Cluster) waitLeaderExcept(t testing.TB, ctx context.Context, isolated uint64) uint64 {
	t.Helper()
	var observed [processVoters]string
	for ctx.Err() == nil {
		leader := uint64(0)
		consistent := true
		alive := 0
		for member := uint64(1); member <= processVoters; member++ {
			child := cluster.child(member)
			if member == isolated || child == nil || child.hasExited() || child.isPaused() {
				continue
			}
			alive++
			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			state, err := cluster.probe(probeCtx, member)
			cancel()
			if err == nil {
				observed[member-1] = fmt.Sprintf(
					"term=%d leader=%d commit=%d applied=%d", state.Fence.Term,
					state.LeaderID, state.Commit, state.Applied,
				)
			} else {
				observed[member-1] = err.Error()
			}
			if err != nil || state.LeaderID == 0 {
				consistent = false
				break
			}
			if leader == 0 {
				leader = state.LeaderID
			} else if leader != state.LeaderID {
				consistent = false
				break
			}
		}
		if consistent && alive >= 2 && leader != 0 && leader != isolated {
			leaderChild := cluster.child(leader)
			if leaderChild != nil && !leaderChild.hasExited() {
				probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				state, err := cluster.probe(probeCtx, leader)
				cancel()
				if err == nil && state.Fence.MemberID == state.LeaderID {
					return leader
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf(
		"wait for RF3 leader: %v; observed=%q owner=%q",
		context.Cause(ctx), observed, cluster.debugOwnerStates(),
	)
	return 0
}

func (cluster *processRF3Cluster) waitStableLeader(t testing.TB, ctx context.Context) uint64 {
	t.Helper()
	var leader, term uint64
	stableSince := time.Now()
	for ctx.Err() == nil {
		observedLeader := cluster.waitLeader(t, ctx)
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		state, err := cluster.probe(probeCtx, observedLeader)
		cancel()
		if err != nil || state.LeaderID != observedLeader || state.Fence.MemberID != observedLeader {
			leader, term = 0, 0
			stableSince = time.Now()
			continue
		}
		if leader != observedLeader || term != state.Fence.Term {
			leader, term = observedLeader, state.Fence.Term
			stableSince = time.Now()
		} else if time.Since(stableSince) >= processStableLeaderTime {
			return leader
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("wait for stable RF3 leader: %v", context.Cause(ctx))
	return 0
}

func (cluster *processRF3Cluster) probe(
	ctx context.Context,
	member uint64,
) (shardservice.ReplicatedMemberState, error) {
	fence, ok := cluster.probeFence()
	if !ok || member == 0 || member > processVoters {
		return shardservice.ReplicatedMemberState{}, shardservice.ErrReplicatedWire
	}
	connection, err := (&net.Dialer{}).DialContext(ctx, "tcp", cluster.nativeAddresses[member-1])
	if err != nil {
		return shardservice.ReplicatedMemberState{}, err
	}
	defer connection.Close()
	response, err := shardservice.RoundTripReplicated(ctx, connection, &shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe,
		Fence:     fence,
	})
	if err != nil {
		return shardservice.ReplicatedMemberState{}, err
	}
	if response == nil || response.Kind != shardservice.ReplicatedHandshake || !response.HasState {
		if response == nil {
			return shardservice.ReplicatedMemberState{}, shardservice.ErrReplicatedWire
		}
		return shardservice.ReplicatedMemberState{}, fmt.Errorf(
			"%w: kind=%d refusal=%d state=%t", shardservice.ErrReplicatedWire,
			response.Kind, response.Refusal, response.HasState,
		)
	}
	return response.State, nil
}

func (cluster *processRF3Cluster) probeFence() (shardservice.ReplicatedFence, bool) {
	if cluster == nil {
		return shardservice.ReplicatedFence{}, false
	}
	route := cluster.routeValue
	valid := route.Distribution != "" && route.Shard != "" &&
		route.Group.ClusterID != ([16]byte{}) &&
		route.Group.ClusterIncarnation != ([16]byte{}) &&
		route.Group.TopologyRecoveryEpoch != 0 &&
		route.Group.ShardIncarnation != ([16]byte{}) &&
		route.Group.GroupID != ([16]byte{}) && route.AllocationGeneration != 0 &&
		route.Command.Valid()
	if !valid {
		return shardservice.ReplicatedFence{}, false
	}
	return shardservice.ReplicatedFence{
		Group: route.Group, AllocationGeneration: route.AllocationGeneration,
		Command: route.Command,
	}, true
}

func (cluster *processRF3Cluster) waitCommittedApplied(
	t testing.TB,
	ctx context.Context,
	member, index, minimumCheckpoint uint64,
) {
	t.Helper()
	var observed string
	for ctx.Err() == nil {
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		state, err := cluster.probe(probeCtx, member)
		cancel()
		if err == nil {
			observed = fmt.Sprintf(
				"term=%d leader=%d commit=%d applied=%d checkpoint=%d",
				state.Fence.Term, state.LeaderID, state.Commit, state.Applied, state.CheckpointApplied,
			)
		} else {
			observed = err.Error()
		}
		// Applied is the durable-before-visible replicated-state publication.
		// CheckpointApplied is the independently certified WAL-retention floor;
		// replay-backed machines may intentionally leave it below the newest
		// durable apply until a later checkpoint group closes.
		if err == nil && state.Commit >= index && state.Applied >= index &&
			state.CheckpointApplied >= minimumCheckpoint {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf(
		"member %d did not catch up through applied index %d: %v; observed=%s owner=%q",
		member, index, context.Cause(ctx), observed, cluster.debugOwnerStates(),
	)
}

func (cluster *processRF3Cluster) killAndElect(t testing.TB, member uint64) uint64 {
	t.Helper()
	cluster.kill(t, member)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for candidate := uint64(1); candidate <= processVoters; candidate++ {
		child := cluster.child(candidate)
		if candidate != member && child != nil && !child.hasExited() && !child.isPaused() {
			cluster.campaign(t, candidate)
			break
		}
	}
	return cluster.waitLeader(t, ctx)
}

func (cluster *processRF3Cluster) kill(t testing.TB, member uint64) {
	t.Helper()
	child := cluster.child(member)
	if child == nil || child.hasExited() {
		return
	}
	err := child.command.Process.Kill()
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("kill member %d: %v", member, err)
	}
	if err == nil {
		child.mu.Lock()
		child.killed = true
		child.mu.Unlock()
	}
	select {
	case <-child.exited:
	case <-time.After(15 * time.Second):
		t.Fatalf("member %d did not exit after SIGKILL", member)
	}
}

func (cluster *processRF3Cluster) signal(t testing.TB, member uint64, signal os.Signal) {
	t.Helper()
	child := cluster.child(member)
	if child == nil || child.hasExited() {
		t.Fatalf("signal missing member %d", member)
	}
	if err := child.command.Process.Signal(signal); err != nil {
		t.Fatalf("signal member %d: %v", member, err)
	}
	child.mu.Lock()
	child.paused = signal == syscall.SIGSTOP
	child.mu.Unlock()
}

func (cluster *processRF3Cluster) close(t testing.TB) {
	t.Helper()
	if cluster == nil {
		return
	}
	cluster.mu.Lock()
	if cluster.closed {
		cluster.mu.Unlock()
		return
	}
	cluster.closed = true
	cluster.mu.Unlock()
	for _, child := range cluster.children {
		if child == nil || child.hasExited() {
			continue
		}
		_ = child.command.Process.Signal(syscall.SIGCONT)
		_, _ = child.control.Write([]byte{'Q'})
	}
	for _, child := range cluster.children {
		if child == nil {
			continue
		}
		select {
		case <-child.exited:
		case <-time.After(15 * time.Second):
			if err := child.command.Process.Kill(); err == nil {
				child.mu.Lock()
				child.killed = true
				child.mu.Unlock()
			}
			select {
			case <-child.exited:
			case <-time.After(5 * time.Second):
				t.Errorf("member %d process cleanup timed out", child.member)
			}
		}
		child.mu.Lock()
		waitErr := child.waitErr
		killed := child.killed
		child.mu.Unlock()
		if killed && waitErr == nil {
			t.Errorf("member %d exited cleanly after SIGKILL", child.member)
		}
		if !killed && waitErr != nil {
			t.Errorf("member %d process exited unsuccessfully: %v%s", child.member, waitErr, child.exitedDiagnostic())
		}
		_ = child.control.Close()
		_ = child.statusFile.Close()
	}
}

func (cluster *processRF3Cluster) logDiagnostics(t testing.TB) {
	t.Helper()
	if cluster == nil || !t.Failed() {
		return
	}
	for _, child := range cluster.children {
		if child == nil || child.diagnostic == nil {
			continue
		}
		if diagnostic := strings.TrimSpace(child.diagnostic.String()); diagnostic != "" {
			t.Logf("member %d bounded child diagnostics:\n%s", child.member, diagnostic)
		}
	}
}

func (cluster *processRF3Cluster) child(member uint64) *processChild {
	if member == 0 || member > processVoters {
		return nil
	}
	return cluster.children[member-1]
}

func (cluster *processRF3Cluster) debugOwnerStates() [processVoters]string {
	var states [processVoters]string
	for index, child := range cluster.children {
		if child == nil {
			states[index] = "not running"
			continue
		}
		if child.hasExited() {
			line, err := child.readStatus(100 * time.Millisecond)
			remaining, remainingErr := io.ReadAll(child.status)
			states[index] = fmt.Sprintf(
				"exited status=%q remaining=%q err=%v/%v%s",
				line, strings.TrimSpace(string(remaining)), err, remainingErr, child.exitedDiagnostic(),
			)
			continue
		}
		if child.isPaused() {
			states[index] = "paused"
			continue
		}
		if _, err := child.control.Write([]byte{'D'}); err != nil {
			states[index] = err.Error()
			continue
		}
		line, err := child.readStatus(12 * time.Second)
		if err != nil {
			states[index] = err.Error()
		} else {
			states[index] = line
		}
	}
	return states
}

func (child *processChild) readStatus(timeout time.Duration) (string, error) {
	if child == nil || child.statusFile == nil || child.status == nil || timeout <= 0 {
		return "", errors.New("invalid process status reader")
	}
	if err := child.statusFile.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return "", err
	}
	line, readErr := child.status.ReadString('\n')
	clearErr := child.statusFile.SetReadDeadline(time.Time{})
	return strings.TrimSpace(line), errors.Join(readErr, clearErr)
}

func (child *processChild) hasExited() bool {
	select {
	case <-child.exited:
		return true
	default:
		return false
	}
}

func (child *processChild) isPaused() bool {
	child.mu.Lock()
	paused := child.paused
	child.mu.Unlock()
	return paused
}

func (child *processChild) exitedDiagnostic() string {
	if child == nil || !child.hasExited() {
		return ""
	}
	child.mu.Lock()
	waitErr := child.waitErr
	child.mu.Unlock()
	diagnostic := ""
	if child.diagnostic != nil {
		diagnostic = strings.TrimSpace(child.diagnostic.String())
	}
	if diagnostic == "" {
		return fmt.Sprintf(" (child exit: %v)", waitErr)
	}
	return fmt.Sprintf(" (child exit: %v; output: %s)", waitErr, diagnostic)
}

type boundedProcessDiagnostic struct {
	mu       sync.Mutex
	bytes    []byte
	maxBytes int
}

func newBoundedProcessDiagnostic(maxBytes int) *boundedProcessDiagnostic {
	return &boundedProcessDiagnostic{bytes: make([]byte, 0, maxBytes), maxBytes: maxBytes}
}

func (diagnostic *boundedProcessDiagnostic) Write(source []byte) (int, error) {
	written := len(source)
	diagnostic.mu.Lock()
	defer diagnostic.mu.Unlock()
	if len(source) >= diagnostic.maxBytes {
		diagnostic.bytes = append(diagnostic.bytes[:0], source[len(source)-diagnostic.maxBytes:]...)
		return written, nil
	}
	overflow := len(diagnostic.bytes) + len(source) - diagnostic.maxBytes
	if overflow > 0 {
		copy(diagnostic.bytes, diagnostic.bytes[overflow:])
		diagnostic.bytes = diagnostic.bytes[:len(diagnostic.bytes)-overflow]
	}
	diagnostic.bytes = append(diagnostic.bytes, source...)
	return written, nil
}

func (diagnostic *boundedProcessDiagnostic) String() string {
	diagnostic.mu.Lock()
	defer diagnostic.mu.Unlock()
	return string(diagnostic.bytes)
}

type processFaultStage uint8

const (
	faultNone processFaultStage = iota
	faultKillBeforeClientProposal
	faultAfterDecodedResponseBeforeClientDelivery
)

type faultProcessClient struct {
	base     gateway.TCPReplicatedClient
	executor *gateway.ReplicatedExecutor
	cluster  *processRF3Cluster
	t        testing.TB

	mu       sync.Mutex
	stage    processFaultStage
	member   uint64
	attempts [][]byte
	hidden   []byte
	trace    []processProposalTrace
	last     gateway.ReplicatedResult
	hasLast  bool
}

type processProposalTrace struct {
	Member uint64
	Kind   shardservice.ReplicatedResponseKind
	Leader uint64
	Term   uint64
	Failed bool
}

func newFaultProcessClient(t testing.TB, cluster *processRF3Cluster) *faultProcessClient {
	t.Helper()
	client := &faultProcessClient{cluster: cluster, t: t,
		base: gateway.TCPReplicatedClient{Dial: func(
			ctx context.Context, address string,
		) (net.Conn, error) {
			var dialer net.Dialer
			return dialer.DialContext(ctx, "tcp", address)
		}},
	}
	executor, err := gateway.NewReplicatedExecutor(client, 8, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	client.executor = executor
	return client
}

func (client *faultProcessClient) DoReplicated(
	ctx context.Context,
	endpoint gateway.ReplicatedEndpoint,
	request *shardservice.ReplicatedRequest,
) (*shardservice.ReplicatedResponse, error) {
	address := endpoint.Address
	member := client.memberAt(address)
	isMutation := false
	if request != nil && request.Operation == shardservice.ReplicatedPropose {
		command, err := replication.OpenCommand(request.Command)
		isMutation = err == nil && command.Kind() == replication.CommandMutationBatch
		if isMutation {
			client.mu.Lock()
			client.attempts = append(client.attempts, append([]byte(nil), request.Command...))
			client.mu.Unlock()
		}
	}
	stage := faultNone
	client.mu.Lock()
	if isMutation && member == client.member && client.stage != faultNone {
		stage = client.stage
		client.stage = faultNone
	}
	client.mu.Unlock()
	if stage == faultKillBeforeClientProposal {
		client.cluster.killAndElect(client.t, member)
		return nil, &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), request.Command...), Cause: io.ErrUnexpectedEOF,
		}
	}
	response, err := client.base.DoReplicated(ctx, endpoint, request)
	if isMutation {
		trace := processProposalTrace{Member: member, Failed: err != nil}
		if response != nil {
			trace.Kind = response.Kind
			if response.HasState {
				trace.Leader = response.State.LeaderID
				trace.Term = response.State.Fence.Term
			}
		}
		client.mu.Lock()
		client.trace = append(client.trace, trace)
		if err == nil && response != nil && response.Kind == shardservice.ReplicatedCompletion {
			client.last = gateway.ReplicatedResult{
				Outcome: response.Outcome, State: response.State,
				Completion: append(client.last.Completion[:0], response.Completion...),
			}
			client.hasLast = true
		}
		client.mu.Unlock()
	}
	if stage == faultAfterDecodedResponseBeforeClientDelivery && err == nil && response != nil &&
		response.Kind == shardservice.ReplicatedCompletion {
		client.mu.Lock()
		client.hidden = append(client.hidden[:0], response.Completion...)
		client.mu.Unlock()
		client.cluster.killAndElect(client.t, member)
		return nil, &raftservice.UnknownOutcomeError{
			Command: append([]byte(nil), request.Command...), Cause: io.ErrUnexpectedEOF,
		}
	}
	return response, err
}

func (client *faultProcessClient) memberAt(address string) uint64 {
	for index, candidate := range client.cluster.nativeAddresses {
		if candidate == address {
			return uint64(index + 1)
		}
	}
	return 0
}

func (client *faultProcessClient) arm(member uint64, stage processFaultStage) {
	client.mu.Lock()
	client.member = member
	client.stage = stage
	client.hidden = client.hidden[:0]
	client.mu.Unlock()
}

func (client *faultProcessClient) resetAttempts() {
	client.mu.Lock()
	client.attempts = client.attempts[:0]
	client.hidden = client.hidden[:0]
	client.trace = client.trace[:0]
	client.last = gateway.ReplicatedResult{}
	client.hasLast = false
	client.mu.Unlock()
}

func (client *faultProcessClient) lastProposalResult() (gateway.ReplicatedResult, bool) {
	client.mu.Lock()
	defer client.mu.Unlock()
	result := client.last
	result.Completion = append([]byte(nil), result.Completion...)
	return result, client.hasLast
}

func (client *faultProcessClient) proposalTrace() []processProposalTrace {
	client.mu.Lock()
	defer client.mu.Unlock()
	return append([]processProposalTrace(nil), client.trace...)
}

func (client *faultProcessClient) snapshot() ([][]byte, []byte) {
	client.mu.Lock()
	defer client.mu.Unlock()
	attempts := make([][]byte, len(client.attempts))
	for index := range client.attempts {
		attempts[index] = append([]byte(nil), client.attempts[index]...)
	}
	return attempts, append([]byte(nil), client.hidden...)
}

func newProcessNativeSession(
	t testing.TB,
	route gateway.ReplicatedRoute,
	client *faultProcessClient,
	clientSeed byte,
	capability serviceauthz.Capability,
) *gateway.NativeSession {
	return newProcessNativeSessionForPlacement(
		t, route, client, clientSeed, capability, "orders", "0000-ffff",
	)
}

func newProcessCatalogSession(
	t testing.TB,
	route gateway.ReplicatedRoute,
	client *faultProcessClient,
	clientSeed byte,
	capability serviceauthz.Capability,
) *gateway.NativeSession {
	return newProcessNativeSessionForPlacement(
		t, route, client, clientSeed, capability, "catalog", "controlplane",
	)
}

func newProcessNativeSessionForPlacement(
	t testing.TB,
	route gateway.ReplicatedRoute,
	client *faultProcessClient,
	clientSeed byte,
	capability serviceauthz.Capability,
	distributionName distribution.DistributionName,
	shardID distribution.ShardID,
) *gateway.NativeSession {
	t.Helper()
	session, err := gateway.NewNativeSession(gateway.NativeSessionOptions{
		Executor: client.executor, Route: route,
		Distribution: string(distributionName), Shard: string(shardID),
		Tenant: []byte("process-test-tenant"), ClientID: replication.ID128{clientSeed},
		ProposalCapability: capability,
		Resolver:           gateway.BaseRelationResolver{Relation: 1},
		MaxRelationBatches: 4, MaxMutations: 8,
		InitialCommandBytes: 512, MaxCommandBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func processRequestAuthority() serviceauthz.Authority {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	return authority
}

func processAuthorizedContext(t testing.TB, ctx context.Context) context.Context {
	t.Helper()
	bound, err := serviceauthz.WithAuthority(ctx, processRequestAuthority())
	if err != nil {
		t.Fatal(err)
	}
	return bound
}

func processOrderedKey(t testing.TB, source string) []byte {
	t.Helper()
	key, ok := orderedkey.AppendJSONString(nil, []byte(source), orderedkey.Ascending)
	if !ok {
		t.Fatalf("encode ordered key %q", source)
	}
	return key
}

func inheritedProcessListener(descriptor uintptr, name string) (net.Listener, error) {
	if os.Getenv("VIBEDB_RF3_GUEST") == "1" {
		if descriptor == processPeerListenerFD {
			return net.Listen("tcp4", ":8100")
		}
		return net.Listen("tcp4", ":8200")
	}
	file := os.NewFile(descriptor, name)
	if file == nil {
		return nil, errors.New("missing inherited listener")
	}
	listener, err := net.FileListener(file)
	closeErr := file.Close()
	if err != nil {
		return nil, errors.Join(err, closeErr)
	}
	return listener, closeErr
}

func readProcessControl(control *os.File, commands chan<- byte, failures chan<- error) {
	var command [1]byte
	for {
		_, err := io.ReadFull(control, command[:])
		if err != nil {
			failures <- err
			return
		}
		commands <- command[0]
	}
}

func processPulse(stop <-chan struct{}, pulse chan<- struct{}) {
	// A tick is a logical Raft clock edge, not a scheduler poll. A 50 ms edge
	// leaves authenticated streams and strict WAL persistence enough wall time
	// to deliver votes before followers reach their randomized election limit,
	// including under intentionally slow CI filesystems.
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			select {
			case pulse <- struct{}{}:
			default:
			}
		}
	}
}

func buildProcessRuntime(
	root string,
	member uint64,
) (*raftmember.Runtime, clusterdriver.ReplicatedShardStoreIdentity, raftservice.ReadSource, error) {
	return buildProcessRuntimeForRole(root, member, processDataRole)
}

func buildProcessRuntimeForRole(
	root string,
	member uint64,
	role processRuntimeRole,
) (*raftmember.Runtime, clusterdriver.ReplicatedShardStoreIdentity, raftservice.ReadSource, error) {
	if root == "" || member == 0 || member > processVoters {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, errors.New("invalid process runtime identity")
	}
	if role != processDataRole && role != processCatalogRole {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, errors.New("invalid process runtime role")
	}
	identity := processStoreIdentityForRole(role, member)
	key, err := processWALKeyFromEnvironment()
	if err != nil {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, err
	}
	options := raftstore.Options{
		MaxFileBytes: 256 << 20, MaxRecordBytes: raftstore.DefaultMaxRecordBytes,
		MaxRecords: 4096, MaxEntries: 16384, MaxLiveBytes: raftstore.DefaultMaxLiveBytes,
	}
	// Test fixture only. Retain the expected identities independently of
	// the SQL state and require an exact match when reopening the pair.
	var expected struct {
		Base  clusterdriver.ReplicatedShardStoreIdentity
		Apply clusterdriver.ReplicatedApplyIdentity
	}
	identities := filepath.Join(root, "restart.json")
	if os.Getenv(processRestartEnvironment) == "1" {
		data, err := os.ReadFile(identities)
		if err != nil {
			return nil, expected.Base, nil, err
		}
		if err := json.Unmarshal(data, &expected); err != nil {
			return nil, expected.Base, nil, err
		}
		wal, err := raftstore.Open(filepath.Join(root, "member.wal"), identity, 3, key, options)
		if err != nil {
			return nil, expected.Base, nil, err
		}
		db, apply, err := raftmember.OpenBoundSQLWithApply(filepath.Join(root, "member.vdb"), wal, processAuthority(), expected.Base, expected.Apply,
			// The shard waits as long: the kernel can hold the registered
			// files of a killed io_uring owner after its exit.
			clusterdriver.ReplicatedOpenOptions{WriterLockContext: context.Background(), WriterLockDeadline: time.Now().Add(2 * time.Second)})
		if err != nil {
			return nil, expected.Base, nil, errors.Join(err, wal.Close())
		}
		runtime, err := raftmember.AdoptRuntime(wal, db, apply)
		return runtime, expected.Base, apply, err
	}
	baseIndex, baseTerm := uint64(1), uint64(1)
	wal, err := raftstore.Create(
		filepath.Join(root, "member.wal"), identity, key,
		raftstore.Bootstrap{TopologyRecoveryEpoch: 3, Snapshot: &pb.Snapshot{
			Data: []byte("rf3-process-bootstrap"),
			Metadata: &pb.SnapshotMetadata{Index: &baseIndex, Term: &baseTerm,
				ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}},
		}},
		options,
	)
	if err != nil {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, err
	}
	database, err := clusterdriver.InitializeShardStore(
		filepath.Join(root, "member.vdb"), clusterdriver.ShardStoreBinding{
			Distribution:         distribution.DistributionName(identity.Distribution),
			Shard:                distribution.ShardID(identity.Shard),
			AllocationGeneration: distribution.ShardAllocationGeneration(identity.AllocationGeneration),
		},
	)
	if err != nil {
		_ = wal.Close()
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, err
	}
	closeBoth := func(cause error) (*raftmember.Runtime, clusterdriver.ReplicatedShardStoreIdentity, raftservice.ReadSource, error) {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, errors.Join(cause, database.Close(), wal.Close())
	}
	session, err := database.NewSession(context.Background())
	if err != nil {
		return closeBoth(err)
	}
	table := "docs"
	statement := `CREATE TABLE docs (PRIMARY KEY (id))`
	if role == processCatalogRole {
		table = gateway.ReplicatedCatalogTable
		statement = `CREATE TABLE ` + gateway.ReplicatedCatalogTable + ` (PRIMARY KEY (id))`
	}
	prepared, err := session.Prepare(context.Background(), statement)
	if err == nil {
		_, err = prepared.Exec(context.Background(), nil)
	}
	if prepared != nil {
		err = errors.Join(err, prepared.Close())
	}
	err = errors.Join(err, session.Close())
	if err != nil {
		return closeBoth(err)
	}
	authority := processAuthority()
	base, err := raftmember.BindPreparedSQL(wal, database, authority, table)
	if err != nil {
		return closeBoth(err)
	}
	apply, applyID, err := raftmember.OpenPreparedApply(
		wal, database, authority, base, clusterdriver.ReplicatedApplyOptions{
			MaxSessions: 32, RetryWindow: 8,
			TxnLimits: durable.TxnLimits{MaxTables: 16, MaxDocuments: 1024, MaxBytes: 384 << 20},
			Placement: clusterdriver.ReplicatedPlacementProfile{
				Format: clusterdriver.ReplicatedPlacementProfileFormat, ShardKeys: []string{"/id"},
				TupleVersion:  distribution.CurrentTupleVersion,
				MapperVersion: distribution.NativeMapperVersion,
				Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
			},
		},
	)
	if err != nil {
		return closeBoth(err)
	}
	expected.Base, expected.Apply = base, applyID
	encoded, err := json.Marshal(expected)
	if err == nil {
		err = os.WriteFile(identities, encoded, 0600)
	}
	if err != nil {
		_ = apply.Close()
		return closeBoth(err)
	}
	bootstrap, err := wal.Snapshot()
	if err != nil {
		_ = apply.Close()
		return closeBoth(err)
	}
	if _, err := apply.InstallSnapshot(bootstrap); err != nil {
		_ = apply.Close()
		return closeBoth(err)
	}
	runtime, err := raftmember.AdoptRuntime(wal, database, apply)
	if err != nil {
		return nil, clusterdriver.ReplicatedShardStoreIdentity{}, nil, err
	}
	return runtime, base, apply, nil
}

func buildProcessPeer(
	runtime *raftmember.Runtime,
	base clusterdriver.ReplicatedShardStoreIdentity,
	readSource raftservice.ReadSource,
	listener *processPeerLinks,
	member uint64, metrics *raftservice.ProgressMetrics,
) (*raftservice.AuthenticatedPeerRuntime, chan struct{}, error) {
	addresses := strings.Split(os.Getenv(processPeersEnvironment), ",")
	if len(addresses) != processVoters {
		return nil, nil, errors.New("invalid explicit peer address roster")
	}
	nodes, err := parseProcessRoster(os.Getenv(processRosterEnvironment))
	if err != nil {
		return nil, nil, err
	}
	members := make([]rafttransport.Member, processVoters)
	for index := range members {
		members[index] = rafttransport.Member{
			Group: runtime.Identity().Group, ReplicaSetVersion: 1,
			MemberID: uint64(index + 1), Node: nodes[index], Role: rafttransport.MemberVoter,
		}
	}
	registry, err := rafttransport.NewStaticRegistry(
		nodes[member-1], members, rafttransport.Limits{MaxGroups: 1, MaxMembers: processVoters},
	)
	if err != nil {
		return nil, nil, err
	}
	keys := strings.Split(os.Getenv(processPeerKeysEnvironment), ",")
	if len(keys) != len(nodes) {
		return nil, nil, errors.New("missing explicit process key pins")
	}
	peers := make([]rafttransport.PhysicalPeer, len(nodes))
	for index, node := range nodes {
		key, err := hex.DecodeString(keys[index])
		if err != nil || len(key) != 32 {
			return nil, nil, errors.New("invalid process key pin")
		}
		var digest [32]byte
		copy(digest[:], key)
		peers[index] = rafttransport.PhysicalPeer{NodeID: node, TrustDomain: registry.TrustDomain(), Incarnation: 1, Revision: 1, ServiceKeyDigest: digest, Endpoint: addresses[index], State: rafttransport.PeerEnrolled}
	}
	registry, err = rafttransport.NewStaticRegistryWithDirectory(nodes[member-1], members, peers, 1, rafttransport.Limits{MaxGroups: 1, MaxMembers: processVoters})
	if err != nil {
		return nil, nil, err
	}
	peerTLS, err := loadProcessPeerTLS(registry, nodes[member-1])
	if err != nil {
		return nil, nil, err
	}
	serving, err := raftserve.NewRegistry(raftserve.Limits{
		MaxGroups: 1, MaxOutstandingIdentities: 32,
		MaxOutstandingAttempts: 64, MaxWaiters: 64, MaxAttemptsPerIdentity: 4,
		MaxRetainedCompletionBytes: 32 * int64(replicatedstate.MaxCompletionEnvelopeBytes),
	})
	if err != nil {
		return nil, nil, err
	}
	if os.Getenv(processAuthorityEnv) == "1" {
		// This partition fixture boots fresh WALs once. Resolve the leader's
		// incarnation from the pinned peer directory, never from a grant request.
		if runtime.Identity().NodeIncarnation != peers[member-1].Incarnation {
			return nil, nil, errors.New("unexpected test voter incarnation")
		}
		source, err := raftauthority.NewQualifiedElapsedClock()
		if err != nil {
			return nil, nil, err
		}
		policy := raftauthority.ReadAuthorityPolicy{Enabled: true, PolicyVersion: 1, MaxGrant: time.Second, ClockRatePPM: 100000, RoundingMargin: time.Millisecond}
		for _, v := range members {
			policy.Voters = append(policy.Voters, v.MemberID)
			policy.Capabilities = append(policy.Capabilities, raftauthority.VoterCapability{MemberID: v.MemberID, Enabled: true, PolicyVersion: 1})
		}
		err = runtime.ConfigureReadAuthority(raftmember.ReadAuthorityOptions{Policy: policy, Clock: raftauthority.NewCheckedClock(source), LeaderIncarnation: func(id uint64) (uint64, bool, error) {
			if id == 0 || id > uint64(len(peers)) {
				return 0, false, nil
			}
			return peers[id-1].Incarnation, true, nil
		}})
		if err != nil {
			return nil, nil, err
		}
		wait, err := policy.QuarantineDuration()
		if err != nil {
			return nil, nil, err
		}
		time.Sleep(wait)
	}
	host, err := serving.NewHost(processHostLimits())
	if err != nil {
		return nil, nil, err
	}
	if err := host.Add(runtime); err != nil {
		return nil, nil, err
	}
	pulse := make(chan struct{}, 1)
	remote := make([]rafttransport.NodeID, 0, processVoters-1)
	for index := range nodes {
		if uint64(index+1) != member {
			remote = append(remote, nodes[index])
		}
	}
	dial := func(ctx context.Context, node rafttransport.NodeID) (net.Conn, error) {
		for index, candidate := range nodes {
			if candidate == node {
				return listener.dial(ctx, addresses[index])
			}
		}
		return nil, rafttransport.ErrNodeNotFound
	}
	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	peer, err := raftservice.NewAuthenticatedPeerRuntime(raftservice.AuthenticatedPeerOptions{
		Registry: registry, TLS: peerTLS, Dial: dial, Listener: listener,
		HandshakeDeadline: deadline, MaxInboundStreams: 8,
		Owner: raftservice.Options{
			Registry: serving, Host: host, ProgressMetrics: metrics,
			Members:     []raftmember.RuntimeIdentity{runtime.Identity()},
			ReadSources: []raftservice.ReadSource{readSource},
			CommandFences: []raftservice.CommandFence{
				processCommandFenceFromRuntime(runtime.Identity(), base),
			},
			Pulse: pulse,
			Limits: raftservice.Limits{
				MaxIngressItems: 128, MaxIngressBytes: 64 << 20,
				MaxPendingProposalItems: 64, MaxPendingProposalBytes: 64 << 20,
				MaxPendingReadItems: 64, MaxPendingReadBytes: 64 << 20,
				MaxPendingOutboundBytes: 64 << 20,
			},
		},
		Transport: rafttransport.OrdinaryTransportOptions{
			Peers: remote,
			Queue: rafttransport.QueueLimits{
				PerPeerFrames: 32, PerPeerBytes: 4 << 20,
				GlobalFrames: 64, GlobalBytes: 8 << 20,
			},
			Coalesce: rafttransport.CoalesceLimits{
				MaxFrames: 8, MaxBytes: 1 << 20,
				RetainedBytes: rafttransport.DefaultRetainedFrameBytes,
			},
			Wait: rafttransport.WaitWithTimer,
			Backoff: func(failures uint32) time.Duration {
				return time.Duration(failures) * time.Millisecond
			},
			MaxReconnectDelay: time.Second, WriteDeadline: deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
		Receiver: rafttransport.OrdinaryReceiverOptions{
			ReadDeadline: deadline, RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
	})
	if err != nil {
		_ = host.Close()
		return nil, nil, err
	}
	return peer, pulse, nil
}

func loadProcessPeerTLS(
	registry *rafttransport.StaticRegistry,
	node rafttransport.NodeID,
) (*rafttransport.PeerTLS, error) {
	caBytes, err := os.ReadFile(os.Getenv(processCAEnvironment))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("invalid explicit process CA")
	}
	certificate, err := tls.LoadX509KeyPair(
		os.Getenv(processCertEnvironment), os.Getenv(processKeyEnvironment),
	)
	if err != nil {
		return nil, err
	}
	return rafttransport.NewPeerTLS(rafttransport.PeerTLSOptions{
		IdentityOID: processPeerIdentityOID,
		Identity:    rafttransport.PeerIdentity{TrustDomain: registry.TrustDomain(), Node: node},
		Certificate: certificate, Roots: roots, Now: time.Now,
	})
}

func processWALKeyFromEnvironment() (raftstore.Key, error) {
	id := os.Getenv(processWALIDEnvironment)
	wrapped, err := hex.DecodeString(os.Getenv(processWrappedEnvironment))
	if err != nil || id == "" || len(wrapped) == 0 {
		return raftstore.Key{}, errors.New("invalid explicit wrapped WAL key")
	}
	material, err := hex.DecodeString(os.Getenv(processMaterialEnvironment))
	if err != nil || len(material) != 32 {
		return raftstore.Key{}, errors.New("invalid explicit WAL key material")
	}
	key := raftstore.Key{ID: id, Wrapped: wrapped}
	copy(key.Material[:], material)
	return key, nil
}

func writeProcessCredentials(root string) ([processVoters]processCredential, string, error) {
	var credentials [processVoters]processCredential
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return credentials, "", err
	}
	now := time.Now().UTC()
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "rf3-process-test-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(2 * time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return credentials, "", err
	}
	caCertificate, err := x509.ParseCertificate(caDER)
	if err != nil {
		return credentials, "", err
	}
	caPath := filepath.Join(root, "peer-ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		return credentials, "", err
	}
	domain := rafttransport.TrustDomain{
		ClusterID: processGroup().ClusterID, ClusterIncarnation: processGroup().ClusterIncarnation,
	}
	for index := 0; index < processVoters; index++ {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return credentials, "", err
		}
		extension, err := rafttransport.PeerIdentityExtension(
			processPeerIdentityOID,
			rafttransport.PeerIdentity{TrustDomain: domain, Node: processNode(uint64(index + 1))},
		)
		if err != nil {
			return credentials, "", err
		}
		leafTemplate := &x509.Certificate{
			SerialNumber: big.NewInt(int64(index + 2)), Subject: pkix.Name{CommonName: "rf3-process-test-peer"},
			NotBefore: now.Add(-time.Hour), NotAfter: now.Add(2 * time.Hour),
			KeyUsage:        x509.KeyUsageDigitalSignature,
			ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
			ExtraExtensions: []pkix.Extension{extension},
		}
		leafDER, err := x509.CreateCertificate(
			rand.Reader, leafTemplate, caCertificate, &key.PublicKey, caKey,
		)
		if err != nil {
			return credentials, "", err
		}
		certificatePath := filepath.Join(root, fmt.Sprintf("member-%d-cert.pem", index+1))
		certificatePEM := append(
			pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
			pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})...,
		)
		if err := os.WriteFile(certificatePath, certificatePEM, 0o600); err != nil {
			return credentials, "", err
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			return credentials, "", err
		}
		keyPath := filepath.Join(root, fmt.Sprintf("member-%d-key.pem", index+1))
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
			return credentials, "", err
		}
		credentials[index] = processCredential{certificate: certificatePath, key: keyPath}
	}
	return credentials, caPath, nil
}

func processRosterText() string {
	parts := make([]string, processVoters)
	for index := 0; index < processVoters; index++ {
		node := processNode(uint64(index + 1))
		parts[index] = strconv.Itoa(index+1) + ":" + hex.EncodeToString(node[:])
	}
	return strings.Join(parts, ",")
}

func parseProcessRoster(source string) ([processVoters]rafttransport.NodeID, error) {
	var nodes [processVoters]rafttransport.NodeID
	parts := strings.Split(source, ",")
	if len(parts) != processVoters {
		return nodes, errors.New("invalid explicit process roster")
	}
	for index, part := range parts {
		memberAndNode := strings.Split(part, ":")
		if len(memberAndNode) != 2 || memberAndNode[0] != strconv.Itoa(index+1) {
			return nodes, errors.New("noncanonical explicit process roster")
		}
		decoded, err := hex.DecodeString(memberAndNode[1])
		if err != nil || len(decoded) != len(nodes[index]) {
			return nodes, errors.New("invalid explicit process roster node")
		}
		copy(nodes[index][:], decoded)
	}
	return nodes, nil
}

func processNode(member uint64) (node rafttransport.NodeID) {
	for index := range node {
		node[index] = byte(member*17) + byte(index)
	}
	return node
}

func processGroup() (group raftmember.GroupKey) {
	identity := processStoreIdentity(1)
	return processGroupFromIdentity(identity)
}

func processCatalogGroup() (group raftmember.GroupKey) {
	identity := processCatalogStoreIdentity(1)
	return processGroupFromIdentity(identity)
}

func processGroupFromIdentity(identity raftstore.Identity) (group raftmember.GroupKey) {
	group.ClusterID = identity.ClusterID
	group.ClusterIncarnation = identity.ClusterIncarnation
	group.TopologyRecoveryEpoch = 3
	group.ShardIncarnation = identity.ShardIncarnation
	group.GroupID = identity.GroupID
	return group
}

func processStoreIdentity(member uint64) raftstore.Identity {
	identity := raftstore.Identity{
		Distribution: "orders", Shard: "0000-ffff",
		AllocationGeneration: 7, MemberID: member,
	}
	for index := range identity.ClusterID {
		identity.ClusterID[index] = byte(index + 1)
		identity.ClusterIncarnation[index] = byte(index + 21)
		identity.ShardIncarnation[index] = byte(index + 41)
		identity.GroupID[index] = byte(index + 61)
		identity.StoreID[index] = byte(index+81) ^ byte(member)
	}
	return identity
}

func processCatalogStoreIdentity(member uint64) raftstore.Identity {
	identity := raftstore.Identity{
		Distribution: "catalog", Shard: "controlplane",
		AllocationGeneration: 23, MemberID: member,
	}
	for index := range identity.ClusterID {
		// The catalog group belongs to the same authenticated cluster but has
		// independent shard, group, and physical-store identities.
		identity.ClusterID[index] = byte(index + 1)
		identity.ClusterIncarnation[index] = byte(index + 21)
		identity.ShardIncarnation[index] = byte(index + 141)
		identity.GroupID[index] = byte(index + 161)
		identity.StoreID[index] = byte(index+181) ^ byte(member)
	}
	return identity
}

func processStoreIdentityForRole(role processRuntimeRole, member uint64) raftstore.Identity {
	if role == processCatalogRole {
		return processCatalogStoreIdentity(member)
	}
	return processStoreIdentity(member)
}

func processAuthority() clusterdriver.ReplicatedAuthorityProfile {
	return clusterdriver.ReplicatedAuthorityProfile{
		ActivePolicyGeneration: 5, ProtectionEpoch: 7, OwnershipEpoch: 11,
		SchemaGeneration: 13, RoutingVersion: 17, RouteGeneration: 19,
	}
}

func processCommandFence(manifest [32]byte) raftservice.CommandFence {
	authority := processAuthority()
	return raftservice.CommandFence{
		ReplicaSetVersion:      1,
		ActivePolicyGeneration: authority.ActivePolicyGeneration,
		ProtectionEpoch:        authority.ProtectionEpoch, OwnershipEpoch: authority.OwnershipEpoch,
		SchemaGeneration:       authority.SchemaGeneration,
		RelationManifestDigest: manifest,
		RoutingVersion:         authority.RoutingVersion, RouteGeneration: authority.RouteGeneration,
	}
}

func processCommandFenceFromRuntime(
	runtime raftmember.RuntimeIdentity,
	base clusterdriver.ReplicatedShardStoreIdentity,
) raftservice.CommandFence {
	fence := processCommandFence(runtime.RelationManifestDigest)
	authority := base.Binding.Authority
	if authority.ActivePolicyGeneration != fence.ActivePolicyGeneration ||
		authority.ProtectionEpoch != fence.ProtectionEpoch ||
		authority.OwnershipEpoch != fence.OwnershipEpoch ||
		authority.SchemaGeneration != fence.SchemaGeneration ||
		authority.RoutingVersion != fence.RoutingVersion ||
		authority.RouteGeneration != fence.RouteGeneration {
		return raftservice.CommandFence{}
	}
	return fence
}

func processHostLimits() multiraft.Limits {
	return multiraft.Limits{
		MaxGroups: 1, MaxQueueItems: 256, MaxQueueBytes: 128 << 20,
		MaxGroupItems: 256, MaxGroupBytes: 128 << 20,
		MaxOutboxItems: 256, MaxOutboxBytes: 128 << 20, MaxPendingTicks: 16,
	}
}

func processRF3DescriptorDigest(
	domain string,
	group raftmember.GroupKey,
	shard distribution.ShardID,
	allocation distribution.ShardAllocationGeneration,
) replication.Digest {
	hash := sha256.New()
	_, _ = hash.Write([]byte(domain))
	_, _ = hash.Write(group.ClusterID[:])
	_, _ = hash.Write(group.ClusterIncarnation[:])
	_, _ = hash.Write(group.ShardIncarnation[:])
	_, _ = hash.Write(group.GroupID[:])
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], group.TopologyRecoveryEpoch)
	_, _ = hash.Write(encoded[:])
	_, _ = hash.Write([]byte(shard))
	binary.BigEndian.PutUint64(encoded[:], uint64(allocation))
	_, _ = hash.Write(encoded[:])
	var digest replication.Digest
	_ = hash.Sum(digest[:0])
	return digest
}

func processRF3DescriptorIdentity(
	group raftmember.GroupKey,
	shard distribution.ShardID,
	allocation distribution.ShardAllocationGeneration,
) (replication.Digest, replication.Digest, replication.Digest) {
	return processRF3DescriptorDigest(
			"vibedb/test/process-rf3-range/format-0\x00", group, shard, allocation,
		), processRF3DescriptorDigest(
			"vibedb/test/process-rf3-lineage/format-0\x00", group, shard, allocation,
		), processRF3DescriptorDigest(
			"vibedb/test/process-rf3-forwarding/format-0\x00", group, shard, allocation,
		)
}

func processRoleRoute(
	role processRuntimeRole,
	addresses [processVoters]string,
	command raftservice.CommandFence,
) (gateway.ReplicatedRoute, error) {
	distributionName := distribution.DistributionName("orders")
	shardID := distribution.ShardID("0000-ffff")
	table := "docs"
	primaryKey := "/id"
	allocationGeneration := distribution.ShardAllocationGeneration(7)
	group := processGroup()
	endpointIDs := [processVoters]distribution.EndpointID{"rf3-member-1", "rf3-member-2", "rf3-member-3"}
	nativeEndpointIDs := [processVoters]distribution.EndpointID{"rf3-native-1", "rf3-native-2", "rf3-native-3"}
	controlEndpointIDs := [processVoters]distribution.EndpointID{"rf3-control-1", "rf3-control-2", "rf3-control-3"}
	if role == processCatalogRole {
		distributionName = gateway.ReplicatedCatalogDistribution
		shardID = gateway.ReplicatedCatalogShard
		table = gateway.ReplicatedCatalogTable
		primaryKey = gateway.ReplicatedCatalogPrimaryKey
		allocationGeneration = 23
		group = processCatalogGroup()
		endpointIDs = [processVoters]distribution.EndpointID{
			"rf3-catalog-member-1", "rf3-catalog-member-2", "rf3-catalog-member-3",
		}
		nativeEndpointIDs = [processVoters]distribution.EndpointID{
			"rf3-catalog-native-1", "rf3-catalog-native-2", "rf3-catalog-native-3",
		}
		controlEndpointIDs = [processVoters]distribution.EndpointID{
			"rf3-catalog-control-1", "rf3-catalog-control-2", "rf3-catalog-control-3",
		}
	} else if role != processDataRole {
		return gateway.ReplicatedRoute{}, errors.New("invalid RF3 process route role")
	}
	manifest, err := distribution.NewManifest(distributionName, 17, []distribution.Shard{{
		ID: shardID, AllocationGeneration: allocationGeneration,
		Range:   distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		Leaders: endpointIDs[:], Epoch: 11,
	}})
	if err != nil {
		return gateway.ReplicatedRoute{}, err
	}
	config := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{{
			Name: distributionName, Arity: 1, MapperVersion: distribution.NativeMapperVersion,
		}},
		Placements: []distribution.TablePlacement{{
			Table: table, Distribution: distributionName, Columns: []string{primaryKey},
		}},
		Manifests: []*distribution.Manifest{manifest},
	}
	endpoints := make(map[distribution.EndpointID]string, processVoters)
	replicas := make([]gateway.ReplicatedReplicaDescriptor, processVoters)
	for index := 0; index < processVoters; index++ {
		endpoints[endpointIDs[index]] = fmt.Sprintf("127.0.0.1:%d", 1+index)
		endpoints[nativeEndpointIDs[index]] = addresses[index]
		endpoints[controlEndpointIDs[index]] = fmt.Sprintf("127.0.0.1:%d", 101+index)
		replicas[index] = gateway.ReplicatedReplicaDescriptor{
			Member: uint64(index + 1), Node: processNode(uint64(index + 1)),
			StoreID:         processStoreIdentityForRole(role, uint64(index+1)).StoreID,
			NodeIncarnation: 1, Endpoint: endpointIDs[index],
			NativeEndpoint:  nativeEndpointIDs[index],
			ControlEndpoint: controlEndpointIDs[index],
		}
	}
	rangeIdentity, lineageDigest, forwardingRuleDigest := processRF3DescriptorIdentity(
		group, shardID, allocationGeneration,
	)
	snapshot, err := gateway.NewSnapshotWithReplicatedMetadata(
		config, endpoints, 1, nil, nil, []gateway.ReplicatedShardDescriptor{{
			Distribution: distributionName, Shard: shardID,
			Group: group, AllocationGeneration: allocationGeneration,
			Command: command, RangeIdentity: rangeIdentity, LineageDigest: lineageDigest,
			ForwardingRuleDigest: forwardingRuleDigest, Replicas: replicas,
		}},
	)
	if err != nil {
		return gateway.ReplicatedRoute{}, err
	}
	var workspace [processVoters]gateway.ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute(distributionName, shardID, workspace[:0])
	if !ok || len(route.Replicas) != processVoters {
		return gateway.ReplicatedRoute{}, errors.New("exact RF3 process route did not resolve")
	}
	route.Replicas = append([]gateway.ReplicatedEndpoint(nil), route.Replicas...)
	return route, nil
}

func processCredentialPins(t testing.TB, credentials []processCredential) string {
	t.Helper()
	pins := make([]string, len(credentials))
	for index, credential := range credentials {
		raw, err := os.ReadFile(credential.certificate)
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode(raw)
		if block == nil {
			t.Fatal("invalid process certificate")
		}
		leaf, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
		pins[index] = hex.EncodeToString(digest[:])
	}
	return strings.Join(pins, ",")
}

// restartProcessClient exposes the same discovery hook as the authenticated
// gateway client on the fixture's private loopback endpoints. The executor
// validates the observation before using a newer incarnation. Ordinary RPCs
// still require an exact match.
type restartProcessClient struct{ *faultProcessClient }

func (client restartProcessClient) ProbeReplicated(ctx context.Context, route gateway.ReplicatedRoute, endpoint gateway.ReplicatedEndpoint, capability serviceauthz.Capability) (*shardservice.ReplicatedResponse, error) {
	authority, ok := serviceauthz.FromContext(ctx)
	if !ok || !authority.Valid() || client.memberAt(endpoint.Address) != endpoint.Member {
		return nil, gateway.ErrReplicatedRoute
	}
	return client.base.DoReplicated(ctx, endpoint, &shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Authority: authority, Capability: capability,
		Fence: shardservice.ReplicatedFence{Group: route.Group, AllocationGeneration: route.AllocationGeneration, Command: route.Command},
	})
}

// TestRF3NaturalFailoverAndQuorumRecovery exercises the real tick path.
// Only initial bootstrap uses a campaign. The second and third writes
// compare raw values so losing an acknowledged write cannot look like
// a successful idempotent delete.
func TestRF3NaturalFailoverAndQuorumRecovery(t *testing.T) {
	if os.Getenv(processHelperEnvironment) != "" {
		return
	}
	cluster, err := startProcessRF3Cluster(t)
	if errors.Is(err, errProcessStrictAllocation) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cluster.close(t); cluster.logDiagnostics(t) }()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ctx = processAuthorizedContext(t, ctx)
	leader := cluster.elect(t, ctx, 1)
	client := newFaultProcessClient(t, cluster)
	client.executor, err = gateway.NewReplicatedExecutor(restartProcessClient{client}, 8, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	session := newProcessNativeSession(t, cluster.route(), client, 0x93, serviceauthz.CapabilityDataWrite)
	if _, err := session.Open(ctx, 2_000_000_000_000_000_000); err != nil {
		t.Fatal(err)
	}
	key := processOrderedKey(t, `"quorum"`)
	first := []byte(`{"id":"quorum","value":1}`)
	second := []byte(`{"id":"quorum","value":2}`)
	third := []byte(`{"id":"quorum","value":3}`)
	ack, err := session.Put(ctx, key, first)
	if err != nil || ack.Completion.ResultCode != replicatedstate.ResultApplied {
		t.Fatalf("first write: %+v %v", ack, err)
	}
	start := time.Now()
	cluster.kill(t, leader)
	replacement := cluster.waitLeader(t, ctx)
	if replacement == leader {
		t.Fatal("dead leader returned")
	}
	t.Logf("natural election %d -> %d in %v", leader, replacement, time.Since(start))
	next, err := session.ComparePut(ctx, key, second, uint64(len(first)), sha256.Sum256(first))
	if err != nil || next.Completion.ResultCode != replicatedstate.ResultApplied || next.Outcome.AppliedIndex <= ack.Outcome.AppliedIndex {
		t.Fatalf("replacement lost ack: %+v %v", next, err)
	}
	// Voters have fixed IDs 1, 2 and 3. Pause the only other live voter.
	follower := uint64(1)
	for follower == leader || follower == replacement {
		follower++
	}
	cluster.waitCommittedApplied(t, ctx, follower, next.Outcome.AppliedIndex, 0)
	cluster.signal(t, follower, syscall.SIGSTOP)
	client.resetAttempts()
	cut, stop := context.WithTimeout(ctx, 1500*time.Millisecond)
	_, err = session.ComparePut(cut, key, third, uint64(len(second)), sha256.Sum256(second))
	stop()
	if err == nil || !session.Status().Pending {
		t.Fatalf("minority write: error=%v status=%+v", err, session.Status())
	}
	pending := bytes.Clone(session.PendingCommand())
	attempts, _ := client.snapshot()
	if len(attempts) == 0 || len(pending) == 0 || !bytes.Equal(attempts[0], pending) {
		t.Fatal("lost the exact pending proposal")
	}
	cluster.signal(t, follower, syscall.SIGCONT)
	cluster.waitLeader(t, ctx)
	recovered, err := session.RetryPending(ctx)
	if err != nil || session.Status().Pending || recovered.Completion.ResultCode != replicatedstate.ResultApplied || recovered.Outcome.AppliedIndex <= next.Outcome.AppliedIndex {
		t.Fatalf("recovered write: %+v %v", recovered, err)
	}
	retries, _ := client.snapshot()
	if len(retries) <= len(attempts) {
		t.Fatal("no retry after quorum recovery")
	}
	for _, cmd := range retries {
		if !bytes.Equal(cmd, pending) {
			t.Fatal("retry changed pending proposal")
		}
	}
	for _, id := range []uint64{replacement, follower} {
		cluster.waitCommittedApplied(t, ctx, id, recovered.Outcome.AppliedIndex, 0)
	}

	cluster.restart(t, leader)
	cluster.waitCommittedApplied(t, ctx, leader, recovered.Outcome.AppliedIndex, 0)
	cluster.waitStableLeader(t, ctx)

	// Remove every in-memory copy before recovering the same three stores.
	// No graceful close, manual campaign or fresh client session is allowed.
	for id := uint64(1); id <= processVoters; id++ {
		cluster.kill(t, id)
	}
	restartStart := time.Now()
	for id := uint64(1); id <= processVoters; id++ {
		cluster.restart(t, id)
	}
	newLeader := cluster.waitLeader(t, ctx)
	t.Logf("cold restart elected member %d in %v", newLeader, time.Since(restartStart))
	final, err := session.ComparePut(ctx, key, []byte(`{"id":"quorum","value":4}`), uint64(len(third)), sha256.Sum256(third))
	if err != nil || final.Completion.ResultCode != replicatedstate.ResultApplied || final.Outcome.AppliedIndex <= recovered.Outcome.AppliedIndex {
		t.Fatalf("cold restart result %v: %v", final.Completion.ResultCode, err)
	}
	for id := uint64(1); id <= processVoters; id++ {
		cluster.waitCommittedApplied(t, ctx, id, final.Outcome.AppliedIndex, 0)
	}
}

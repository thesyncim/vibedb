package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/snapshot"
)

const voterEnv = "VIBEDB_PROMOTION_VOTERS"
const launchEnv = "VIBEDB_PROMOTION_LAUNCHER"

type voterPlacement [3]netip.AddrPort

// netip accepts zero-padded ports. The manifest uses canonical addresses
// as identities, so reject aliases before comparing parsed endpoints.
func canonicalVoterEndpoint(s string) (netip.AddrPort, bool) {
	addr, err := netip.ParseAddrPort(s)
	if err != nil || !addr.Addr().Is4() {
		return netip.AddrPort{}, false
	}
	var buf [21]byte
	return addr, string(addr.AppendTo(buf[:0])) == s
}

func promotionHosts() ([3]string, error) {
	hosts, _, err := readVoterPlacement()
	return hosts, err
}

func readVoterPlacement() ([3]string, voterPlacement, error) {
	var hosts [3]string
	var placement voterPlacement
	raw := os.Getenv(voterEnv)
	if raw == "" {
		return hosts, placement, nil
	}
	if !filepath.IsAbs(os.Getenv(launchEnv)) {
		return hosts, placement, errors.New("expected an absolute launcher path")
	}
	for i := range hosts {
		v, rest, more := strings.Cut(raw, ",")
		if more != (i < len(hosts)-1) {
			return hosts, placement, errors.New("expected three private voter IP:port pairs")
		}
		addr, ok := canonicalVoterEndpoint(v)
		if !ok || !addr.Addr().IsPrivate() || addr.Port() < 1024 || addr.Port() > 65530 {
			return hosts, placement, errors.New("invalid promotion voter address")
		}
		for _, p := range placement[:i] {
			if p.Addr() == addr.Addr() {
				return hosts, placement, errors.New("duplicate promotion voter host")
			}
		}
		hosts[i], placement[i], raw = v, addr, rest
	}
	return hosts, placement, nil
}

func voterAddress(base string, offset int) string {
	addr := netip.MustParseAddrPort(base)
	return netip.AddrPortFrom(addr.Addr(), addr.Port()+uint16(offset)).String()
}
func physicalAddressValidator(root string) func(string) bool {
	if os.Getenv(voterEnv) != "" {
		if j, err := dbimage.ReadJob(root); err == nil && j.Online != "" {
			_, placement, err := readVoterPlacement()
			if err == nil {
				return placement.allows
			}
		}
	}
	return validDevLoopbackAddress
}

func (placement voterPlacement) allows(s string) bool {
	if validDevLoopbackAddress(s) {
		return true
	}
	addr, ok := canonicalVoterEndpoint(s)
	if !ok {
		return false
	}
	for _, base := range placement {
		if base.Addr() == addr.Addr() && addr.Port() >= base.Port() && addr.Port()-base.Port() < 6 {
			return true
		}
	}
	return false
}

// The launcher provides a private, authenticated, full-duplex byte stream.
// The receiver has its own durable filesystem but the same absolute paths.
type remoteVoter struct {
	child      *devChild
	root       string
	send, recv *os.File
	installed  chan error
	activation chan []byte
	admit      chan struct{}
}

func (v *remoteVoter) close() { v.send.Close(); v.recv.Close() }
func voterByte(r io.Reader) (byte, error) {
	var b [1]byte
	_, e := io.ReadFull(r, b[:])
	return b[0], e
}

// Use one verified decision for both launchers. Neither receiver waits
// on the other receiver's disk, transport or acknowledgement.
func activateRemoteVoters(voters [2]*remoteVoter) error {
	if voters[0] == nil || voters[1] == nil || voters[0].root != voters[1].root {
		return errors.New("invalid promotion voter pair")
	}
	root := voters[0].root
	raw, err := dbimage.ReadFile(filepath.Join(root, dbimage.Directory, "job"), dbimage.MaxJob)
	if err != nil {
		return err
	}
	job, err := dbimage.DecodeJob(root, raw)
	if err != nil || !job.RaftTail || !job.Active() {
		return errors.Join(errors.New("invalid voter activation"), err)
	}
	for _, v := range voters {
		v.activation <- raw
	}
	for _, v := range voters {
		select {
		case <-v.child.done:
			return errors.Join(errors.New("voter stopped during activation"), v.child.waitError())
		case err := <-v.installed:
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (v *remoteVoter) activate(raw []byte) error {
	v.send.SetWriteDeadline(time.Now().Add(devReadyTimeout))
	if err := sendVoterJob(v.send, raw); err != nil {
		return err
	}
	v.recv.SetReadDeadline(time.Now().Add(devReadyTimeout))
	if b, e := voterByte(v.recv); e != nil || b != 'A' {
		return errors.Join(errors.New("remote voter activation failed"), e, v.child.waitError())
	}
	return nil
}
func writeVoterJob(w io.Writer, root string) error {
	raw, e := dbimage.ReadFile(filepath.Join(root, dbimage.Directory, "job"), dbimage.MaxJob)
	if e != nil {
		return e
	}
	return sendVoterJob(w, raw)
}
func sendVoterJob(w io.Writer, raw []byte) error {
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(raw)))
	if _, e := w.Write(size[:]); e != nil {
		return e
	}
	_, e := w.Write(raw)
	return e
}
func launchVoter(ctx context.Context, root string, c devClusterManifest, i int) (*remoteVoter, error) {
	in, send, e := os.Pipe()
	if e != nil {
		return nil, e
	}

	recv, out, e := os.Pipe()
	if e != nil {
		in.Close()
		send.Close()
		return nil, e
	}

	cmd := exec.CommandContext(ctx, os.Getenv(launchEnv), strconv.Itoa(i+1), root)
	// Launchers do not need the publisher token or control ledger credentials.
	cmd.Env = make([]string, 0)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "VIBEDB_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	child := &devChild{command: cmd, ready: make(chan error, 1), done: make(chan struct{}), diagnostics: &devDiagnostics{maximum: devChildDiagnosticBytes}}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, child.diagnostics
	cmd.WaitDelay = devChildLogDrainTimeout
	v := &remoteVoter{child: child, root: root, send: send, recv: recv, installed: make(chan error, 1), activation: make(chan []byte, 1), admit: make(chan struct{})}
	if e = cmd.Start(); e != nil {
		in.Close()
		out.Close()
		v.close()
		return nil, e
	}
	in.Close()
	out.Close()
	go func() {
		err := cmd.Wait()
		child.waitMu.Lock()
		child.waitErr = errors.Join(err, fmt.Errorf("voter %d exited: %s", i+1, child.diagnostics.String()))
		child.waitMu.Unlock()
		close(child.done)
	}()
	// Transfer concurrently so all three members can elect as soon as ready.
	go func() {
		err := v.seed(c, i)
		v.installed <- err
		if err != nil {
			return
		}
		select {
		case <-child.done:
			return
		case <-ctx.Done():
			return
		case <-v.admit:
		}
		if _, err = v.send.Write([]byte{'G'}); err == nil {
			if b, e := voterByte(v.recv); e != nil || b != 'P' {
				err = errors.Join(errors.New("voter preflight failed"), e)
			}
		}
		if err != nil {
			err = fmt.Errorf("voter %d: %w (%s)", i+1, err, child.diagnostics.String())
		}
		child.ready <- err
		if err != nil {
			return
		}
		select {
		case <-child.done:
			return
		case raw := <-v.activation:
			v.installed <- v.activate(raw)
		}
	}()
	return v, nil
}
func (v *remoteVoter) seed(c devClusterManifest, i int) error {
	root := v.root
	manifest := c.NodeManifests[i].ServeManifest
	raw, e := readDevFile(manifest, 4<<20)
	if e != nil {
		return e
	}
	sum := sha256.Sum256(raw)
	if _, e = v.send.Write(sum[:]); e != nil {
		return e
	}
	if e = writeVoterJob(v.send, root); e != nil {
		return e
	}
	b, e := voterByte(v.recv)
	if e != nil {
		return e
	}
	receipt := filepath.Join(root, dbimage.Directory, "voter-"+strconv.Itoa(i+1))
	switch b {
	case 'S', 'C':
		if _, err := os.Lstat(receipt); !errors.Is(err, os.ErrNotExist) {
			return errors.New("remote voter disk lost, refusing stale bootstrap")
		}
		var offsets io.Reader
		if b == 'C' {
			offsets = v.recv
		}
		if e = streamVoterFiles(v.send, root, c, i, offsets); e != nil {
			return e
		}
	case 'R':
	default:
		return errors.New("invalid voter greeting")
	}
	if b, e = voterByte(v.recv); e != nil || b != 'I' {
		return errors.Join(errors.New("voter not installed"), e)
	}
	// Persist before the receiver may start Raft. Never recreate a lost
	// member under its prior identity after it could have voted.
	return confirmVoterReceipt(receipt, sum)
}

// A previous supervisor may have exited between rename and directory sync.
// Re-establish durability before admission even if the bytes already match.
func confirmVoterReceipt(path string, sum [sha256.Size]byte) error {
	previous, err := dbimage.ReadFile(path, sha256.Size)
	if errors.Is(err, os.ErrNotExist) {
		return dbimage.Replace(path, sum[:])
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(previous, sum[:]) {
		return errors.New("retained voter receipt mismatch")
	}
	return syncDevDir(filepath.Dir(path))
}

func voterCanResume(prior, next *dbimage.Job) bool {
	if prior.ID != next.ID || prior.Online != next.Online || !prior.RaftTail || !next.RaftTail ||
		!slices.Equal(prior.Schemas, next.Schemas) || !bytes.Equal(prior.Procedures, next.Procedures) {
		return false
	}
	// A prepared receiver may have missed any number of Raft advances.
	// Once active, the final cut is immutable even across supervisor restarts.
	switch prior.Phase {
	case "prepared":
		return next.Phase == "prepared" || next.Phase == "active"
	case "active":
		return next.Phase == "active" && prior.CaughtUp == next.CaughtUp && prior.Pending == "" && next.Pending == ""
	}
	return false
}

func writeVoterFiles(w io.Writer, root string, c devClusterManifest, i int) error {
	return streamVoterFiles(w, root, c, i, nil)
}

func streamVoterFiles(w io.Writer, root string, c devClusterManifest, i int, offsets io.Reader) error {
	node := c.NodeManifests[i]
	// Cover file bytes as well as the tar headers. The receiver verifies
	// this trailer before publishing any file or acknowledging installation.
	digest := sha256.New()
	t := voterSeedWriter{}
	wire := w
	if offsets != nil {
		t.retry = &voterSuffix{wire: w, offsets: offsets}
		wire = t.retry
	}
	t.Writer = tar.NewWriter(io.MultiWriter(wire, digest))
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	write := func(path string) error {
		name, e := filepath.Rel(root, path)
		if e != nil || !voterFileAllowed(name, i+1) {
			return fmt.Errorf("invalid voter file %s", path)
		}
		return writeVoterMember(&t, path, filepath.ToSlash(name), buf)
	}
	// No client keys, other member keys, or the standalone source image.
	for _, p := range []string{node.Certificate, node.Key, node.GatewayCertificate, node.GatewayKey, c.Roots, c.AuthorizationPolicy, c.DurableAckKey, c.CatalogPath, devPhysicalControlPath(c, i), filepath.Join(root, "initial-node-directory.vibejson"), filepath.Join(root, fmt.Sprintf("catalog-genesis-node-%d.vibejson", i+1))} {
		if e := write(p); e != nil {
			return e
		}
	}
	err := filepath.WalkDir(filepath.Dir(node.ServeManifest), func(p string, f fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if f.IsDir() {
			if p == filepath.Dir(node.ServeManifest) {
				return nil
			}
			name, e := filepath.Rel(root, p)
			if e != nil || !voterFileAllowed(name, i+1) {
				return fmt.Errorf("invalid voter directory %s", p)
			}
			return t.WriteHeader(&tar.Header{Name: filepath.ToSlash(name), Typeflag: tar.TypeDir, Mode: 0700})
		}
		return write(p)
	})
	if err != nil {
		return err
	}
	if err := t.Close(); err != nil {
		return err
	}
	var trailer [sha256.Size]byte
	_, err = w.Write(digest.Sum(trailer[:0]))
	return err
}

// A voter can receive its own node directory, storage and gateway
// credentials and the shared control files. Never accept peer keys,
// client credentials, another voter directory or a job in this stream.
func voterFileAllowed(name string, number int) bool {
	if number < 2 || number > 3 || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return false
	}
	node := "node-" + strconv.Itoa(number)
	gateway := "node-" + strconv.Itoa(number+3)
	switch name {
	case node + "-cert.pem", node + "-key.pem", gateway + "-cert.pem", gateway + "-key.pem",
		"roots.pem", "authorization-policy.vibejson", "durable-ack-key", "catalog.vibejson",
		node + "-replica-control.vibejson", "initial-node-directory.vibejson",
		"catalog-genesis-" + node + ".vibejson":
		return true
	}
	return strings.HasPrefix(name, node+string(os.PathSeparator))
}

// The sender visits subtrees together. Sync every directory we leave,
// including implicit parents and empty directories. Re-entering a directory
// later simply syncs it again. Keep one path instead of walking the seed.
func moveVoterDirectory(stage, current, next string) error {
	for current != stage && current != next && !(len(next) > len(current) && next[len(current)] == os.PathSeparator && strings.HasPrefix(next, current)) {
		if err := syncDevDir(current); err != nil {
			return err
		}
		current = filepath.Dir(current)
	}
	if current != next {
		return os.MkdirAll(next, 0700)
	}
	return nil
}

// Extract into a fresh private staging directory. Never follow links or
// overwrite existing files. Publish only after every file is durable.
func readVoterFiles(r io.Reader, stage string, number int) error {
	digest := sha256.New()
	tr := tar.NewReader(io.TeeReader(r, digest))
	retry, _ := r.(*voterPrefix)
	block := imageblock.Borrow()
	defer block.Release()
	buf := block[:]
	stage = filepath.Clean(stage)
	if err := os.MkdirAll(stage, 0700); err != nil {
		return err
	}
	current := stage
	for {
		h, e := tr.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return e
		}
		name, e := filepath.Localize(h.Name)
		if e != nil || !voterFileAllowed(name, number) || (h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeDir) {
			return errors.New("invalid promotion seed entry")
		}
		path := filepath.Join(stage, name)
		next := filepath.Dir(path)
		if h.Typeflag == tar.TypeDir {
			next = path
		}
		if next != current {
			if e = moveVoterDirectory(stage, current, next); e != nil {
				return e
			}
			current = next
		}
		if h.Typeflag == tar.TypeDir {
			continue
		}
		if retry != nil && h.Size >= voterResumeThreshold {
			resumed, err := retry.resume(tr, name, path, h.Size, buf)
			if err != nil {
				return err
			}
			if resumed {
				continue
			}
		}
		if e = extractVoterFile(path, tr, buf); e != nil {
			return e
		}
	}
	var trailer, actual [sha256.Size]byte
	if _, e := io.ReadFull(r, trailer[:]); e != nil {
		return e
	}
	if !bytes.Equal(digest.Sum(actual[:0]), trailer[:]) {
		return errors.New("promotion voter seed checksum mismatch")
	}
	if err := moveVoterDirectory(stage, current, stage); err != nil {
		return err
	}
	return syncDevDir(stage)
}

// Outside the job length domain. The seed already binds the stream to
// one base. Only send after the local shard confirms Raft replication.
const voterCheckpoint = ^uint32(0)

func (n *promotionNodes) checkpoint(pos snapshot.Position) error {
	if n.remote[0] == nil {
		return nil
	}
	var frame [44]byte
	binary.BigEndian.PutUint32(frame[:4], voterCheckpoint)
	binary.BigEndian.PutUint64(frame[4:12], uint64(pos.End))
	copy(frame[12:], pos.Digest[:])
	for _, v := range n.remote {
		if err := v.send.SetWriteDeadline(time.Now().Add(devReadyTimeout)); err != nil {
			return err
		}
		if _, err := v.send.Write(frame[:]); err != nil {
			return err
		}
	}
	return nil
}

func readVoterJob(r io.Reader, root string) (dbimage.Job, error) {
	return readVoterStream(r, root, nil)
}

func readVoterStream(r io.Reader, root string, prepared *dbimage.Job) (dbimage.Job, error) {
	return readVoterCheckpoints(r, root, prepared, nil)
}
func readVoterCheckpoints(r io.Reader, root string, prepared *dbimage.Job, journal *voterJournal) (dbimage.Job, error) {
	var frame [44]byte
	var last snapshot.Position
	defer func() {
		if last.Base != "" && last.End > 0 {
			prepared.CaughtUp = last.String()
		}
	}()
	for {
		if _, err := io.ReadFull(r, frame[:4]); err != nil {
			return dbimage.Job{}, err
		}
		n := binary.BigEndian.Uint32(frame[:4])
		if n == voterCheckpoint && prepared != nil && prepared.Phase == "prepared" && prepared.RaftTail {
			if _, err := io.ReadFull(r, frame[4:]); err != nil {
				return dbimage.Job{}, err
			}
			if last.Base == "" {
				var err error
				last, err = snapshot.ParsePosition(prepared.Online)
				if err != nil {
					return dbimage.Job{}, err
				}
				if prepared.CaughtUp != "" {
					prior, e := snapshot.ParsePosition(prepared.CaughtUp)
					if e != nil || prior.Base != last.Base || prior.End < last.End {
						return dbimage.Job{}, errors.New("invalid voter checkpoint")
					}
					last = prior
				}
			}
			next := snapshot.Position{Base: last.Base, End: int64(binary.BigEndian.Uint64(frame[4:12]))}
			copy(next.Digest[:], frame[12:])
			if next.End <= 0 || next.End < last.End || next.End == last.End && next != last {
				return dbimage.Job{}, errors.New("regressing voter checkpoint")
			}
			if journal != nil {
				if err := journal.save(next); err != nil {
					return dbimage.Job{}, err
				}
			}
			last = next
			continue
		}
		return decodeVoterFrame(r, root, n)
	}
}

func decodeVoterFrame(r io.Reader, root string, n uint32) (dbimage.Job, error) {
	if n == 0 || n > dbimage.MaxJob {
		return dbimage.Job{}, errors.New("invalid voter job size")
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return dbimage.Job{}, err
	}
	return dbimage.DecodeJob(root, b)
}

func voterStage(root, id string, number int, manifest [sha256.Size]byte) string {
	key := sha256.Sum256([]byte(root + "\x00" + id + "\x00" + strconv.Itoa(number) + string(manifest[:])))
	return filepath.Join(filepath.Dir(root), fmt.Sprintf(".voter-install-%x", key))
}

func receivePromotionVoter(root, binary string, number int, recovery voterRecovery) error {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || !strings.HasPrefix(filepath.Base(root), "rf3-") {
		return errors.New("expected absolute RF3 voter root")
	}
	parent := filepath.Dir(root)
	unlock, e := dbimage.LockRoot(parent)
	if e != nil {
		return e
	}
	defer unlock()
	var expected [32]byte
	if _, e = io.ReadFull(os.Stdin, expected[:]); e != nil {
		return e
	}
	job, e := readVoterJob(os.Stdin, root)
	if e != nil || job.Online == "" || !job.RaftTail || (job.Phase != "prepared" && job.Phase != "active") {
		return errors.Join(errors.New("invalid voter job"), e)
	}
	manifest := filepath.Join("node-"+strconv.Itoa(number), "serve-rf3.vibejson")
	check := func(dir string) error {
		raw, e := readDevFile(filepath.Join(dir, manifest), 4<<20)
		if e != nil || sha256.Sum256(raw) != expected {
			return errors.Join(errors.New("voter manifest mismatch"), e)
		}
		return nil
	}
	if _, e = os.Lstat(root); errors.Is(e, os.ErrNotExist) {
		if job.Phase != "prepared" || job.Pending != "" || job.CaughtUp != "" {
			return errors.New("missing retained voter state")
		}
		stage := voterStage(root, job.ID, number, expected)
		previous := stage + ".previous"
		if e = rotateVoterStage(stage, previous); e != nil {
			return e
		}
		var input io.Reader = os.Stdin
		greeting := byte('S')
		if info, err := os.Lstat(previous); err == nil {
			if !info.IsDir() {
				return errors.New("invalid previous voter stage")
			}
			old, err := os.OpenRoot(previous)
			if err != nil {
				return err
			}
			defer old.Close()
			input = &voterPrefix{wire: os.Stdin, offsets: os.Stdout, previous: old}
			greeting = 'C'
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if e = os.Mkdir(stage, 0700); e != nil {
			return e
		}
		if _, e = os.Stdout.Write([]byte{greeting}); e != nil {
			return e
		}
		if e = readVoterFiles(input, stage, number); e != nil {
			if errors.Is(e, io.ErrUnexpectedEOF) || errors.Is(e, io.EOF) {
				return e
			}
			return errors.Join(e, os.RemoveAll(stage), os.RemoveAll(previous))
		}
		defer os.RemoveAll(stage)
		if greeting == 'C' {
			if e = os.RemoveAll(previous); e != nil {
				return e
			}
		}
		if e = check(stage); e != nil {
			return e
		}
		if e = os.Mkdir(filepath.Join(stage, dbimage.Directory), 0700); e != nil {
			return e
		}
		raw, e := job.Encode()
		if e != nil {
			return e
		}
		if e = dbimage.Replace(filepath.Join(stage, dbimage.Directory, "job"), raw); e != nil {
			return e
		}
		if e = syncDevDir(stage); e != nil {
			return e
		}
		if e = os.Rename(stage, root); e != nil {
			return e
		}
		if e = syncDevDir(parent); e != nil {
			return e
		}
	} else {
		if e != nil {
			return e
		}
		prior, e := dbimage.ReadJob(root)
		if e != nil || !voterCanResume(&prior, &job) {
			return errors.Join(errors.New("wrong retained voter"), e)
		}
		if e = check(root); e != nil {
			return e
		}
		// The previous receiver could have died just after publishing root.
		if e = syncDevDir(parent); e != nil {
			return e
		}
		if _, e = os.Stdout.Write([]byte{'R'}); e != nil {
			return e
		}
	}
	if _, e = os.Stdout.Write([]byte{'I'}); e != nil {
		return e
	}
	if b, err := voterByte(os.Stdin); err != nil || b != 'G' {
		return errors.Join(errors.New("voter not admitted"), err)
	}
	return servePromotionVoter(root, binary, manifest, number, expected, job, recovery, false)
}

func resumePromotionVoter(root, binary string, number int, recovery voterRecovery) error {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || !strings.HasPrefix(filepath.Base(root), "rf3-") {
		return errors.New("expected absolute RF3 voter root")
	}
	unlock, e := dbimage.LockRoot(filepath.Dir(root))
	if e != nil {
		return e
	}
	defer unlock()
	job, e := dbimage.ReadJob(root)
	if e != nil || !job.RaftTail || job.Pending != "" || job.Completed != 3*len(job.Schemas) || (job.Phase != "prepared" && !job.Active()) {
		return errors.Join(errors.New("invalid retained voter job"), e)
	}
	manifest := filepath.Join("node-"+strconv.Itoa(number), "serve-rf3.vibejson")
	raw, e := readDevFile(filepath.Join(root, manifest), 4<<20)
	if e != nil {
		return e
	}
	return servePromotionVoter(root, binary, manifest, number, sha256.Sum256(raw), job, recovery, true)
}

type standbyInput struct {
	input     *os.File
	interval  time.Duration
	reconcile func() bool
}

// Read the checkpoint length and body with a single readiness check
// when both are available. Partial frames still use the idle probe.
func (s *standbyInput) buffered() io.Reader { return bufio.NewReaderSize(s, 44) }

func (s *standbyInput) Read(p []byte) (int, error) {
	for s.reconcile != nil && len(p) > 0 {
		ready, err := voterReadable(s.input, s.interval)
		if err != nil {
			return 0, err
		}
		if ready {
			break
		}
		if s.reconcile() {
			s.reconcile = nil
		}
	}
	return s.input.Read(p)
}

func servePromotionVoter(root, binary, manifest string, number int, expected [32]byte, job dbimage.Job, recovery voterRecovery, resume bool) error {
	serve := recovery.serve
	var journal *voterJournal
	if recovery.standby {
		var err error
		journal, err = openVoterJournal(job, expected, number, recovery.name, resume)
		if err != nil {
			return err
		}
		defer journal.file.Close()
		if job.Phase == "prepared" {
			// A supervised restart can resend an earlier pending cut. Never
			// downgrade the minimum position for ledger reconciliation.
			if job.CaughtUp != "" {
				prior, e := snapshot.ParsePosition(job.CaughtUp)
				if e != nil || prior.Base != journal.last.Base || prior.End == journal.last.End && prior != journal.last {
					return errors.New("conflicting voter checkpoint")
				}
				if prior.End > journal.last.End {
					if resume {
						return errors.New("retained job ahead of voter journal")
					}
					if e = journal.save(prior); e != nil {
						return e
					}
				}
			}
			if cut := journal.last.String(); cut != job.Online {
				job.CaughtUp = cut
			}
		}
	}
	in, gate, e := os.Pipe()
	if e != nil {
		return e
	}
	child, e := startDevChildInput(binary, []string{"serve-node", "-manifest", filepath.Join(root, manifest), "-await-promotion"}, "vibedb-shard promotion preflight complete", in)
	in.Close()
	if e != nil {
		gate.Close()
		return e
	}
	defer func() { gate.Close(); stopDevChildren([]*devChild{child}) }()
	if e = waitDevReady(context.Background(), child); e != nil {
		return e
	}
	if !resume {
		if _, e = os.Stdout.Write([]byte{'P'}); e != nil {
			return e
		}
	}
	// Before activation EOF always stops the private shard. Only a durable
	// active decision can transfer its lifetime to the receiver host.
	var stop <-chan os.Signal
	if serve {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(signals)
		stop = signals
		// The supervisor can disappear between gate release and the stdout
		// acknowledgement. Have Write report EPIPE instead of killing us.
		brokenPipe := make(chan os.Signal, 1)
		signal.Notify(brokenPipe, syscall.SIGPIPE)
		defer signal.Stop(brokenPipe)
	}
	// Only the receiver holding the lock may persist activation. An input
	// goroutine must never publish a job after the receiver has returned.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var active dbimage.Job
	var idleDecision chan dbimage.Job
	var gateOpened chan struct{}
	if journal != nil && serve && !resume && recovery.addr != "" {
		idleDecision = make(chan dbimage.Job)
		gateOpened = make(chan struct{})
	}

	finished := make(chan error, 1)
	go func() {
		var err error
		var received dbimage.Job
		verified := job
		ledger := recovery.newProbe()
		defer ledger.close()
		if resume {
			err = io.EOF
		} else {
			var input io.Reader = os.Stdin
			var recovered dbimage.Job
			if idleDecision != nil {
				input = (&standbyInput{input: os.Stdin, interval: 2 * time.Second, reconcile: func() bool {
					// Only this reader advances the journal. A partial frame has
					// no standing until its entire checkpoint has been synced.
					decision, e := ledger.idle(ctx, job, journal.last)
					if e != nil {
						return false
					}
					select {
					case idleDecision <- decision:
						journal.sealed = true
						recovered = decision
						return true
					case <-ctx.Done():
						return true
					}
				}}).buffered()
			}
			received, err = readVoterCheckpoints(input, root, &verified, journal)
			if recovered.Phase == "active" {
				// A slow supervisor can still finish its original frame. Only
				// acknowledge a matching decision after the local gate opened.
				if err == nil && received.Active() && voterCanResume(&recovered, &received) {
					select {
					case <-ctx.Done():
					case <-gateOpened:
						_, _ = os.Stdout.Write([]byte{'A'})
					}
				}
				return
			}
		}
		if err == nil && verified.CaughtUp != "" && received.CaughtUp != verified.CaughtUp {
			err = errors.New("activation does not match verified checkpoint")
		}
		if serve && recovery.addr != "" && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
			received, err = ledger.recover(ctx, verified)
		}
		active = received
		finished <- err
	}()
	stopped := func() error { return fmt.Errorf("voter stopped: %v %s", child.waitError(), child.diagnostics.String()) }
	idle := false
	select {
	case <-stop:
		return nil
	case <-child.done:
		return stopped()
	case active = <-idleDecision:
		idle = true
	case err := <-finished:
		if err != nil {
			return err
		}
	}
	if !voterCanResume(&job, &active) || active.Phase != "active" || active.Pending != "" || active.Completed != 3*len(job.Schemas) {
		return errors.New("invalid voter activation")
	}
	if err := savePromotion(active); err != nil {
		return err
	}
	if _, err := gate.Write([]byte{1}); err != nil {
		return err
	}
	if idle {
		close(gateOpened)
	}
	var ackErr error
	if !resume && !idle {
		_, ackErr = os.Stdout.Write([]byte{'A'})
	}
	if !serve {
		if ackErr != nil {
			return ackErr
		}
		go func() { _, err := voterByte(os.Stdin); finished <- err }()
	}
	// A lost acknowledgement cannot undo activation. With --serve the
	// receiver holds the gate and workspace lock until local shutdown.
	select {
	case <-stop:
		return nil
	case <-child.done:
		return stopped()
	case err := <-finished:
		if err == io.EOF {
			return nil
		}
		return err
	}
}

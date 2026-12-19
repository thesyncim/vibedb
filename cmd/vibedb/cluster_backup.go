package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/servicetls"
	vibejson "github.com/thesyncim/vibejson"
)

const clusterBackupDefaultTimeout = 60 * time.Second

type clusterBackupOptions struct {
	action   string
	profile  string
	backupID string
	// allowPartialTransactions opts out of the default consistent cut.
	allowPartialTransactions bool
	snapshotTimestamp        uint64
	snapshotLogical          uint64
	asJSON                   bool
	timeout                  time.Duration
}

type clusterBackupListEntry struct {
	BackupID          string `json:"backup_id"`
	BackupProof       string `json:"backup_proof"`
	CatalogGeneration uint64 `json:"catalog_generation"`
	Groups            uint64 `json:"groups"`
	Bytes             uint64 `json:"bytes"`
	Consistent        bool   `json:"consistent"`
	SnapshotTimestamp uint64 `json:"snapshot_timestamp"`
	SnapshotLogical   uint32 `json:"snapshot_logical"`
}

type clusterBackupWireResponse struct {
	BackupID          string                   `json:"backup_id"`
	BackupStage       uint64                   `json:"backup_stage"`
	BackupProof       string                   `json:"backup_proof"`
	Consistent        bool                     `json:"consistent"`
	SnapshotTimestamp uint64                   `json:"snapshot_timestamp"`
	SnapshotLogical   uint32                   `json:"snapshot_logical"`
	BackupReleased    bool                     `json:"backup_released"`
	Backups           []clusterBackupListEntry `json:"backups"`
	Error             string                   `json:"error"`
}

type clusterBackupExchangeFunc func(ctx context.Context, profilePath string, requestLine []byte) ([]byte, error)

func runClusterBackup(args []string) int {
	return runClusterBackupWithWriters(args, os.Stdout, os.Stderr, exchangeClusterBackupLine)
}

func runClusterBackupWithWriters(
	args []string,
	stdout, stderr io.Writer,
	exchange clusterBackupExchangeFunc,
) int {
	opts, err := parseClusterBackupFlags(args, stderr)
	if errors.Is(err, errUsageReported) {
		return 2
	}
	if err != nil {
		return usageError(stderr, "cluster backup", "%v", err)
	}
	if opts.action == "create" && opts.backupID == "" {
		generated, genErr := newClusterBackupID()
		if genErr != nil {
			fmt.Fprintf(stderr, "cluster backup: generate backup ID: %v\n", genErr)
			return 1
		}
		opts.backupID = generated
	}
	requestLine, err := encodeClusterBackupRequest(opts)
	if err != nil {
		return usageError(stderr, "cluster backup", "%v", err)
	}
	timeout := opts.timeout
	if timeout <= 0 {
		timeout = clusterBackupDefaultTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	responseLine, err := exchange(ctx, opts.profile, requestLine)
	if err != nil {
		fmt.Fprintf(stderr, "cluster backup %s: %v\n", opts.action, err)
		return 1
	}
	var response clusterBackupWireResponse
	if err := vibejson.Unmarshal(responseLine, &response); err != nil {
		fmt.Fprintf(stderr, "cluster backup %s: decode response: %v\n", opts.action, err)
		return 1
	}
	if response.Error != "" {
		if opts.asJSON {
			writeLine(stdout, responseLine)
		}
		fmt.Fprintf(stderr, "cluster backup %s: %s\n", opts.action, response.Error)
		return 1
	}
	if opts.action == "create" {
		if err := validateCreateReply(opts, &response); err != nil {
			fmt.Fprintf(stderr, "cluster backup create: %v; check status for backup_id=%s before retrying\n", err, opts.backupID)
			return 1
		}
	}
	if err := writeClusterBackupResponse(stdout, opts.action, responseLine, response, opts.asJSON); err != nil {
		fmt.Fprintf(stderr, "cluster backup %s: write response: %v\n", opts.action, err)
		return 1
	}
	return 0
}

// A legacy gateway can accept the default request but export independent
// cuts. Require evidence for the requested mode before reporting success.
func validateCreateReply(opts clusterBackupOptions, r *clusterBackupWireResponse) error {
	const exportedStage = 3
	if r.BackupID != opts.backupID || r.BackupStage != exportedStage || !validClusterBackupID(r.BackupProof) || r.BackupReleased {
		return errors.New("missing or mismatched backup publication")
	}
	if opts.allowPartialTransactions {
		if r.Consistent || r.SnapshotTimestamp != 0 || r.SnapshotLogical != 0 {
			return errors.New("unexpected coordinated backup")
		}
		return nil
	}
	if !r.Consistent || r.SnapshotTimestamp == 0 || r.SnapshotTimestamp > math.MaxInt64 || r.SnapshotLogical > math.MaxInt32 {
		return errors.New("gateway did not confirm a consistent snapshot")
	}
	if opts.snapshotTimestamp != 0 && (opts.snapshotTimestamp != r.SnapshotTimestamp || opts.snapshotLogical != uint64(r.SnapshotLogical)) {
		return errors.New("gateway returned a different snapshot timestamp")
	}
	return nil
}

func parseClusterBackupFlags(args []string, stderr io.Writer) (clusterBackupOptions, error) {
	action := "create"
	flagArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "create", "list", "status", "release":
			action = args[0]
			flagArgs = args[1:]
		default:
			return clusterBackupOptions{}, fmt.Errorf("unknown backup action %q", args[0])
		}
	}
	fs := flag.NewFlagSet("cluster backup "+action, flag.ContinueOnError)
	opts := clusterBackupOptions{action: action}
	fs.StringVar(&opts.profile, "profile", "", "canonical authenticated operator client profile")
	fs.StringVar(&opts.backupID, "backup-id", "", "64 lowercase hex digit backup operation ID")
	fs.BoolVar(&opts.allowPartialTransactions, "allow-partial-transactions", false,
		"export each group's latest state independently instead of one consistent cut; a transaction across groups can be captured in only some of them")
	fs.Uint64Var(&opts.snapshotTimestamp, "snapshot-timestamp", 0, "optional HLC physical wall-time (Unix nanos) of the consistent cut")
	fs.Uint64Var(&opts.snapshotLogical, "snapshot-logical", 0, "optional HLC logical tick of the consistent cut; requires --snapshot-timestamp")
	fs.BoolVar(&opts.asJSON, "json", false, "emit the canonical machine-readable response")
	fs.DurationVar(&opts.timeout, "timeout", clusterBackupDefaultTimeout, "request timeout")
	if !parseCommandFlags(stderr, fs, "cluster backup "+action, flagArgs) {
		return clusterBackupOptions{}, errUsageReported
	}
	if opts.profile == "" {
		return clusterBackupOptions{}, errors.New("--profile is required")
	}
	if opts.timeout < 0 {
		return clusterBackupOptions{}, errors.New("--timeout must not be negative")
	}
	switch action {
	case "create":
		if opts.backupID != "" && !validClusterBackupID(opts.backupID) {
			return clusterBackupOptions{}, errors.New("invalid backup-id")
		}
		if opts.allowPartialTransactions && (opts.snapshotTimestamp != 0 || opts.snapshotLogical != 0) {
			return clusterBackupOptions{}, errors.New("snapshot-timestamp names a consistent cut; it cannot be combined with --allow-partial-transactions")
		}
		if opts.snapshotTimestamp > math.MaxInt64 || opts.snapshotLogical > math.MaxInt32 {
			return clusterBackupOptions{}, errors.New("snapshot timestamp out of range")
		}
		if opts.snapshotLogical != 0 && opts.snapshotTimestamp == 0 {
			return clusterBackupOptions{}, errors.New("snapshot-logical requires --snapshot-timestamp")
		}
	case "list":
		if opts.backupID != "" || opts.allowPartialTransactions || opts.snapshotTimestamp != 0 || opts.snapshotLogical != 0 {
			return clusterBackupOptions{}, errors.New("unexpected flags for list")
		}
	case "status", "release":
		if !validClusterBackupID(opts.backupID) || opts.allowPartialTransactions || opts.snapshotTimestamp != 0 || opts.snapshotLogical != 0 {
			return clusterBackupOptions{}, errors.New("invalid flags for status/release")
		}
	}
	return opts, nil
}

func validClusterBackupID(id string) bool {
	if len(id) != sha256.Size*2 {
		return false
	}
	nonzero := false
	for i := range len(id) {
		c := id[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
		nonzero = nonzero || c != '0'
	}
	return nonzero
}

func newClusterBackupID() (string, error) {
	var raw [sha256.Size]byte
	for raw == ([sha256.Size]byte{}) {
		if _, err := rand.Read(raw[:]); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(raw[:]), nil
}

func encodeClusterBackupRequest(opts clusterBackupOptions) ([]byte, error) {
	var buf []byte
	switch opts.action {
	case "list":
		buf = append(buf, `{"op":"backup_list"}`...)
	case "status":
		if !validClusterBackupID(opts.backupID) {
			return nil, errors.New("invalid backup-id")
		}
		buf = append(buf, `{"op":"backup_status","backup_id":"`...)
		buf = append(buf, opts.backupID...)
		buf = append(buf, `"}`...)
	case "release":
		if !validClusterBackupID(opts.backupID) {
			return nil, errors.New("invalid backup-id")
		}
		buf = append(buf, `{"op":"backup_release","backup_id":"`...)
		buf = append(buf, opts.backupID...)
		buf = append(buf, `"}`...)
	case "create":
		if !validClusterBackupID(opts.backupID) {
			return nil, errors.New("invalid backup-id")
		}
		buf = append(buf, `{"op":"backup","backup_id":"`...)
		buf = append(buf, opts.backupID...)
		buf = append(buf, '"')
		if opts.allowPartialTransactions {
			buf = append(buf, `,"allow_partial_transactions":true`...)
		} else if opts.snapshotTimestamp != 0 {
			buf = append(buf, `,"snapshot_timestamp":`...)
			buf = strconv.AppendUint(buf, opts.snapshotTimestamp, 10)
			if opts.snapshotLogical != 0 {
				buf = append(buf, `,"snapshot_logical":`...)
				buf = strconv.AppendUint(buf, opts.snapshotLogical, 10)
			}
		}
		buf = append(buf, '}')
	default:
		return nil, fmt.Errorf("unknown backup action %q", opts.action)
	}
	buf = append(buf, '\n')
	return buf, nil
}

func exchangeClusterBackupLine(ctx context.Context, profilePath string, requestLine []byte) ([]byte, error) {
	profile, err := clustercontrol.LoadProfile(profilePath)
	if err != nil {
		return nil, fmt.Errorf("load profile: %w", err)
	}
	tlsProfile, err := servicetls.LoadProfile(profile.Certificate, profile.Key, profile.Roots, profile.IdentityOID, time.Now)
	if err != nil {
		return nil, fmt.Errorf("load TLS profile: %w", err)
	}
	var serverNode rafttransport.NodeID
	if n, decErr := hex.Decode(serverNode[:], []byte(profile.ServerNode)); decErr != nil || n != len(serverNode) {
		return nil, errors.New("invalid server_node in profile")
	}
	transport, err := servicetls.NewClient(servicetls.ClientOptions{
		TLS: tlsProfile, Class: rafttransport.TrafficGatewayClient,
		Endpoints: []servicetls.Endpoint{{Address: profile.Address, Node: serverNode}},
		Dial: func(dialCtx context.Context, address string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(dialCtx, "tcp", address)
		},
		HandshakeDeadline: func() time.Time { return time.Now().Add(5 * time.Second) },
		MaxConnections:    1, MaxHandshakes: 1,
	})
	if err != nil {
		return nil, err
	}
	defer transport.Close()

	conn, err := transport.Dial(ctx, profile.Address)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	}
	if _, err := conn.Write(requestLine); err != nil {
		return nil, err
	}
	reader := bufio.NewReaderSize(conn, clustercontrol.MaxResponseBytes+1)
	responseLine, err := reader.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(responseLine) > clustercontrol.MaxResponseBytes {
		return nil, clustercontrol.ErrFrameBound
	}
	return responseLine, nil
}

func writeClusterBackupResponse(
	out io.Writer,
	action string,
	rawLine []byte,
	resp clusterBackupWireResponse,
	asJSON bool,
) error {
	if asJSON {
		return writeLine(out, rawLine)
	}
	if action == "list" {
		if len(resp.Backups) == 0 {
			_, err := fmt.Fprintln(out, "backups=0")
			return err
		}
		for _, entry := range resp.Backups {
			_, err := fmt.Fprintf(out, "backup_id=%s backup_proof=%s catalog_generation=%d groups=%d bytes=%d consistent=%t",
				entry.BackupID, entry.BackupProof, entry.CatalogGeneration, entry.Groups, entry.Bytes, entry.Consistent)
			if err != nil {
				return err
			}
			if entry.Consistent && entry.SnapshotTimestamp != 0 {
				if _, err := fmt.Fprintf(out, " snapshot_timestamp=%d", entry.SnapshotTimestamp); err != nil {
					return err
				}
				if entry.SnapshotLogical != 0 {
					if _, err := fmt.Fprintf(out, " snapshot_logical=%d", entry.SnapshotLogical); err != nil {
						return err
					}
				}
			}
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
		}
		return nil
	}
	_, err := fmt.Fprintf(out, "backup_id=%s", resp.BackupID)
	if err != nil {
		return err
	}
	if resp.BackupStage != 0 {
		if _, err := fmt.Fprintf(out, " backup_stage=%d", resp.BackupStage); err != nil {
			return err
		}
	}
	if resp.BackupProof != "" {
		if _, err := fmt.Fprintf(out, " backup_proof=%s", resp.BackupProof); err != nil {
			return err
		}
	}
	if action == "create" || resp.Consistent {
		if _, err := fmt.Fprintf(out, " consistent=%t", resp.Consistent); err != nil {
			return err
		}
	}
	if resp.Consistent {
		if resp.SnapshotTimestamp != 0 {
			if _, err := fmt.Fprintf(out, " snapshot_timestamp=%d", resp.SnapshotTimestamp); err != nil {
				return err
			}
			if resp.SnapshotLogical != 0 {
				if _, err := fmt.Fprintf(out, " snapshot_logical=%d", resp.SnapshotLogical); err != nil {
					return err
				}
			}
		}
	}
	if resp.BackupReleased {
		if _, err := fmt.Fprint(out, " backup_released=true"); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintln(out)
	return err
}

func writeLine(out io.Writer, raw []byte) error {
	trimmed := strings.TrimRight(string(raw), "\r\n")
	_, err := fmt.Fprintln(out, trimmed)
	return err
}

func clusterBackupUsage(w io.Writer) {
	fmt.Fprintln(w, "usage:")
	fmt.Fprintln(w, "  vibedb cluster backup [create] --profile <auth-client.vibejson> [--backup-id <hex>] [--snapshot-timestamp <ns> [--snapshot-logical <n>] | --allow-partial-transactions] [--json] [--timeout <duration>]")
	fmt.Fprintln(w, "  vibedb cluster backup list --profile <auth-client.vibejson> [--json] [--timeout <duration>]")
	fmt.Fprintln(w, "  vibedb cluster backup status --profile <auth-client.vibejson> --backup-id <hex> [--json] [--timeout <duration>]")
	fmt.Fprintln(w, "  vibedb cluster backup release --profile <auth-client.vibejson> --backup-id <hex> [--json] [--timeout <duration>]")
}

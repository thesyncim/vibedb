//go:build linux

package gatewayruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/rf3testfixture"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/servicetls"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	vibejson "github.com/thesyncim/vibejson"
)

const (
	// devRepeatedSplitPressureOps is the point-read rate the pressure driver
	// holds regardless of how many keys it targets: above the 64-operation
	// source window's 90% trigger, below 85% of capacity for each balanced
	// child of that source.
	devRepeatedSplitPressureOps = 80
	// The tracker qualifies 6 of 8 one-second windows and its controller is
	// rebuilt on each catalog generation, so one phase needs at least eight
	// clean windows after the previous split publishes. Allow over five times that.
	devRepeatedSplitPressureBudget = 45 * time.Second
	devRepeatedSplitRequestBudget  = 8_192
)

// devRepeatedSplitBins places two keys in each eighth of the keyspace, so
// every balanced cut down to depth three separates populated bins.
var devRepeatedSplitBins = []int{
	autosplit.BinCount * 1 / 16, autosplit.BinCount * 3 / 16, autosplit.BinCount * 5 / 16, autosplit.BinCount * 7 / 16,
	autosplit.BinCount * 9 / 16, autosplit.BinCount * 11 / 16, autosplit.BinCount * 13 / 16, autosplit.BinCount * 15 / 16,
}

// devRepeatedSplitHarness owns one `vibedb cluster dev` supervisor, its
// catalog observer, and one native client issuer. values holds the expected
// "value" of every key; every write updates it before any read checks it.
type devRepeatedSplitHarness struct {
	t            *testing.T
	ctx          context.Context
	process      *rf3testfixture.ExternalProcess
	state        string
	manifest     devHotProcessManifest
	profile      *rafttransport.PeerTLS
	client       *rafttransport.PeerTLS
	gatewayNode  rafttransport.NodeID
	authority    *gateway.ReplicatedCatalogAuthority
	wire         *hotMutationWireClient
	reference    gateway.ReplicatedIssuerReference
	sequence     uint64
	readOrdinal  uint64
	table        string
	keys         []string
	values       []uint64
	distribution distribution.DistributionName
	root         gateway.ReplicatedShardDescriptor
	points       *gateway.ReplicatedExecutor
	// probeLanes counts the issuer lanes spent on requests that must be
	// refused; lane zero carries every committed write.
	probeLanes uint16
}

func startDevRepeatedSplitHarness(t *testing.T, table string, extra []string) *devRepeatedSplitHarness {
	t.Helper()
	// Keep the DDL Unix socket below the platform pathname bound.
	root, err := os.MkdirTemp("/tmp", "vdb-rsplit-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove development cluster fixture root: %v", err)
		}
	})
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	vibedbBinary := filepath.Join(bin, "vibedb")
	shardBinary := filepath.Join(bin, "vibedb-shard")
	gatewayBinary := filepath.Join(bin, "vibedb-gateway")
	replicaProcessBuild(t, t.Context(), vibedbBinary, "./cmd/vibedb")
	replicaProcessBuild(t, t.Context(), shardBinary, "./cmd/vibedb-shard")
	replicaProcessBuild(t, t.Context(), gatewayBinary, "./cmd/vibedb-gateway")
	// Cold compilation is bounded by the test deadline; the qualification
	// budget starts once the binaries exist.
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Minute)
	t.Cleanup(cancel)
	h := &devRepeatedSplitHarness{t: t, ctx: ctx, state: filepath.Join(root, "state"), table: table}
	args := append([]string{"cluster", "dev", "--replicas", "3", "--root", h.state, "--diagnostics-on-exit",
		"--shard-binary", shardBinary, "--gateway-binary", gatewayBinary}, extra...)
	h.process = &rf3testfixture.ExternalProcess{Binary: vibedbBinary, Args: args}
	if err := h.process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		replicaProcessStop(t, h.process)
		if t.Failed() {
			t.Logf("development cluster process diagnostics:\n%s", h.process.Diagnostics())
		}
	})
	if err := h.process.WaitReady(ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		t.Fatalf("cluster readiness: %v\n%s", err, h.process.Diagnostics())
	}
	raw, err := os.ReadFile(filepath.Join(h.state, "cluster.vibejson"))
	if err != nil {
		t.Fatal(err)
	}
	if err = vibejson.Unmarshal(raw, &h.manifest); err != nil || h.manifest.Nodes != 3 {
		t.Fatalf("dev cluster manifest=%+v err=%v", h.manifest, err)
	}
	if h.profile, err = servicetls.LoadProfile(h.manifest.GatewayCertificate, h.manifest.GatewayKey,
		h.manifest.Roots, "1.3.6.1.4.1.32473.1.1", time.Now); err != nil {
		t.Fatal(err)
	}
	if h.client, err = servicetls.LoadProfile(h.manifest.ClientCertificate, h.manifest.ClientKey,
		h.manifest.Roots, "1.3.6.1.4.1.32473.1.1", time.Now); err != nil {
		t.Fatal(err)
	}
	decoded, err := hex.DecodeString(h.manifest.GatewayNode)
	if err != nil || len(decoded) != len(h.gatewayNode) {
		t.Fatalf("gateway node=%q err=%v", h.manifest.GatewayNode, err)
	}
	copy(h.gatewayNode[:], decoded)
	snapshot, err := gateway.LoadSnapshot(h.manifest.CatalogPath)
	if err != nil {
		t.Fatal(err)
	}
	var closeAuthority func()
	h.authority, closeAuthority = hotMutationCatalogAuthority(t, h.profile, snapshot, filepath.Join(root, "catalog-observer-session"), 1)
	t.Cleanup(closeAuthority)
	catalog := h.catalog()
	placement, found := catalog.Placement(table)
	if !found {
		t.Fatalf("%s placement missing", table)
	}
	h.distribution = placement.Distribution
	descriptors := h.descriptors(catalog)
	if len(descriptors) != 1 {
		t.Fatalf("%s starts with %d shards", table, len(descriptors))
	}
	h.root = descriptors[0]
	h.dial()
	h.reference = h.openLane(0)
	return h
}

func (h *devRepeatedSplitHarness) dial() {
	h.t.Helper()
	connection := hotMutationDialGateway(h.t, h.client, h.gatewayNode, h.manifest.ClientEndpoint)
	h.t.Cleanup(func() { _ = connection.Close() })
	h.wire = &hotMutationWireClient{connection: connection, reader: bufio.NewReader(connection)}
}

// openLane opens one issuer lane. Reopening a lane returns the same durable
// lane, so its sequence continues rather than restarting.
func (h *devRepeatedSplitHarness) openLane(lane uint16) gateway.ReplicatedIssuerReference {
	h.t.Helper()
	open := gateway.ReplicatedIssuerOpen{Installation: replication.ID128{0x81}, Epoch: 1, LaneOrdinal: lane}
	response, _ := h.wire.roundTrip(h.t, sessionProtocolIssuerOpenRequest(h.t, open))
	var decoded struct {
		OK             bool   `json:"ok"`
		InstallationID string `json:"installation_id"`
		IssuerEpoch    uint64 `json:"issuer_epoch"`
		LaneOrdinal    uint16 `json:"lane_ordinal"`
		GrantDigest    string `json:"grant_digest"`
	}
	if json.Unmarshal(response, &decoded) != nil || !decoded.OK || decoded.LaneOrdinal != lane {
		h.t.Fatalf("issuer_open lane=%d response=%s", lane, response)
	}
	installation, installationErr := hex.DecodeString(decoded.InstallationID)
	grant, grantErr := hex.DecodeString(decoded.GrantDigest)
	if installationErr != nil || grantErr != nil || len(installation) != 16 || len(grant) != 32 {
		h.t.Fatalf("issuer_open lane=%d response=%s", lane, response)
	}
	var reference gateway.ReplicatedIssuerReference
	copy(reference.Installation[:], installation)
	copy(reference.GrantDigest[:], grant)
	reference.Epoch, reference.LaneOrdinal = decoded.IssuerEpoch, decoded.LaneOrdinal
	return reference
}

// catalog reads the live catalog. A restarted supervisor reports ready before
// every catalog voter serves, so a bounded retry precedes failure.
func (h *devRepeatedSplitHarness) catalog() *gateway.Snapshot {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		catalog, err := h.authority.Read(h.ctx)
		if err == nil {
			return catalog
		}
		if time.Now().After(deadline) || h.ctx.Err() != nil {
			h.t.Fatalf("read live catalog: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// descriptors returns the table distribution's shards in range order.
func (h *devRepeatedSplitHarness) descriptors(catalog *gateway.Snapshot) []gateway.ReplicatedShardDescriptor {
	h.t.Helper()
	ranges := h.ranges(catalog)
	var result []gateway.ReplicatedShardDescriptor
	for _, descriptor := range catalog.ReplicatedShardDescriptors() {
		if descriptor.Distribution == h.distribution {
			result = append(result, descriptor)
		}
	}
	slices.SortFunc(result, func(a, b gateway.ReplicatedShardDescriptor) int {
		return distribution.ComparePoints(ranges[a.Shard].Start, ranges[b.Shard].Start)
	})
	return result
}

func (h *devRepeatedSplitHarness) ranges(catalog *gateway.Snapshot) map[distribution.ShardID]distribution.KeyRange {
	h.t.Helper()
	manifest, ok := catalog.Manifest(h.distribution)
	if !ok {
		h.t.Fatal("table manifest missing")
	}
	ranges := make(map[distribution.ShardID]distribution.KeyRange, manifest.ShardCount())
	for i := 0; i < manifest.ShardCount(); i++ {
		shard, _ := manifest.ShardMetadataAt(i)
		ranges[shard.ID] = shard.Range
	}
	return ranges
}

func (h *devRepeatedSplitHarness) route(catalog *gateway.Snapshot, shard distribution.ShardID) gateway.ReplicatedRoute {
	h.t.Helper()
	var replicas [gateway.ServingReplicaCount]gateway.ReplicatedEndpoint
	route, ok := catalog.ResolveReplicatedRoute(h.distribution, shard, replicas[:0])
	if !ok {
		h.t.Fatalf("route %s/%s missing", h.distribution, shard)
	}
	return route
}

// keysIn returns the indexes of the seeded keys whose point the shard owns.
func (h *devRepeatedSplitHarness) keysIn(catalog *gateway.Snapshot, shard distribution.ShardID) []int {
	h.t.Helper()
	owned := h.ranges(catalog)[shard]
	var indexes []int
	for index, key := range h.keys {
		if owned.Contains(devHotKeyPoint(h.t, key)) {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

func (h *devRepeatedSplitHarness) execute(statements []serveStatement) {
	h.t.Helper()
	h.sequence++
	h.wire.executeObserved(h.t, hotMutationRequest(h.t, h.reference, h.sequence, statements), h.sequence)
}

// refuse requires the gateway to refuse the request on three fresh issuer
// lanes. A unique collision surfaces as a retryable conflict, so one refusal
// alone cannot be told from a transient one; a transient conflict would let a
// later attempt commit and fail the test. Fresh lanes keep lane zero's
// sequence independent of whether a refused request consumed its slot.
func (h *devRepeatedSplitHarness) refuse(statements []serveStatement) {
	h.t.Helper()
	for attempt := 0; attempt < 3; attempt++ {
		h.probeLanes++
		reference := h.openLane(h.probeLanes)
		response, _ := h.wire.roundTrip(h.t, hotMutationRequest(h.t, reference, 1, statements))
		if strings.Contains(string(response), `"committed":true`) {
			h.t.Fatalf("request that must be refused committed on attempt %d: %s", attempt+1, response)
		}
	}
}

func (h *devRepeatedSplitHarness) read(indexes []int) {
	h.t.Helper()
	keys := make([]string, len(indexes))
	values := make([]uint64, len(indexes))
	for i, index := range indexes {
		keys[i], values[i] = h.keys[index], h.values[index]
	}
	h.readOrdinal++
	devHotReadDocumentValues(h.t, h.wire, devHotReadRequestForTable(h.t, h.table, keys), keys, values, h.readOrdinal, nil)
}

func (h *devRepeatedSplitHarness) readAll() {
	h.t.Helper()
	all := make([]int, len(h.keys))
	for index := range all {
		all[index] = index
	}
	h.read(all)
}

// pressure holds the fixed point-read rate on exactly the keys target owns
// until one split of target is admitted, and returns its operation ID.
func (h *devRepeatedSplitHarness) pressure(target gateway.ReplicatedShardDescriptor) [32]byte {
	h.t.Helper()
	// An intent reopens against its admission generation or the next one.
	// The phase-start catalog is that generation; a fresh read covers an
	// admission that followed an unrelated catalog cut.
	catalog := h.catalog()
	hot := h.keysIn(catalog, target.Shard)
	if len(hot) < 2 {
		h.t.Fatalf("shard %s owns %d seeded keys", target.Shard, len(hot))
	}
	pace := time.NewTicker(time.Duration(len(hot)) * time.Second / devRepeatedSplitPressureOps)
	defer pace.Stop()
	deadline := time.Now().Add(devRepeatedSplitPressureBudget)
	for reads := 1; time.Now().Before(deadline); reads++ {
		select {
		case <-h.ctx.Done():
			h.t.Fatal(context.Cause(h.ctx))
		case <-pace.C:
		}
		if h.wire.requests > devRepeatedSplitRequestBudget {
			h.t.Fatalf("request budget exhausted: %d", h.wire.requests)
		}
		h.read(hot)
		if reads%8 != 0 {
			continue
		}
		_, splits, err := devHotSplitOperations(h.t, h.ctx, h.authority)
		if err != nil || len(splits) == 0 {
			continue
		}
		plan, err := splitcontroller.OpenPlanIntent(splits[0].Intent, catalog)
		if err != nil {
			current := h.catalog()
			if plan, err = splitcontroller.OpenPlanIntent(splits[0].Intent, current); err != nil {
				h.t.Fatalf("split operation %x reopens against neither generation %d nor %d: %v",
					splits[0].ID, catalog.Generation(), current.Generation(), err)
			}
		}
		name, shard, allocation := plan.SourceAllocation()
		if name != target.Distribution || shard != target.Shard || allocation != target.AllocationGeneration {
			h.t.Fatalf("pressure on %s/%s admitted a split of %s/%s", target.Distribution, target.Shard, name, shard)
		}
		return splits[0].ID
	}
	h.t.Fatalf("pressure on %s/%s (%d keys) admitted no split within %s", target.Distribution, target.Shard, len(hot), devRepeatedSplitPressureBudget)
	return [32]byte{}
}

// split pressures target, waits until its operation is published, pruned,
// retired, and collected, and returns the new catalog.
func (h *devRepeatedSplitHarness) split(target gateway.ReplicatedShardDescriptor) *gateway.Snapshot {
	h.t.Helper()
	before := h.catalog()
	operation := h.pressure(target)
	return hotMutationWaitSplitComplete(h.t, h.ctx, h.authority, before.Generation()+1, operation,
		h.route(before, target.Shard), h.process)
}

func (h *devRepeatedSplitHarness) restart() {
	h.t.Helper()
	if err := h.process.Stop(h.ctx); err != nil {
		h.t.Fatalf("supervisor stop: %v\n%s", err, h.process.Diagnostics())
	}
	if err := h.process.Start(); err != nil {
		h.t.Fatalf("supervisor start: %v", err)
	}
	if err := h.process.WaitReady(h.ctx, "VibeDB development RF3 physical cluster ready:"); err != nil {
		h.t.Fatalf("supervisor readiness: %v\n%s", err, h.process.Diagnostics())
	}
	// Reads retry until leaders serve; only then reopen the write lane.
	h.dial()
	h.readAll()
	h.reference = h.openLane(0)
}

func (h *devRepeatedSplitHarness) replicaControl() []byte {
	h.t.Helper()
	raw, err := os.ReadFile(h.manifest.ReplicaControl)
	if err != nil {
		h.t.Fatal(err)
	}
	return raw
}

// checkTopology proves the catalog partitions the keyspace, every shard has a
// leader, no operation remains, every child resolves its lineage to the root,
// and the retained root kept its group, allocation, and relation digest.
func (h *devRepeatedSplitHarness) checkTopology(catalog *gateway.Snapshot) []gateway.ReplicatedShardDescriptor {
	h.t.Helper()
	descriptors := h.descriptors(catalog)
	ranges := h.ranges(catalog)
	byGroup := make(map[raftmember.GroupKey]gateway.ReplicatedShardDescriptor, len(descriptors))
	next := distribution.KeyspacePoint{}
	for index, descriptor := range descriptors {
		owned := ranges[descriptor.Shard]
		if owned.Start != next || index == len(descriptors)-1 && !owned.End.Max || index < len(descriptors)-1 && owned.End.Max {
			h.t.Fatalf("shard %s range %+v does not continue the partition at %x", descriptor.Shard, owned, next)
		}
		next = owned.End.Point
		if hotMutationLeader(h.t, h.profile, h.route(catalog, descriptor.Shard)) == 0 {
			h.t.Fatalf("shard %s has no leader", descriptor.Shard)
		}
		byGroup[descriptor.Group] = descriptor
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		entries, _, err := devHotSplitOperations(h.t, h.ctx, h.authority)
		if err == nil && len(entries) == 0 {
			break
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("operation directory not empty: %v err=%v", entries, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	root, found := byGroup[h.root.Group]
	if !found || root.Shard != h.root.Shard || root.AllocationGeneration != h.root.AllocationGeneration ||
		root.Command.RelationManifestDigest != h.root.Command.RelationManifestDigest || root.SplitOrigin != nil {
		h.t.Fatalf("retained root changed: root=%+v initial=%+v found=%t", root, h.root, found)
	}
	for _, descriptor := range descriptors {
		if descriptor.Group == h.root.Group {
			continue
		}
		origin := descriptor.SplitOrigin
		if origin == nil || origin.RootGroup != h.root.Group || origin.Creation.Member == 0 ||
			!origin.Creation.Range.Contains(ranges[descriptor.Shard].Start) {
			h.t.Fatalf("child %s has no resolvable creation checkpoint: %+v", descriptor.Shard, origin)
		}
		for depth, parent := 0, origin.ParentGroup; parent != h.root.Group; depth++ {
			ancestor, present := byGroup[parent]
			if !present || ancestor.SplitOrigin == nil || depth == 8 {
				h.t.Fatalf("child %s lineage breaks at group %x", descriptor.Shard, parent.GroupID)
			}
			parent = ancestor.SplitOrigin.ParentGroup
		}
	}
	return descriptors
}

// checkWrites proves every shard accepts a routed UPDATE and serves it back.
func (h *devRepeatedSplitHarness) checkWrites(catalog *gateway.Snapshot, update func(index int) serveStatement) {
	h.t.Helper()
	for _, descriptor := range h.descriptors(catalog) {
		owned := h.keysIn(catalog, descriptor.Shard)
		if len(owned) == 0 {
			h.t.Fatalf("shard %s owns no seeded key", descriptor.Shard)
		}
		index := owned[0]
		h.values[index] += 1_000
		h.execute([]serveStatement{update(index)})
		h.read([]int{index})
	}
	h.readAll()
}

func devRepeatedSplitDocumentUpdate(h *devRepeatedSplitHarness) func(int) serveStatement {
	return func(index int) serveStatement {
		return serveStatement{SQL: `UPDATE documents SET "$doc" = ? WHERE id = ?`, Params: []serveParam{
			{Kind: "document", Text: fmt.Sprintf(`{"id":%q,"value":%d}`, h.keys[index], h.values[index])},
			{Kind: "string", Text: h.keys[index]},
		}}
	}
}

// nonRetained returns the only shard a completed split created.
func (h *devRepeatedSplitHarness) nonRetained(before, after []gateway.ReplicatedShardDescriptor) gateway.ReplicatedShardDescriptor {
	h.t.Helper()
	var created []gateway.ReplicatedShardDescriptor
	for _, descriptor := range after {
		if !slices.ContainsFunc(before, func(old gateway.ReplicatedShardDescriptor) bool { return old.Group == descriptor.Group }) {
			created = append(created, descriptor)
		}
	}
	if len(created) != 1 || len(after) != len(before)+1 {
		h.t.Fatalf("split created %d shards (%d -> %d)", len(created), len(before), len(after))
	}
	return created[0]
}

func (h *devRepeatedSplitHarness) byGroup(descriptors []gateway.ReplicatedShardDescriptor, group raftmember.GroupKey) gateway.ReplicatedShardDescriptor {
	h.t.Helper()
	for _, descriptor := range descriptors {
		if descriptor.Group == group {
			return descriptor
		}
	}
	h.t.Fatalf("group %x is not in the catalog", group.GroupID)
	return gateway.ReplicatedShardDescriptor{}
}

// Repeated splits on the default table: the root, its non-retained child, a
// supervisor restart, the retained root again, then a depth-two child. Each
// split's source is derived from the catalog, never from the static
// inventory, and the controller admits one operation per pressure cut.
func TestGatewayDevRepeatedSplitsOnDefaultTable(t *testing.T) {
	if os.Getenv("VIBEDB_DEV_HOT_SPLIT_REPEATED") != "1" {
		t.Skip("set VIBEDB_DEV_HOT_SPLIT_REPEATED=1 for repeated-split qualification")
	}
	h := startDevRepeatedSplitHarness(t, "documents", nil)
	h.keys = devHotStableSplitKeys(t, 16, devRepeatedSplitBins)
	seed := make([]serveStatement, len(h.keys))
	h.values = make([]uint64, len(h.keys))
	for index, key := range h.keys {
		h.values[index] = uint64(index + 1)
		seed[index] = serveStatement{SQL: `INSERT INTO documents VALUES (?)`, Params: []serveParam{{
			Kind: "document", Text: fmt.Sprintf(`{"id":%q,"value":%d}`, key, h.values[index]),
		}}}
	}
	h.execute(seed)
	update := devRepeatedSplitDocumentUpdate(h)
	h.readAll()
	shards := h.checkTopology(h.catalog())

	// (1) all keys hot: the root splits.
	catalog := h.split(h.root)
	after := h.checkTopology(catalog)
	child := h.nonRetained(shards, after)
	h.checkWrites(catalog, update)
	shards = after

	// (2) only the non-retained child's keys hot: it splits.
	catalog = h.split(child)
	after = h.checkTopology(catalog)
	grandchild := h.nonRetained(shards, after)
	if grandchild.SplitOrigin.ParentGroup != child.Group {
		t.Fatalf("depth-one split parent=%x want %x", grandchild.SplitOrigin.ParentGroup.GroupID, child.Group.GroupID)
	}
	h.checkWrites(catalog, update)
	shards = after

	// (3) restart: the replica-control inventory is immutable input.
	control := h.replicaControl()
	h.restart()
	if !bytes.Equal(control, h.replicaControl()) {
		t.Fatal("restart rewrote replica-control.vibejson")
	}
	h.readAll()
	catalog = h.catalog()
	h.checkTopology(catalog)
	h.checkWrites(catalog, update)

	// (4) only the retained root's keys hot: the root splits again.
	catalog = h.split(h.byGroup(shards, h.root.Group))
	after = h.checkTopology(catalog)
	h.nonRetained(shards, after)
	h.checkWrites(catalog, update)
	shards = after

	// (5) only the depth-two child's keys hot: a split two levels below the
	// registered root, derived through two committed split origins.
	catalog = h.split(h.byGroup(shards, grandchild.Group))
	after = h.checkTopology(catalog)
	if great := h.nonRetained(shards, after); great.SplitOrigin.ParentGroup != grandchild.Group {
		t.Fatalf("depth-two split parent=%x want %x", great.SplitOrigin.ParentGroup.GroupID, grandchild.Group.GroupID)
	}
	h.checkWrites(catalog, update)
	t.Logf("repeated splits: shards=%d requests=%d bytes=%d", len(after), h.wire.requests, h.wire.bytes)
}

// devIndexedSplitSchema declares a local index, a unique global index, and a
// non-unique global index selected with --global-index.
const devIndexedSplitSchema = `CREATE TABLE dev_hot_indexed (id TEXT PRIMARY KEY, value INTEGER NOT NULL, email TEXT NOT NULL, team TEXT NOT NULL, kind TEXT NOT NULL);
CREATE INDEX by_kind ON dev_hot_indexed (kind);
CREATE UNIQUE INDEX by_email ON dev_hot_indexed (email);
CREATE INDEX by_team ON dev_hot_indexed (team);
`

// devIndexedSplitRows is the expected index state of every seeded row.
type devIndexedSplitRows struct {
	email, team []string
	present     []bool
}

func devIndexedSplitTeams() []string { return []string{"team-0", "team-1", "team-2"} }

// devIndexedSplitEntry reads one global-index entry from the shard the
// current catalog routes it to and returns its locator payload.
func devIndexedSplitEntry(h *devRepeatedSplitHarness, catalog *gateway.Snapshot, index, id, value string) (bool, []byte) {
	h.t.Helper()
	program, err := catalog.CompileGlobalIndex(h.table, index)
	if err != nil {
		h.t.Fatal(err)
	}
	var workspace gateway.GlobalIndexWorkspace
	route, err := program.RouteScalars([]distribution.Scalar{distribution.NewString(value)},
		[]distribution.Scalar{distribution.NewString(id)}, &workspace)
	if err != nil {
		h.t.Fatal(err)
	}
	metadata, _ := catalog.Indexes(h.table).Lookup(index)
	var relation gateway.ReplicatedTableProfile
	for _, profile := range catalog.ReplicatedTableProfiles() {
		if profile.Table == metadata.Relation {
			relation = profile
		}
	}
	shard := h.route(catalog, route.IndexTarget.Shard)
	if h.points == nil {
		client := durableRF3ExternalReplicatedClient(h.t, h.profile)
		h.t.Cleanup(func() { _ = client.Close() })
		if h.points, err = gateway.NewReplicatedExecutor(client, 8, 2*time.Second); err != nil {
			h.t.Fatal(err)
		}
	}
	ctx, err := serviceauthz.WithAuthority(h.ctx, serviceauthz.Authority{Node: h.profile.LocalIdentity().Node,
		Generation: shard.Command.ActivePolicyGeneration})
	if err != nil {
		h.t.Fatal(err)
	}
	result, err := h.points.ReadPoint(ctx, shard, gateway.ReplicatedPointRead{Relation: relation.Relation, Key: route.EntryKey,
		MinimumApplied: 1, MaxValueBytes: relation.MaxDocumentBytes, Linearizable: true})
	if err != nil || result.Applied == 0 {
		h.t.Fatalf("global index %s entry %q read: %v", index, value, err)
	}
	return result.Found, result.Value
}

// checkIndexes proves the unique index maps every live email to exactly its
// row and the non-unique index holds exactly the live (team, id) pairs.
func (h *devRepeatedSplitHarness) checkIndexes(catalog *gateway.Snapshot, rows devIndexedSplitRows) {
	h.t.Helper()
	for index, id := range h.keys {
		locator := []byte(strconv.Quote(id))
		locator = append(append([]byte{'['}, locator...), ']')
		found, value := devIndexedSplitEntry(h, catalog, "by_email", id, rows.email[index])
		if found != rows.present[index] || found && !bytes.Equal(value, locator) {
			h.t.Fatalf("by_email %q found=%t value=%s want present=%t row %q", rows.email[index], found, value, rows.present[index], id)
		}
		for _, team := range devIndexedSplitTeams() {
			want := rows.present[index] && team == rows.team[index]
			if found, value := devIndexedSplitEntry(h, catalog, "by_team", id, team); found != want || found && !bytes.Equal(value, locator) {
				h.t.Fatalf("by_team (%s, %s) found=%t value=%s want %t", team, id, found, value, want)
			}
		}
	}
	present := make([]int, 0, len(h.keys))
	for index := range h.keys {
		if rows.present[index] {
			present = append(present, index)
		}
	}
	h.read(present)
}

func devIndexedSplitInsert(h *devRepeatedSplitHarness, id string, value uint64, email, team string) serveStatement {
	return serveStatement{SQL: `INSERT INTO dev_hot_indexed (id, value, email, team, kind) VALUES (?, ?, ?, ?, ?)`, Params: []serveParam{
		{Kind: "string", Text: id}, {Kind: "number", Text: strconv.FormatUint(value, 10)},
		{Kind: "string", Text: email}, {Kind: "string", Text: team}, {Kind: "string", Text: "k"},
	}}
}

// checkIndexedMutations exercises uniqueness across children, an index-moving
// UPDATE, and a DELETE that frees its entry, restoring the seeded state.
func (h *devRepeatedSplitHarness) checkIndexedMutations(catalog *gateway.Snapshot, rows devIndexedSplitRows) {
	h.t.Helper()
	ranges := h.ranges(catalog)
	victim := 0
	owner := h.keysIn(catalog, h.descriptors(catalog)[0].Shard)
	if len(owner) != 0 {
		victim = owner[0]
	}
	var victimShard distribution.ShardID
	for shard, owned := range ranges {
		if owned.Contains(devHotKeyPoint(h.t, h.keys[victim])) {
			victimShard = shard
		}
	}
	// A duplicate email whose primary key another child owns is refused.
	duplicate := ""
	for candidate := 0; candidate < 4096 && duplicate == ""; candidate++ {
		id := fmt.Sprintf("dev-hot-dup-%04d", candidate)
		if len(ranges) == 1 || !ranges[victimShard].Contains(devHotKeyPoint(h.t, id)) {
			duplicate = id
		}
	}
	if duplicate == "" {
		h.t.Fatal("no duplicate primary key outside the victim's shard")
	}
	h.refuse([]serveStatement{devIndexedSplitInsert(h, duplicate, 1, rows.email[victim], "team-0")})
	// The refusal is atomic: the duplicate left no non-unique entry behind,
	// and the unique entry still names the original row (checkIndexes).
	if found, _ := devIndexedSplitEntry(h, catalog, "by_team", duplicate, "team-0"); found {
		h.t.Fatalf("refused duplicate %q left a by_team entry", duplicate)
	}
	// UPDATE moves the unique entry and the team pair.
	original, originalTeam := rows.email[victim], rows.team[victim]
	moved := "moved-" + original
	h.execute([]serveStatement{{SQL: `UPDATE dev_hot_indexed SET email = ?, team = ? WHERE id = ?`, Params: []serveParam{
		{Kind: "string", Text: moved}, {Kind: "string", Text: "team-2"}, {Kind: "string", Text: h.keys[victim]}}}})
	rows.email[victim], rows.team[victim] = moved, "team-2"
	h.checkIndexes(catalog, rows)
	if found, _ := devIndexedSplitEntry(h, catalog, "by_email", h.keys[victim], original); found {
		h.t.Fatalf("UPDATE left stale email entry %q", original)
	}
	h.execute([]serveStatement{{SQL: `UPDATE dev_hot_indexed SET email = ?, team = ? WHERE id = ?`, Params: []serveParam{
		{Kind: "string", Text: original}, {Kind: "string", Text: originalTeam}, {Kind: "string", Text: h.keys[victim]}}}})
	rows.email[victim], rows.team[victim] = original, originalTeam
	// DELETE frees the email; the same row then re-inserts cleanly.
	h.execute([]serveStatement{{SQL: `DELETE FROM dev_hot_indexed WHERE id = ?`, Params: []serveParam{{Kind: "string", Text: h.keys[victim]}}}})
	rows.present[victim] = false
	h.checkIndexes(catalog, rows)
	h.execute([]serveStatement{devIndexedSplitInsert(h, h.keys[victim], h.values[victim], original, originalTeam)})
	rows.present[victim] = true
	h.checkIndexes(catalog, rows)
}

// An indexed creation-time table splits, its non-retained child splits, and
// the supervisor restarts. Every stage proves the global relations follow
// their own key points into children while uniqueness stays global.
func TestGatewayDevIndexedTableRepeatedSplitAndRestart(t *testing.T) {
	if os.Getenv("VIBEDB_DEV_HOT_SPLIT_INDEXED") != "1" {
		t.Skip("set VIBEDB_DEV_HOT_SPLIT_INDEXED=1 for indexed-table split qualification")
	}
	schemaDirectory := t.TempDir()
	schemaPath := filepath.Join(schemaDirectory, "dev-hot-indexed.sql")
	if err := os.WriteFile(schemaPath, []byte(devIndexedSplitSchema), 0o600); err != nil {
		t.Fatal(err)
	}
	h := startDevRepeatedSplitHarness(t, "dev_hot_indexed",
		[]string{"--table-schema", schemaPath, "--global-index", "by_team"})
	h.keys = devHotStableSplitKeys(t, 16, devRepeatedSplitBins)
	h.values = make([]uint64, len(h.keys))
	rows := devIndexedSplitRows{email: make([]string, len(h.keys)), team: make([]string, len(h.keys)), present: make([]bool, len(h.keys))}
	seed := make([]serveStatement, len(h.keys))
	for index, key := range h.keys {
		h.values[index] = uint64(index + 1)
		rows.email[index], rows.team[index], rows.present[index] = key+"@example.com", devIndexedSplitTeams()[index%3], true
		seed[index] = devIndexedSplitInsert(h, key, h.values[index], rows.email[index], rows.team[index])
	}
	h.execute(seed)
	catalog := h.catalog()
	shards := h.checkTopology(catalog)
	h.checkIndexes(catalog, rows)
	h.checkIndexedMutations(catalog, rows)

	catalog = h.split(h.root)
	after := h.checkTopology(catalog)
	child := h.nonRetained(shards, after)
	h.checkIndexes(catalog, rows)
	h.checkIndexedMutations(catalog, rows)
	shards = after

	catalog = h.split(child)
	after = h.checkTopology(catalog)
	if grandchild := h.nonRetained(shards, after); grandchild.SplitOrigin.ParentGroup != child.Group {
		t.Fatalf("depth-one split parent=%x want %x", grandchild.SplitOrigin.ParentGroup.GroupID, child.Group.GroupID)
	}
	h.checkIndexes(catalog, rows)
	h.checkIndexedMutations(catalog, rows)

	h.restart()
	catalog = h.catalog()
	h.checkTopology(catalog)
	h.checkIndexes(catalog, rows)
	h.checkIndexedMutations(catalog, rows)
	t.Logf("indexed repeated splits: shards=%d requests=%d bytes=%d", len(after), h.wire.requests, h.wire.bytes)
}

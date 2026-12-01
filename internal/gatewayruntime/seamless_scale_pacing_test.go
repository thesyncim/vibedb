package gatewayruntime

// The seamless scale qualification's pacing evidence is pure logic over
// status responses, kept outside the Linux-only process test so it runs on
// every platform.

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
)

func seamlessScaleTerminalSuccess(response clustercontrol.Response) bool {
	return response.OK && response.OperationID != "" &&
		(response.State == "complete" || response.State == "completed" || response.State == "succeeded")
}

// seamlessScalePacingTracker accumulates the migration throttling that
// happened after its baseline, per node incarnation. Each node's counters are
// process-lifetime counters: an increase is new throttling; a decrease means
// the process restarted, and its whole new value happened since. A node that
// stops reporting contributes nothing more, so a retired node can never make
// the cycle's count drop. A node first seen after the baseline counts only
// from its first observation, except the cycle's own target, whose process
// this cycle started with zero counters.
type seamlessScalePacingTracker struct {
	target string
	prior  map[string][2]uint64
	calls  uint64
	bytes  uint64
}

func newSeamlessScalePacingTracker(baseline clustercontrol.Response, target string) *seamlessScalePacingTracker {
	tracker := &seamlessScalePacingTracker{target: target, prior: make(map[string][2]uint64, len(baseline.Nodes))}
	for _, node := range baseline.Nodes {
		tracker.prior[seamlessScalePacingKey(node)] = [2]uint64{node.ThrottledCalls, node.ThrottledBytes}
	}
	return tracker
}

func seamlessScalePacingKey(node clustercontrol.NodeStatus) string {
	return fmt.Sprintf("%s/%d", node.NodeID, node.Incarnation)
}

func (tracker *seamlessScalePacingTracker) Observe(response clustercontrol.Response) {
	for _, node := range response.Nodes {
		key := seamlessScalePacingKey(node)
		current := [2]uint64{node.ThrottledCalls, node.ThrottledBytes}
		prior, seen := tracker.prior[key]
		if !seen && node.NodeID != tracker.target {
			tracker.prior[key] = current
			continue
		}
		for field := range current {
			added := current[field]
			if current[field] >= prior[field] {
				added = current[field] - prior[field]
			}
			if field == 0 {
				tracker.calls += added
			} else {
				tracker.bytes += added
			}
		}
		tracker.prior[key] = current
	}
}

func (tracker *seamlessScalePacingTracker) Throttled() bool {
	return tracker.calls > 0 && tracker.bytes > 0
}

func (tracker *seamlessScalePacingTracker) String() string {
	return fmt.Sprintf("nodes=%d throttled_calls_since=%d throttled_bytes_since=%d", len(tracker.prior), tracker.calls, tracker.bytes)
}

func seamlessScalePacingObserved(response clustercontrol.Response, tracker *seamlessScalePacingTracker) bool {
	if !tracker.Throttled() || seamlessScaleTerminalSuccess(response) {
		return false
	}
	switch strings.ToLower(response.Phase) {
	case "moving", "copying":
		return true
	default:
		return false
	}
}

func TestSeamlessScalePacingObservedRequiresActiveCanonicalPhase(t *testing.T) {
	node := func(id string, calls, bytes uint64) clustercontrol.NodeStatus {
		return clustercontrol.NodeStatus{NodeID: id, Incarnation: 1, ThrottledCalls: calls, ThrottledBytes: bytes}
	}
	status := func(phase, state string, nodes ...clustercontrol.NodeStatus) clustercontrol.Response {
		return clustercontrol.Response{OK: true, OperationID: "operation", State: state, Phase: phase, Nodes: nodes}
	}
	// Totals carried over from earlier cycles prove nothing for this one.
	baseline := status("", "", node("a", 155, 600), node("b", 189, 700), node("retired", 155, 600))
	tracker := newSeamlessScalePacingTracker(baseline, "target")
	tracker.Observe(status("moving", "running", node("a", 155, 600), node("b", 189, 700), node("retired", 155, 600)))
	if seamlessScalePacingObserved(status("moving", "running"), tracker) {
		t.Fatal("unchanged carried-over totals proved this cycle's pacing")
	}
	// The previous cycle's retired node stops reporting: the cluster-wide sum
	// drops below the baseline, which is not throttling and must not hide any.
	tracker.Observe(status("moving", "running", node("a", 155, 600), node("b", 189, 700)))
	if tracker.Throttled() {
		t.Fatal("a retired node's disappearance was counted as throttling")
	}
	tracker.Observe(status("moving", "running", node("a", 155, 600), node("b", 208, 778)))
	if !seamlessScalePacingObserved(status("moving", "running"), tracker) {
		t.Fatalf("throttling after an aggregate drop was not observed: %s", tracker)
	}

	// A restart resets a node's counters; what it counts afterwards is new.
	tracker = newSeamlessScalePacingTracker(baseline, "target")
	tracker.Observe(status("moving", "running", node("a", 0, 0), node("b", 189, 700)))
	if tracker.Throttled() {
		t.Fatal("a counter reset by restart was counted as throttling")
	}
	tracker.Observe(status("moving", "running", node("a", 3, 40), node("b", 189, 700)))
	if !tracker.Throttled() {
		t.Fatalf("throttling after a restart was not observed: %s", tracker)
	}

	// The cycle's own target starts from zero in this cycle; another node
	// first seen after the baseline counts only from its first sighting.
	tracker = newSeamlessScalePacingTracker(baseline, "target")
	tracker.Observe(status("moving", "running", node("other", 50, 500)))
	if tracker.Throttled() {
		t.Fatal("an unrelated node first seen mid-cycle had its lifetime totals counted")
	}
	tracker.Observe(status("moving", "running", node("target", 8, 31265)))
	if !tracker.Throttled() {
		t.Fatal("the cycle's own target throttling was not observed")
	}

	// A throttled call without throttled bytes is not pacing evidence.
	tracker = newSeamlessScalePacingTracker(baseline, "target")
	tracker.Observe(status("moving", "running", node("a", 156, 600)))
	if tracker.Throttled() {
		t.Fatal("a throttled call without throttled bytes proved pacing")
	}

	// Only an active move phase of an unfinished operation proves pacing.
	tracker.Observe(status("moving", "running", node("a", 157, 640)))
	for name, response := range map[string]clustercontrol.Response{
		"completed":          status("moving", "complete"),
		"noncanonical phase": status("move", "running"),
	} {
		if seamlessScalePacingObserved(response, tracker) {
			t.Fatalf("%s response incorrectly proved active pacing", name)
		}
	}
	if !seamlessScalePacingObserved(status("copying", "running"), tracker) {
		t.Fatal("active copying response with new throttling was rejected")
	}
}

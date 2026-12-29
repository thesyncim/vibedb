//go:build !norepl

package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/clustercontrol"
)

func TestClusterStatusPrintsAdvisoriesAndEnrollments(t *testing.T) {
	response := clustercontrol.Response{Format: clustercontrol.Format, Op: clustercontrol.OpStatus, OK: true,
		RequestID: strings.Repeat("ab", 32), OperationID: strings.Repeat("cd", 32), State: "complete",
		CatalogGeneration: 2, DirectoryRevision: 3,
		Nodes: []clustercontrol.NodeStatus{{NodeID: strings.Repeat("04", 16), Incarnation: 1, Lifecycle: "active",
			Revision: 2, CatalogGeneration: 2, ThrottledCalls: 19, ThrottledBytes: 77824}},
		Advisories: []clustercontrol.Advisory{{Code: "unplaced_failure_domain", Replicas: 2,
			Detail: "completed with 2 replicas not movable to the requested target: failure-domain"}},
		Enrollments: []clustercontrol.EnrollmentStatus{{Group: strings.Repeat("01", 16), ReplicaOrdinal: 1,
			State: "moving", TargetNodeID: strings.Repeat("04", 16), MoveOperationID: strings.Repeat("ef", 32)}},
	}
	var out bytes.Buffer
	if err := writeClusterResponse(&out, response, false); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		" throttled_calls=19 throttled_bytes=77824\n",
		"advisory=unplaced_failure_domain replicas=2 detail=completed with 2 replicas not movable to the requested target: failure-domain\n",
		"enrollment group=" + strings.Repeat("01", 16) + " ordinal=1 state=moving target=" + strings.Repeat("04", 16) +
			" move_operation_id=" + strings.Repeat("ef", 32) + "\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("status output lacks %q:\n%s", want, out.String())
		}
	}
	out.Reset()
	if err := writeClusterResponse(&out, response, true); err != nil {
		t.Fatal(err)
	}
	decoded, err := clustercontrol.DecodeResponse(out.Bytes())
	if err != nil || len(decoded.Advisories) != 1 || decoded.Advisories[0].Replicas != 2 || len(decoded.Enrollments) != 1 ||
		len(decoded.Nodes) != 1 || decoded.Nodes[0].ThrottledCalls != 19 {
		t.Fatalf("json status round trip=%+v err=%v", decoded, err)
	}
}

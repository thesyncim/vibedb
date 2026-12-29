package splitcontroller

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	vibejson "github.com/thesyncim/vibejson"
	"go.etcd.io/raft/v3"
)

const (
	planObservationWireFormat             = 1
	planObservationFrameHeaderBytes       = 12
	MaxPlanObservationRequestBytes        = 256 << 10
	MaxPlanObservationResponseBytes       = 20 << 20
	MaxPlanObservationEndpoints           = 256
	AbsoluteMaxPlanObservationConcurrency = 256
)

var (
	planObservationRequestMagic  = [8]byte{'V', 'B', 'S', 'P', 'O', 'B', 'S', 0}
	planObservationResponseMagic = [8]byte{'V', 'B', 'S', 'P', 'C', 'U', 'T', 0}
)

func PlanObservationRequestDiscriminator() [8]byte { return planObservationRequestMagic }

type planObservationKind uint8

const (
	planObservationSource planObservationKind = iota + 1
	planObservationChild
)

type planObservationWireRequest struct {
	Format       uint8                  `json:"format"`
	Kind         planObservationKind    `json:"kind"`
	TargetMember uint64                 `json:"target_member"`
	Request      PlanObservationRequest `json:"request"`
}

type planObservationWireResponse struct {
	Format        uint8                             `json:"format"`
	Kind          planObservationKind               `json:"kind"`
	RequestDigest [32]byte                          `json:"request_digest"`
	State         []byte                            `json:"state,omitempty"`
	Serving       planObservationWireServingState   `json:"serving,omitempty"`
	CaptureHead   uint64                            `json:"capture_head,omitempty"`
	Artifacts     []byte                            `json:"artifacts,omitempty"`
	Tail          []byte                            `json:"tail,omitempty"`
	Certificate   []byte                            `json:"certificate,omitempty"`
	Prune         []byte                            `json:"prune,omitempty"`
	Release       uint8                             `json:"release,omitempty"`
	Stage         []byte                            `json:"stage,omitempty"`
	Runtime       *planObservationWireChild         `json:"runtime,omitempty"`
	Ready         []planObservationWireServingState `json:"ready,omitempty"`
}

// The WAL identity does not exist during the activated phase. A pointer
// expresses that absence without asking the strict SQL identity codec to
// encode an invalid all-zero binding. Apply uses the same lossless cold
// projection as the admitted plan; reconciliation validates its exact value.
type planObservationWireChild struct {
	Child           uint8
	Phase           ChildPhase
	ApplyIdentity   persistedApplyIdentity
	ApplyProfile    clusterdriver.ReplicatedApplyCapacityProfile
	WALBinding      *clusterdriver.ReplicatedShardStoreBinding `json:",omitempty"`
	RuntimeIdentity raftmember.RuntimeIdentity
}

func (runtime *ChildObservation) wire() *planObservationWireChild {
	if runtime == nil {
		return nil
	}
	result := &planObservationWireChild{Child: runtime.Child, Phase: runtime.Phase,
		ApplyIdentity: persistApplyIdentity(runtime.ApplyIdentity), ApplyProfile: runtime.ApplyProfile,
		RuntimeIdentity: runtime.RuntimeIdentity}
	if runtime.WALBinding != (clusterdriver.ReplicatedShardStoreBinding{}) {
		binding := runtime.WALBinding
		result.WALBinding = &binding
	}
	return result
}

type planObservationWireServingState struct {
	Identity raftmember.RuntimeIdentity       `json:"identity"`
	Command  raftservice.CommandFence         `json:"command"`
	Status   planObservationWireRuntimeStatus `json:"status"`
}

type planObservationWireRuntimeStatus struct {
	MemberID          uint64 `json:"member_id"`
	LeaderID          uint64 `json:"leader_id"`
	Term              uint64 `json:"term"`
	Commit            uint64 `json:"commit"`
	Applied           uint64 `json:"applied"`
	CheckpointApplied uint64 `json:"checkpoint_applied"`
	LeadTransferee    uint64 `json:"lead_transferee"`
	RaftState         uint8  `json:"raft_state"`
}

func appendOptional[T any](value *T, encode func([]byte, *T) ([]byte, error)) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	return encode(nil, value)
}

func appendOptionalArtifacts(value *rangesplit.ChildArtifactSet) ([]byte, error) {
	return appendOptional(value, func(dst []byte, v *rangesplit.ChildArtifactSet) ([]byte, error) {
		return rangesplit.AppendChildArtifactSet(dst, *v)
	})
}
func appendOptionalTail(value *rangesplit.TailCursor) ([]byte, error) {
	return appendOptional(value, func(dst []byte, v *rangesplit.TailCursor) ([]byte, error) {
		return rangesplit.AppendTailCursor(dst, *v)
	})
}
func appendOptionalCertificate(value *rangesplit.CutoverCertificate) ([]byte, error) {
	return appendOptional(value, rangesplit.AppendCutoverCertificate)
}
func appendOptionalPrune(value *rangesplit.RetainedPruneCursor) ([]byte, error) {
	return appendOptional(value, rangesplit.AppendRetainedPruneCursor)
}
func appendOptionalStage(value *rangesplit.ChildStageCursor) ([]byte, error) {
	return appendOptional(value, rangesplit.AppendChildStageCursor)
}

func openOptional[T any](raw []byte, decode func([]byte) (T, error)) (*T, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	value, err := decode(raw)
	if err != nil {
		return nil, err
	}
	return &value, nil
}

type observedSourceFields struct {
	state       replicatedstate.State
	serving     raftservice.ServingState
	release     SourceRelease
	artifacts   *rangesplit.ChildArtifactSet
	tail        *rangesplit.TailCursor
	certificate *rangesplit.CutoverCertificate
	prune       *rangesplit.RetainedPruneCursor
}

func openObservedSourceFields(
	stateRaw []byte,
	servingWire planObservationWireServingState,
	releaseBits uint8,
	artifactsRaw, tailRaw, certRaw, pruneRaw []byte,
) (observedSourceFields, error) {
	var out observedSourceFields
	var err error
	if out.state, err = replicatedstate.OpenState(stateRaw); err != nil {
		return out, err
	}
	if out.serving, err = openWireServingState(servingWire); err != nil {
		return out, err
	}
	if out.release, err = openSourceRelease(releaseBits); err != nil {
		return out, err
	}
	if out.artifacts, err = openOptional(artifactsRaw, rangesplit.OpenChildArtifactSet); err != nil {
		return out, err
	}
	if out.tail, err = openOptional(tailRaw, rangesplit.OpenTailCursor); err != nil {
		return out, err
	}
	if len(certRaw) != 0 {
		if out.certificate, err = rangesplit.OpenCutoverCertificate(certRaw); err != nil {
			return out, err
		}
	}
	if len(pruneRaw) != 0 {
		if out.prune, err = rangesplit.OpenRetainedPruneCursor(pruneRaw); err != nil {
			return out, err
		}
	}
	return out, nil
}

func openSourcePlanObservation(response planObservationWireResponse) (SourcePlanObservation, error) {
	f, err := openObservedSourceFields(
		response.State, response.Serving, response.Release,
		response.Artifacts, response.Tail, response.Certificate, response.Prune,
	)
	if err != nil {
		return SourcePlanObservation{}, err
	}
	return SourcePlanObservation{
		RequestDigest: response.RequestDigest, State: f.state,
		Status: f.serving.Status, Serving: f.serving,
		CaptureHead: response.CaptureHead, Release: f.release,
		Artifacts: f.artifacts, Tail: f.tail, Certificate: f.certificate, Prune: f.prune,
	}, nil
}

func openChildPlanObservation(response planObservationWireResponse) (ChildPlanObservation, error) {
	result := ChildPlanObservation{RequestDigest: response.RequestDigest}
	if runtime := response.Runtime; runtime != nil {
		result.Runtime = &ChildObservation{Child: runtime.Child, Phase: runtime.Phase,
			ApplyIdentity: openPersistedApplyIdentity(runtime.ApplyIdentity), ApplyProfile: runtime.ApplyProfile,
			RuntimeIdentity: runtime.RuntimeIdentity}
		if runtime.WALBinding != nil {
			result.Runtime.WALBinding = *runtime.WALBinding
		}
	}
	if result.Runtime == nil && len(response.Ready) != 0 {
		return ChildPlanObservation{}, ErrPlanObservation
	}
	if result.Runtime != nil {
		result.Runtime.ReadyReplicas = make([]raftservice.ServingState, len(response.Ready))
		for index := range response.Ready {
			serving, err := openWireServingState(response.Ready[index])
			if err != nil {
				return ChildPlanObservation{}, err
			}
			result.Runtime.ReadyReplicas[index] = serving
		}
	}
	if len(response.Stage) != 0 {
		stage, err := rangesplit.OpenChildStageCursor(response.Stage)
		if err != nil {
			return ChildPlanObservation{}, err
		}
		result.Stage = stage
	}
	return result, nil
}

func appendWireServingState(serving raftservice.ServingState) planObservationWireServingState {
	status := serving.Status
	return planObservationWireServingState{
		Identity: serving.Identity, Command: serving.Command,
		Status: planObservationWireRuntimeStatus{
			MemberID: status.MemberID, LeaderID: status.LeaderID, Term: status.Term,
			Commit: status.Commit, Applied: status.Applied,
			CheckpointApplied: status.CheckpointApplied,
			LeadTransferee:    status.LeadTransferee, RaftState: uint8(status.RaftState),
		},
	}
}

func openWireServingState(wire planObservationWireServingState) (raftservice.ServingState, error) {
	if wire.Status.RaftState > uint8(raft.StatePreCandidate) {
		return raftservice.ServingState{}, ErrPlanObservation
	}
	return raftservice.ServingState{
		Identity: wire.Identity, Command: wire.Command,
		Status: raftmember.RuntimeStatus{
			MemberID: wire.Status.MemberID, LeaderID: wire.Status.LeaderID,
			Term: wire.Status.Term, Commit: wire.Status.Commit, Applied: wire.Status.Applied,
			CheckpointApplied: wire.Status.CheckpointApplied,
			LeadTransferee:    wire.Status.LeadTransferee,
			RaftState:         raft.StateType(wire.Status.RaftState),
		},
	}, nil
}

func writePlanObservationRequest(writer io.Writer, request planObservationWireRequest) error {
	if !validWirePlanObservationRequest(request) {
		return ErrPlanObservation
	}
	return writePlanObservationFrame(writer, planObservationRequestMagic, &request, MaxPlanObservationRequestBytes)
}

func readPlanObservationRequest(reader io.Reader) (planObservationWireRequest, error) {
	var request planObservationWireRequest
	if err := readPlanObservationFrame(reader, planObservationRequestMagic,
		MaxPlanObservationRequestBytes, &request); err != nil || !validWirePlanObservationRequest(request) {
		return planObservationWireRequest{}, errors.Join(ErrPlanObservation, err)
	}
	return request, nil
}

func writePlanObservationResponse(writer io.Writer, response planObservationWireResponse, maximum int) error {
	if !validWirePlanObservationResponse(response) {
		return ErrPlanObservation
	}
	return writePlanObservationFrame(writer, planObservationResponseMagic, &response, maximum)
}

func readPlanObservationResponse(reader io.Reader, maximum int) (planObservationWireResponse, error) {
	var response planObservationWireResponse
	if err := readPlanObservationFrame(reader, planObservationResponseMagic, maximum, &response); err != nil ||
		!validWirePlanObservationResponse(response) {
		return planObservationWireResponse{}, errors.Join(ErrPlanObservation, err)
	}
	return response, nil
}

func validWirePlanObservationRequest(request planObservationWireRequest) bool {
	return request.Format == planObservationWireFormat &&
		(request.Kind == planObservationSource || request.Kind == planObservationChild) &&
		request.TargetMember != 0 && validNetworkPlanObservationRequest(request.Request)
}

func validWirePlanObservationResponse(response planObservationWireResponse) bool {
	if response.Format != planObservationWireFormat ||
		(response.Kind != planObservationSource && response.Kind != planObservationChild) ||
		response.RequestDigest == ([32]byte{}) {
		return false
	}
	if response.Kind == planObservationSource {
		return len(response.State) != 0 && len(response.Stage) == 0 && response.Runtime == nil
	}
	return len(response.State) == 0 && response.Serving == (planObservationWireServingState{}) &&
		response.CaptureHead == 0 && len(response.Artifacts) == 0 && len(response.Tail) == 0 &&
		len(response.Certificate) == 0 && len(response.Prune) == 0
}

func writePlanObservationFrame[T any](writer io.Writer, magic [8]byte, value *T, maximum int) error {
	payload, err := appendCanonicalVibeJSON(nil, value)
	if err != nil || len(payload) == 0 || len(payload) > maximum || uint64(len(payload)) > math.MaxUint32 {
		return fmt.Errorf("%w: observation frame bytes=%d maximum=%d", errors.Join(ErrPlanObservation, err), len(payload), maximum)
	}
	var header [planObservationFrameHeaderBytes]byte
	copy(header[:8], magic[:])
	binary.BigEndian.PutUint32(header[8:], uint32(len(payload)))
	if err = writePlanObservationFull(writer, header[:]); err != nil {
		return err
	}
	return writePlanObservationFull(writer, payload)
}

func readPlanObservationFrame[T any](reader io.Reader, magic [8]byte, maximum int, value *T) error {
	if reader == nil || maximum <= 0 || maximum > MaxPlanObservationResponseBytes {
		return ErrPlanObservation
	}
	var header [planObservationFrameHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return err
	}
	length := int(binary.BigEndian.Uint32(header[8:]))
	if !bytes.Equal(header[:8], magic[:]) || length <= 0 || length > maximum {
		return ErrPlanObservation
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return err
	}
	if err := vibejson.Unmarshal(payload, value); err != nil {
		return err
	}
	canonical, err := appendCanonicalVibeJSON(nil, value)
	if err != nil || !bytes.Equal(canonical, payload) {
		return errors.Join(ErrPlanObservation, err)
	}
	return nil
}

func appendCanonicalVibeJSON[T any](dst []byte, value *T) ([]byte, error) {
	raw, err := vibejson.Marshal(value)
	if err != nil {
		return dst, err
	}
	return vibejson.AppendCanonicalize(dst, raw)
}

func writePlanObservationFull(writer io.Writer, raw []byte) error {
	return writeAll(writer, raw)
}

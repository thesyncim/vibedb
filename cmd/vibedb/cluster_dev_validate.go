//go:build !norepl

package main

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

func decodeCanonicalDev[T any](raw []byte) (T, error) {
	var v T
	if err := vibejson.Unmarshal(raw, &v); err != nil {
		return v, errors.Join(errDevCluster, err)
	}
	canon, err := vibejson.Marshal(&v)
	if err != nil || !bytes.Equal(canon, raw) {
		return v, errors.Join(errDevCluster, err)
	}
	return v, nil
}

func validDevManifest(m devClusterManifest, root string) bool {
	validAddress := physicalAddressValidator(root)
	if m.Format != devClusterFormat || (m.Nodes != devClusterRF1 && m.Nodes != devClusterRF3) ||
		(m.NodeLog && m.Nodes != devClusterRF3) || len(m.Members) != int(m.Nodes) ||
		len(m.LedgerMembers) != int(m.Nodes) || len(m.DataMembers) != int(m.Nodes) ||
		!validAddress(m.ClientEndpoint) || !validAddress(m.GatewayControl) || m.ClientEndpoint == m.GatewayControl {
		return false
	}
	if _, err := decodeDev16(m.GatewayNode); err != nil {
		return false
	}
	if _, err := decodeDev16(m.ClientNode); err != nil || m.ClientNode == m.GatewayNode {
		return false
	}
	if m.ReadAuthority != nil && (m.Nodes != devClusterRF3 || !validDevReadAuthority(*m.ReadAuthority)) {
		return false
	}
	paths := []string{m.CatalogPath, m.GatewayCertificate, m.GatewayKey, m.ClientCertificate, m.ClientKey, m.Roots, m.AuthorizationPolicy, m.HotShardCapacity, m.ReplicaControl, m.DurableAckKey}
	physical := m.PhysicalNodes != 0 || len(m.NodeManifests) != 0
	if physical {
		if m.Nodes != devClusterRF3 || m.Replicas != devClusterRF3 || !m.NodeLog ||
			(m.PhysicalNodes != devClusterPhysicalNodes3 && m.PhysicalNodes != devClusterPhysicalNodes6) ||
			len(m.NodeManifests) != int(m.PhysicalNodes) {
			return false
		}
	}
	// The gateway-control socket is a different service from a physical
	// node's shard-control socket. Address ownership therefore allows repeated
	// role entries only when they resolve to the same physical node.
	const (
		ownerClient         uint32 = 0
		ownerGatewayControl uint32 = 1
		ownerNodeBase       uint32 = 2
	)
	var addressOwners bytemap.Table[uint32]
	addressOwners.PutString(m.ClientEndpoint, ownerClient)
	addressOwners.PutString(m.GatewayControl, ownerGatewayControl)
	var nodes bytemap.Set
	nodes.AddString(m.GatewayNode)
	nodes.AddString(m.ClientNode)
	var stores bytemap.Set
	stores.Reserve(len(m.Members) + len(m.LedgerMembers) + len(m.DataMembers))
	var physicalByNode bytemap.Table[uint32]
	physicalByNode.Reserve(len(m.NodeManifests))
	var physicalListenersIdx bytemap.Table[uint32]
	physicalListeners := make([]devPrepareListeners, 0, len(m.NodeManifests))
	var seenPhysicalNodes bytemap.Set
	var gatewayByNode bytemap.Set
	var nonPhysicalOwners bytemap.Table[uint32]
	nextOwner := ownerNodeBase + uint32(len(m.NodeManifests))
	if physical {
		for index, node := range m.NodeManifests {
			if _, err := decodeDev16(node.Node); err != nil || node.Node == m.ClientNode {
				return false
			}
			if physicalByNode.HasString(node.Node) {
				return false
			}
			physicalByNode.PutString(node.Node, uint32(index))
			if _, err := decodeDev16(node.GatewayNode); err != nil || node.GatewayNode == node.Node || node.GatewayNode == m.ClientNode {
				return false
			}
			if !gatewayByNode.AddString(node.GatewayNode) {
				return false
			}
			if node.GatewayNode == m.GatewayNode && index != 0 {
				return false
			}
			paths = append(paths, []string{node.Certificate, node.Key, node.ServeManifest, node.CatalogSessionJournal, node.DirectIssuerJournal, node.FallbackJournal, node.ExecutionPinJournal}...)
			// The cluster-level gateway credential names the designated
			// controller's frontend credential; the other frontend credentials
			// remain node-local. Node manifests are shared by the role groups
			// hosted on one physical process and are already included above.
			if index == 0 && (node.GatewayCertificate != m.GatewayCertificate || node.GatewayKey != m.GatewayKey || node.FrontendListen != m.ClientEndpoint) {
				return false
			}
			if index != 0 {
				paths = append(paths, node.GatewayCertificate)
				paths = append(paths, node.GatewayKey)
			}
			if !validAddress(node.GatewayControl) || !validAddress(node.FrontendListen) {
				return false
			}
			if node.ServeManifest != filepath.Join(root, fmt.Sprintf("node-%d", index+1), "serve-rf3.vibejson") ||
				len(node.Groups) == 0 || len(node.Groups) > devPhysicalMaxGroups {
				return false
			}
			if node.CatalogSessionJournal != filepath.Join(filepath.Dir(node.ServeManifest), "gateway", "catalog-session") ||
				node.DirectIssuerJournal != node.CatalogSessionJournal+".pg-writes.direct" ||
				node.FallbackJournal != node.CatalogSessionJournal+".pg-writes" ||
				node.ExecutionPinJournal != node.CatalogSessionJournal+".durable-pins" {
				return false
			}
			if node.GatewayNode == m.GatewayNode && node.GatewayControl != m.GatewayControl {
				return false
			}
			nodeOwner := ownerNodeBase + uint32(index)
			for _, address := range []string{node.GatewayControl, node.FrontendListen} {
				if owner, exists := addressOwners.GetString(address); exists && owner != ownerClient && owner != ownerGatewayControl {
					return false
				}
				if address == m.ClientEndpoint && index != 0 || address == m.GatewayControl && node.GatewayNode != m.GatewayNode {
					return false
				}
				addressOwners.PutString(address, nodeOwner)
			}
			for ordinal, groupRoot := range node.Groups {
				if groupRoot != filepath.Join(filepath.Dir(node.ServeManifest), fmt.Sprintf("group-%d", ordinal)) {
					return false
				}
				paths = append(paths, groupRoot)
			}
		}
		firstPhysicalIdx, _ := physicalByNode.GetString(m.NodeManifests[0].Node)
		if physicalByNode.Len() != int(m.PhysicalNodes) || firstPhysicalIdx != 0 || m.NodeManifests[0].GatewayNode != m.GatewayNode {
			return false
		}
	}
	var roleNodes bytemap.Set
	var localAddresses bytemap.Set
	for roleIndex, members := range [][]devClusterMember{m.Members, m.LedgerMembers, m.DataMembers} {
		roleNodes.Reset()
		for index, member := range members {
			if !physical {
				paths = append(paths, member.ServeManifest)
			}
			if member.Member != uint64(index+1) {
				return false
			}
			if _, err := decodeDev16(member.Node); err != nil {
				return false
			}
			if _, err := decodeDev16(member.Store); err != nil {
				return false
			}
			if !roleNodes.AddString(member.Node) {
				return false
			}
			var memberOwner uint32
			if physical {
				physicalIndexU, found := physicalByNode.GetString(member.Node)
				physicalIndex := int(physicalIndexU)
				if !found || member.PhysicalNode != member.Node || member.ServeManifest != m.NodeManifests[physicalIndex].ServeManifest {
					return false
				}
				memberOwner = ownerNodeBase + physicalIndexU
				seenPhysicalNodes.AddString(member.Node)
				placement := devPhysicalPlacement(int(m.PhysicalNodes), roleIndex)
				if index >= len(placement) || placement[index] != physicalIndex {
					return false
				}
				if member.GroupRoot == "" || filepath.Dir(member.GroupRoot) != filepath.Dir(member.ServeManifest) {
					return false
				}
				if !containsString(m.NodeManifests[physicalIndex].Groups, member.GroupRoot) {
					return false
				}
				listeners := devPrepareListeners{Peer: member.Peer, Native: member.Native, Snapshot: member.Snapshot, Control: member.Control}
				if priorIdx, exists := physicalListenersIdx.GetString(member.Node); exists {
					if physicalListeners[priorIdx] != listeners {
						return false
					}
				} else {
					physicalListenersIdx.PutString(member.Node, uint32(len(physicalListeners)))
					physicalListeners = append(physicalListeners, listeners)
				}
				localAddresses.Reset()
				localAddresses.AddString(m.NodeManifests[physicalIndex].FrontendListen)
				localAddresses.AddString(m.NodeManifests[physicalIndex].GatewayControl)
				for _, address := range []string{member.Peer, member.Native, member.Snapshot, member.Control} {
					if !localAddresses.AddString(address) {
						return false
					}
				}
			} else {
				if member.PhysicalNode != "" || member.GroupRoot != "" {
					return false
				}
				var ok bool
				if memberOwner, ok = nonPhysicalOwners.GetString(member.Node); !ok {
					memberOwner = nextOwner
					nextOwner++
					nonPhysicalOwners.PutString(member.Node, memberOwner)
				}
			}
			if !stores.AddString(member.Store) {
				return false
			}
			for _, address := range [...]string{member.Peer, member.Native, member.Snapshot, member.Control} {
				if !validAddress(address) {
					return false
				}
				if owner, duplicate := addressOwners.GetString(address); duplicate {
					if !physical || owner != memberOwner {
						return false
					}
				}
				addressOwners.PutString(address, memberOwner)
			}
		}
	}
	if physical {
		if seenPhysicalNodes.Len() != len(m.NodeManifests) {
			return false
		}
		for index, node := range m.NodeManifests {
			if physicalByNode.HasString(node.GatewayNode) || node.GatewayNode == m.ClientNode || node.GatewayNode == m.GatewayNode && index != 0 {
				return false
			}
		}
	} else {
		for _, members := range [][]devClusterMember{m.Members, m.LedgerMembers, m.DataMembers} {
			for _, member := range members {
				if !nodes.AddString(member.Node) {
					return false
				}
			}
		}
	}
	var seenPaths bytemap.Set
	seenPaths.Reserve(len(paths))
	for _, p := range paths {
		if !filepath.IsAbs(p) || p != filepath.Clean(p) || !strings.HasPrefix(p, root+string(filepath.Separator)) {
			return false
		}
		if !seenPaths.AddString(p) {
			return false
		}
	}
	return true
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func validDevLoopbackAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host != "127.0.0.1" {
		return false
	}
	value, err := strconv.Atoi(port)
	return err == nil && value > 0 && value <= 65535 && strconv.Itoa(value) == port
}

func devIDString(raw []byte) string {
	const digits = "0123456789abcdef"
	result := make([]byte, len(raw)*2)
	for index, value := range raw {
		result[index*2], result[index*2+1] = digits[value>>4], digits[value&15]
	}
	return string(result)
}

func decodeDev16(value string) ([16]byte, error) {
	var out [16]byte
	if len(value) != 32 {
		return out, errDevCluster
	}
	_, err := hex.Decode(out[:], []byte(value))
	if err == nil && (out == ([16]byte{}) || hex.EncodeToString(out[:]) != value) {
		err = errDevCluster
	}
	return out, err
}
func runDevCommand(binary string, args ...string) error {
	command := exec.Command(binary, args...)
	diagnostic := &devDiagnostics{maximum: devChildDiagnosticBytes}
	command.Stdout = diagnostic
	command.Stderr = diagnostic
	if err := command.Run(); err != nil {
		return errors.Join(err, errors.New(diagnostic.String()))
	}
	return nil
}
func readDevFile(path string, limit int) ([]byte, error) {
	data, err := dbimage.ReadFile(path, limit)
	if errors.Is(err, dbimage.ErrInvalidFile) {
		return nil, errors.Join(errDevCluster, err)
	}
	return data, err
}
func syncDevDir(path string) error { return dbimage.SyncDir(path) }

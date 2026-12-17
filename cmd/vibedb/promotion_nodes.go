package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibejson"
)

// A supervisor pipe has two jobs. A byte permits the child to check the
// durable activation gate, and EOF shuts it down if the parent exits.
type promotionNodes struct {
	children []*devChild
	gates    []*os.File
	exits    chan devChildExit
}

func (n *promotionNodes) start(ctx context.Context, root, shard string) error {
	if n.exits != nil {
		return n.check()
	}
	raw, e := readDevFile(filepath.Join(root, "cluster.vibejson"), 4<<20)
	if e != nil {
		return e
	}
	var cluster devClusterManifest
	if e = vibejson.Unmarshal(raw, &cluster); e != nil {
		return e
	}
	if len(cluster.NodeManifests) != 3 {
		return errors.New("expected three physical nodes")
	}
	n.exits = make(chan devChildExit, 3)
	for _, node := range cluster.NodeManifests {
		r, w, err := os.Pipe()
		if err != nil {
			return err
		}
		child, err := startDevChildInput(shard, []string{"serve-node", "-manifest", node.ServeManifest, "-await-promotion"}, "vibedb-shard promotion preflight complete", r)
		r.Close()
		if err != nil {
			w.Close()
			return err
		}
		n.gates = append(n.gates, w)
		n.children = append(n.children, child)
		watchDevChildExit(n.exits, node.ServeManifest, child)
	}
	for _, child := range n.children {
		if err := waitDevReadyOrExit(ctx, child, n.exits); err != nil {
			return err
		}
	}
	return n.check()
}
func (n *promotionNodes) check() error {
	select {
	case exit := <-n.exits:
		return errors.Join(errors.New("promotion child exited"), exit.err)
	default:
		return nil
	}
}
func (n *promotionNodes) activate() error {
	if len(n.gates) != 3 {
		return errors.New("promotion children unavailable")
	}
	for _, gate := range n.gates {
		if _, e := gate.Write([]byte{1}); e != nil {
			return e
		}
	}
	return nil
}
func (n *promotionNodes) close() {
	for _, gate := range n.gates {
		gate.Close()
	}
	stopDevChildren(n.children)
}

package gateway

import (
	"bytes"
	"strings"

	"github.com/thesyncim/vibedb/internal/orderedkey"
)

// An intrusive AVL directory over intents and committed versions. The key
// shares its bytes with keyIdx. One-based links address the same slots as
// keyStates and never hold a pointer into its growing backing array.
// All directory operations run under the group's exclusive lock.
type historyNode struct {
	key   string
	child [2]uint32
}

func (ks *replicatedMVCCKeyState) historyOrder(dst []byte) []byte {
	_, pk, _ := strings.Cut(ks.history.key, "\x00")
	if len(pk) > 0 && pk[0] == 0 {
		return append(dst, pk[1:]...)
	}
	if ks.scalarKind != replicatedKeyKindString {
		if b, ok := orderedkey.AppendNumberString(dst, pk, orderedkey.Ascending); ok {
			return b
		}
	}
	b, _ := orderedkey.AppendStringString(dst, pk, orderedkey.Ascending)
	return b
}

func (g *replicatedParticipantGroup) height(id uint32) uint8 {
	if id == 0 {
		return 0
	}
	return g.keyStates[id-1].historyHeight
}

func (g *replicatedParticipantGroup) fixHeight(id uint32) {
	n := &g.keyStates[id-1].history
	g.keyStates[id-1].historyHeight = 1 + max(g.height(n.child[0]), g.height(n.child[1]))
}

func (g *replicatedParticipantGroup) rotateHistory(id uint32, side int) uint32 {
	n := &g.keyStates[id-1].history
	root := n.child[side]
	top := &g.keyStates[root-1].history
	n.child[side] = top.child[1-side]
	top.child[1-side] = id
	g.fixHeight(id)
	g.fixHeight(root)
	return root
}

func (g *replicatedParticipantGroup) balanceHistory(id uint32) uint32 {
	n := &g.keyStates[id-1].history
	for side := 0; side < 2; side++ {
		child := n.child[side]
		if g.height(child) > g.height(n.child[1-side])+1 {
			c := &g.keyStates[child-1].history
			if g.height(c.child[1-side]) > g.height(c.child[side]) {
				n.child[side] = g.rotateHistory(child, 1-side)
			}
			return g.rotateHistory(id, side)
		}
	}
	g.fixHeight(id)
	return id
}

func (g *replicatedParticipantGroup) takeHistoryMin(id uint32) (uint32, uint32) {
	n := &g.keyStates[id-1].history
	if n.child[0] == 0 {
		return n.child[1], id
	}
	var first uint32
	n.child[0], first = g.takeHistoryMin(n.child[0])
	return g.balanceHistory(id), first
}

// A node is inserted when it has height zero and removed otherwise.
// Raw bytes break ties between equivalent numeric spellings.
func (g *replicatedParticipantGroup) toggleHistory(root, id uint32, table string, order []byte) uint32 {
	ks := &g.keyStates[id-1]
	if root == 0 {
		ks.historyHeight = 1
		return id
	}
	if root == id {
		left, right := ks.history.child[0], ks.history.child[1]
		ks.history.child = [2]uint32{}
		ks.historyHeight = 0
		if right == 0 {
			return left
		}
		var successor uint32
		right, successor = g.takeHistoryMin(right)
		g.keyStates[successor-1].history.child = [2]uint32{left, right}
		return g.balanceHistory(successor)
	}
	other := &g.keyStates[root-1]
	name, _, _ := strings.Cut(other.history.key, "\x00")
	cmp := strings.Compare(table, name)
	if cmp == 0 {
		b := other.historyOrder(g.pageOrder[:0])
		if cap(b) <= 1024 {
			g.pageOrder = b[:0]
		}
		cmp = bytes.Compare(order, b)
		if cmp == 0 {
			cmp = strings.Compare(ks.history.key, other.history.key)
		}
	}
	side := 0
	if cmp > 0 {
		side = 1
	}
	other.history.child[side] = g.toggleHistory(other.history.child[side], id, table, order)
	return g.balanceHistory(root)
}

func (g *replicatedParticipantGroup) indexHistory(ks *replicatedMVCCKeyState, present bool) {
	if (ks.historyHeight != 0) == present {
		return
	}
	table, _, ok := strings.Cut(ks.history.key, "\x00")
	if !ok || table == "" {
		return
	}
	order := ks.historyOrder(g.historyScratch[:0])
	if cap(order) <= 1024 {
		g.historyScratch = order[:0]
	}
	g.historyRoot = g.toggleHistory(g.historyRoot, g.keyIdx[ks.history.key]+1, table, order)
}

func (g *replicatedParticipantGroup) setScalarKind(ks *replicatedMVCCKeyState, kind replicatedKeyKind) {
	if kind == ks.scalarKind {
		return
	}
	indexed := ks.historyHeight != 0
	if indexed {
		g.indexHistory(ks, false)
	}
	ks.scalarKind = kind
	if indexed {
		g.indexHistory(ks, true)
	}
}

func (g *replicatedParticipantGroup) remapHistory(states []replicatedMVCCKeyState, index map[string]uint32) {
	remap := func(link uint32) uint32 {
		if link == 0 {
			return 0
		}
		return index[g.keyStates[link-1].history.key] + 1
	}
	g.historyRoot = remap(g.historyRoot)
	for i := range states {
		n := &states[i].history
		n.child[0] = remap(n.child[0])
		n.child[1] = remap(n.child[1])
	}
}

// The AVL height for at most 2^32-1 keys is below 48. Seek directly
// to the first qualifying tuple and walk successors until the page fills.
type historyCursor struct {
	path [48]uint32
	n    int
}

func (g *replicatedParticipantGroup) seekHistory(prefix string, after []byte) historyCursor {
	var c historyCursor
	for id := g.historyRoot; id != 0; {
		ks := &g.keyStates[id-1]
		key := ks.history.key
		if key < prefix {
			id = ks.history.child[1]
			continue
		}
		if strings.HasPrefix(key, prefix) {
			if len(after) > 0 {
				b := ks.historyOrder(g.historyScratch[:0])
				if cap(b) <= 1024 {
					g.historyScratch = b[:0]
				}
				if bytes.Compare(b, after) <= 0 {
					id = ks.history.child[1]
					continue
				}
			}
			c.path[c.n] = id
			c.n++
		}
		id = ks.history.child[0]
	}
	return c
}

func (c *historyCursor) next(g *replicatedParticipantGroup, prefix string) *replicatedMVCCKeyState {
	if c.n == 0 {
		return nil
	}
	c.n--
	ks := &g.keyStates[c.path[c.n]-1]
	if !strings.HasPrefix(ks.history.key, prefix) {
		c.n = 0
		return nil
	}
	for child := ks.history.child[1]; child != 0; child = g.keyStates[child-1].history.child[0] {
		c.path[c.n] = child
		c.n++
	}
	return ks
}

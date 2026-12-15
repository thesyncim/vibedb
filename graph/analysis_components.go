package graph

import (
	"context"
	"slices"
)

// WeaklyConnectedComponentsInto unions matching outgoing edges. Components
// and their members are ordered by smallest ordinal as in Analyzer.
func (d *DistributedTraversal) WeaklyConnectedComponentsInto(ctx context.Context, f EdgeFilter, s *AnalysisScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32, error) {
	r, err := d.begin(ctx, s, DirOut, f, false, 12)
	if err != nil {
		return members, offsets, err
	}
	parent, size, smallest := takeArray[NodeID](&r), takeArray[uint32](&r), takeArray[NodeID](&r)
	for u := range d.count {
		if u&4095 == 0 && ctx.Err() != nil {
			return members, offsets, ctx.Err()
		}
		parent[u], size[u], smallest[u] = u, 1, u
	}
	find := func(x NodeID) NodeID {
		for parent[x] != x {
			parent[x] = parent[parent[x]]
			x = parent[x]
		}
		return x
	}
	for u := range d.count {
		var skip uint64
		for {
			ids, next, err := r.row(u, skip)
			if err != nil {
				return members, offsets, err
			}
			for _, v := range ids {
				a, b := find(u), find(v)
				if a == b {
					continue
				}
				if size[a] < size[b] {
					a, b = b, a
				}
				parent[b] = a
				size[a] += size[b]
				smallest[a] = min(smallest[a], smallest[b])
			}
			if next == 0 {
				break
			}
			skip = next
		}
	}
	base, original := len(members), len(offsets)
	members = slices.Grow(members, int(d.count))[:base+int(d.count)]
	offsets = append(offsets, 0)
	var cursor uint32
	for u := range d.count {
		if u&4095 == 0 && ctx.Err() != nil {
			return members[:base], offsets[:original], ctx.Err()
		}
		root := find(u)
		if smallest[root] == u {
			length := size[root]
			size[root] = cursor
			cursor += length
			offsets = append(offsets, cursor)
		}
		members[base+int(size[root])] = u
		size[root]++
	}
	return members, offsets, nil
}

// StronglyConnectedComponentsInto runs iterative Tarjan in the same DFS
// order as Analyzer. Each suspended frame retains a page offset and index,
// never a reference to an evictable page.
func (d *DistributedTraversal) StronglyConnectedComponentsInto(ctx context.Context, f EdgeFilter, s *AnalysisScratch, members []NodeID, offsets []uint32) ([]NodeID, []uint32, error) {
	r, err := d.begin(ctx, s, DirOut, f, false, 28)
	if err != nil {
		return members, offsets, err
	}
	skips := takeArray[uint64](&r)
	index, low := takeArray[uint32](&r), takeArray[uint32](&r)
	stack, frames, pos := takeArray[NodeID](&r), takeArray[NodeID](&r), takeArray[uint32](&r)
	clear(index)
	depth, sp := 0, 0
	var serial uint32
	push := func(u NodeID) {
		serial++
		index[u], low[u] = serial, serial
		stack[sp] = u
		sp++
		frames[depth], skips[depth], pos[depth] = u, 0, 0
		depth++
	}
	m0, o0 := len(members), len(offsets)
	offsets = append(offsets, 0)
	for root := range d.count {
		if index[root] != 0 {
			continue
		}
		push(root)
		for depth > 0 {
			top := depth - 1
			u := frames[top]
			// If descent consumed the last edge, backtracking needs no
			// second RPC even when the parent page has since been evicted.
			const done = ^uint32(0)
			if pos[top] != done {
				ids, next, err := r.row(u, skips[top])
				if err != nil {
					return members[:m0], offsets[:o0], err
				}
				for int(pos[top]) < len(ids) {
					v := ids[pos[top]]
					pos[top]++
					if index[v] == 0 {
						push(v)
						break
					}
					low[u] = min(low[u], index[v])
				}
				if int(pos[top]) == len(ids) {
					if next != 0 {
						skips[top], pos[top] = next, 0
					} else {
						pos[top] = done
					}
				}
				if depth != top+1 || pos[top] != done {
					continue
				}
			} else if depth&4095 == 0 && ctx.Err() != nil {
				return members[:m0], offsets[:o0], ctx.Err()
			}
			depth--
			if depth > 0 {
				parent := frames[depth-1]
				low[parent] = min(low[parent], low[u])
			}
			if low[u] == index[u] {
				start := len(members)
				for {
					sp--
					v := stack[sp]
					index[v] = ^uint32(0)
					members = append(members, v)
					if v == u {
						break
					}
				}
				slices.Sort(members[start:])
				offsets = append(offsets, uint32(len(members)-m0))
			}
		}
	}
	return members, offsets, nil
}

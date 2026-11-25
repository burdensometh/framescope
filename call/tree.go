package call

import (
	"sort"
	"sync"

	"framescope/protocol"
)

// Tree owns ancestry independently from transport connections.
type Tree struct {
	mu      sync.RWMutex
	nodes   map[protocol.CallID]*Node
	nextGen uint64
}

type Node struct {
	ID       protocol.CallID
	ParentID protocol.CallID
	Gen      uint64
	call     *Call
	children map[protocol.CallID]*Node
}

func NewTree() *Tree { return &Tree{nodes: make(map[protocol.CallID]*Node)} }

func (t *Tree) Attach(c *Call, parent protocol.CallID) (*Node, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.nodes[c.ID()]; exists {
		return nil, ErrDuplicateCall
	}
	var parentNode *Node
	if parent != "" {
		parentNode = t.nodes[parent]
		if parentNode == nil {
			return nil, ErrUnknownParent
		}
	}
	t.nextGen++
	node := &Node{ID: c.ID(), ParentID: parent, Gen: t.nextGen, call: c, children: make(map[protocol.CallID]*Node)}
	t.nodes[node.ID] = node
	if parentNode != nil {
		parentNode.children[node.ID] = node
	}
	return node, nil
}

func (t *Tree) Detach(id protocol.CallID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	node := t.nodes[id]
	if node == nil {
		return
	}
	if parent := t.nodes[node.ParentID]; parent != nil {
		delete(parent.children, id)
	}
	delete(t.nodes, id)
}

func (t *Tree) Descendants(id protocol.CallID) []*Call {
	t.mu.RLock()
	defer t.mu.RUnlock()
	root := t.nodes[id]
	if root == nil {
		return nil
	}
	var nodes []*Node
	var walk func(*Node)
	walk = func(n *Node) {
		ids := make([]string, 0, len(n.children))
		for childID := range n.children {
			ids = append(ids, string(childID))
		}
		sort.Strings(ids)
		for _, childID := range ids {
			child := n.children[protocol.CallID(childID)]
			nodes = append(nodes, child)
			walk(child)
		}
	}
	walk(root)
	out := make([]*Call, len(nodes))
	for i := range nodes {
		out[i] = nodes[i].call
	}
	return out
}

func (t *Tree) CancelSubtree(id protocol.CallID, status protocol.Status) int {
	t.mu.RLock()
	root := t.nodes[id]
	t.mu.RUnlock()
	if root == nil {
		return 0
	}
	calls := append([]*Call{root.call}, t.Descendants(id)...)
	for _, c := range calls {
		c.CancelFromParent(status)
	}
	return len(calls)
}

func (t *Tree) Parent(id protocol.CallID) (*Call, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	node := t.nodes[id]
	if node == nil || node.ParentID == "" {
		return nil, false
	}
	parent := t.nodes[node.ParentID]
	if parent == nil {
		return nil, false
	}
	return parent.call, true
}

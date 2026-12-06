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
	// terminal is guarded by Tree.mu. It is set the moment a call begins
	// committing a final fact, so that admitting a new child can be rejected
	// atomically with the parent reaching its terminal state.
	terminal bool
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
		// A terminal ancestor can no longer admit children. The check and the
		// insertion below both run under the write lock, and MarkTerminal uses
		// the same lock, so a parent cannot turn terminal in between.
		if parentNode.terminal {
			return nil, ErrParentFinal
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

// MarkTerminal records that the call id has begun reaching a final state,
// atomically with respect to Attach. It is idempotent and reports whether this
// call marked the node terminal for the first time. A call without a tree (or
// an already-detached node) is treated as terminal so its commit still runs.
func (t *Tree) MarkTerminal(id protocol.CallID) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	node := t.nodes[id]
	if node == nil {
		return true
	}
	if node.terminal {
		return false
	}
	node.terminal = true
	return true
}

// MarkTerminalAndSubtree atomically marks id terminal and snapshots every call
// in its subtree (including id itself). Because this runs under the write lock,
// Attach cannot interleave: no child can be inserted after the snapshot is taken,
// so ancestor-driven deadline/cancel propagation cannot miss a newly attached
// descendant.
func (t *Tree) MarkTerminalAndSubtree(id protocol.CallID) []*Call {
	t.mu.Lock()
	defer t.mu.Unlock()
	root := t.nodes[id]
	if root == nil {
		return nil
	}
	root.terminal = true
	var calls []*Call
	var walk func(*Node)
	walk = func(n *Node) {
		n.terminal = true
		calls = append(calls, n.call)
		ids := make([]string, 0, len(n.children))
		for childID := range n.children {
			ids = append(ids, string(childID))
		}
		sort.Strings(ids)
		for _, childID := range ids {
			walk(n.children[protocol.CallID(childID)])
		}
	}
	walk(root)
	return calls
}

// IsTerminal reports whether the node for id is recorded as terminal.
func (t *Tree) IsTerminal(id protocol.CallID) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	node := t.nodes[id]
	return node != nil && node.terminal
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
	// Reuse the atomic mark+snapshot so a concurrent Attach cannot insert a
	// descendant that escapes cancellation.
	calls := t.MarkTerminalAndSubtree(id)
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

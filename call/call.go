package call

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"framescope/completion"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
)

var (
	ErrDuplicateCall = errors.New("call: duplicate call id")
	ErrUnknownParent = errors.New("call: unknown parent")
	ErrParentFinal   = errors.New("call: parent already final")
	ErrHalfClosed    = errors.New("call: send side half-closed")
	ErrFinal         = errors.New("call: already final")
	ErrRemoteClosed  = errors.New("call: remote send side half-closed")
	ErrNoPeer        = errors.New("call: no peer attached")
)

type EventKind uint8

const (
	EventHeader EventKind = iota + 1
	EventMessage
	EventHalfClose
	EventFinal
)

type Event struct {
	Kind     EventKind
	Sequence uint64
	At       time.Time
	Size     int
}

type Call struct {
	mu          sync.Mutex
	id          protocol.CallID
	parent      protocol.CallID
	state       State
	clock       deadline.Clock
	budget      deadline.Budget
	controller  *deadline.Controller
	final       *completion.Arbiter
	headerBuild *metadata.Builder
	header      metadata.Bag
	headerSet   bool
	headerReady chan struct{}
	inbound     [][]byte
	recvWake    chan struct{}
	peer        *Call
	sequence    uint64
	events      []Event
	tree        *Tree
	node        *Node
}

type Options struct {
	ID            protocol.CallID
	Parent        protocol.CallID
	Clock         deadline.Clock
	Budget        deadline.Budget
	Tree          *Tree
	MetadataLimit int
}

func New(options Options) (*Call, error) {
	if options.ID == "" {
		return nil, protocol.ErrInvalidCallID
	}
	if options.Clock == nil {
		options.Clock = deadline.RealClock{}
	}
	c := &Call{
		id: options.ID, parent: options.Parent, state: StateOpen, clock: options.Clock,
		budget: options.Budget, final: completion.NewArbiter(),
		headerBuild: metadata.NewBuilder(options.MetadataLimit), headerReady: make(chan struct{}),
		recvWake: make(chan struct{}), tree: options.Tree,
	}
	if options.Tree != nil {
		node, err := options.Tree.Attach(c, options.Parent)
		if err != nil {
			return nil, err
		}
		c.node = node
	}
	if options.Budget.HasDeadline() {
		c.controller = deadline.NewController(options.Clock, options.Budget, func(time.Time) {
			c.onDeadline()
		})
	}
	return c, nil
}

func Pair(client Options, server Options) (*Call, *Call, error) {
	left, err := New(client)
	if err != nil {
		return nil, nil, err
	}
	right, err := New(server)
	if err != nil {
		return nil, nil, err
	}
	left.peer = right
	right.peer = left
	return left, right, nil
}

func (c *Call) ID() protocol.CallID       { return c.id }
func (c *Call) ParentID() protocol.CallID { return c.parent }
func (c *Call) Budget() deadline.Budget   { return c.budget }

func (c *Call) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *Call) AddHeader(key string, value []byte) error {
	c.mu.Lock()
	if c.headerSet || c.state == StateFinal {
		c.mu.Unlock()
		return metadata.ErrSealed
	}
	c.mu.Unlock()
	return c.headerBuild.Add(key, value)
}

func (c *Call) SealHeader() metadata.Bag {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sealHeaderLocked()
}

func (c *Call) sealHeaderLocked() metadata.Bag {
	if !c.headerSet {
		c.header = c.headerBuild.Seal()
		c.headerSet = true
		close(c.headerReady)
		c.recordLocked(EventHeader, c.header.Size())
	}
	return c.header
}

func (c *Call) Header() metadata.Bag {
	c.mu.Lock()
	ready := c.headerReady
	if c.headerSet {
		header := c.header
		c.mu.Unlock()
		return header
	}
	c.mu.Unlock()
	select {
	case <-ready:
	case <-c.final.Done():
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sealHeaderLocked()
}

func (c *Call) Send(payload []byte) error {
	if len(payload) == 0 {
		return fmt.Errorf("call: empty message")
	}
	c.mu.Lock()
	if c.state == StateFinal {
		c.mu.Unlock()
		return ErrFinal
	}
	if c.state == StateLocalHalfClosed || c.state == StateBothHalfClosed {
		c.mu.Unlock()
		return ErrHalfClosed
	}
	peer := c.peer
	c.mu.Unlock()
	if peer == nil {
		return ErrNoPeer
	}
	return peer.acceptMessage(payload)
}

func (c *Call) acceptMessage(payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateFinal {
		return ErrFinal
	}
	if c.state == StateRemoteHalfClosed || c.state == StateBothHalfClosed {
		return ErrRemoteClosed
	}
	c.sealHeaderLocked()
	c.inbound = append(c.inbound, append([]byte(nil), payload...))
	c.recordLocked(EventMessage, len(payload))
	c.signalRecvLocked()
	return nil
}

func (c *Call) Recv() ([]byte, error) {
	for {
		c.mu.Lock()
		if len(c.inbound) > 0 {
			msg := c.inbound[0]
			copy(c.inbound, c.inbound[1:])
			c.inbound = c.inbound[:len(c.inbound)-1]
			c.mu.Unlock()
			return msg, nil
		}
		if final, ok := c.final.Snapshot(); ok {
			c.mu.Unlock()
			if final.Status.Success() {
				return nil, ErrRemoteClosed
			}
			return nil, errors.New(final.Status.Error())
		}
		if c.state == StateRemoteHalfClosed || c.state == StateBothHalfClosed {
			c.mu.Unlock()
			return nil, ErrRemoteClosed
		}
		wake := c.recvWake
		c.mu.Unlock()
		<-wake
	}
}

func (c *Call) CloseSend() error {
	c.mu.Lock()
	next, err := closeLocal(c.state)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	c.state = next
	c.recordLocked(EventHalfClose, 0)
	peer := c.peer
	c.mu.Unlock()
	if peer != nil {
		peer.observeRemoteHalfClose()
	}
	return nil
}

func (c *Call) observeRemoteHalfClose() {
	c.mu.Lock()
	if c.state != StateFinal {
		c.state, _ = closeRemote(c.state)
		c.signalRecvLocked()
	}
	c.mu.Unlock()
}

func (c *Call) Complete(status protocol.Status, trailer metadata.Bag) (completion.Final, bool, error) {
	return c.commit(status, trailer, completion.CauseRemote)
}

func (c *Call) Cancel(message string) {
	c.settleSubtree(
		protocol.ErrorStatus(protocol.CodeCanceled, message),
		completion.CauseLocalCancel,
		protocol.ErrorStatus(protocol.CodeCanceled, "ancestor canceled"),
		(*Call).CancelFromParent,
	)
}

func (c *Call) CancelFromParent(status protocol.Status) {
	_, _, _ = c.commit(status, metadata.Empty(), completion.CauseParentCancel)
}

// onDeadline commits this call's own deadline fact and pushes the deadline
// down to every still-active descendant. A descendant that already reached a
// final state keeps that fact: commit is first-writer-wins via the arbiter.
func (c *Call) onDeadline() {
	c.settleSubtree(
		protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "deadline exceeded"),
		completion.CauseDeadline,
		protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "ancestor deadline exceeded"),
		(*Call).DeadlineFromParent,
	)
}

func (c *Call) DeadlineFromParent(status protocol.Status) {
	_, _, _ = c.commit(status, metadata.Empty(), completion.CauseDeadline)
}

// settleSubtree terminates this call and its whole subtree. It first performs
// the terminal marking and subtree snapshot in a single tree critical section,
// so a concurrent Attach can neither insert a descendant that escapes
// propagation nor land under an already-terminal parent. The actual arbiter
// commits then run outside the tree lock; each arbiter keeps an
// already-committed fact, so committed terminals are preserved.
func (c *Call) settleSubtree(selfStatus protocol.Status, selfCause completion.Cause, childStatus protocol.Status, childFn func(*Call, protocol.Status)) {
	// Atomically mark and snapshot. Without a tree there are no descendants to
	// coordinate, so the call settles itself directly.
	if c.tree == nil {
		_, _, _ = c.commit(selfStatus, metadata.Empty(), selfCause)
		return
	}
	members := c.tree.MarkTerminalAndSubtree(c.id)
	_, _, _ = c.commit(selfStatus, metadata.Empty(), selfCause)
	for _, child := range members {
		if child == c {
			continue
		}
		childFn(child, childStatus)
	}
}

func (c *Call) commit(status protocol.Status, trailer metadata.Bag, cause completion.Cause) (completion.Final, bool, error) {
	c.mu.Lock()
	c.sealHeaderLocked()
	c.mu.Unlock()
	final, won, err := c.final.TryCommit(status, trailer, cause, c.clock.Now())
	if err != nil || !won {
		return final, won, err
	}
	// Publish terminality on the tree before this call is observable as final.
	// MarkTerminal takes the tree lock (never c.mu), so it cannot deadlock
	// against Attach, which only takes c.mu after releasing the tree lock.
	if c.tree != nil {
		c.tree.MarkTerminal(c.id)
	}
	c.mu.Lock()
	c.state = StateFinal
	c.recordLocked(EventFinal, trailer.Size())
	c.signalRecvLocked()
	c.mu.Unlock()
	if c.controller != nil {
		c.controller.Stop()
	}
	if c.peer != nil && cause == completion.CauseRemote {
		c.peer.acceptPeerFinal(final)
	}
	return final, true, nil
}

func (c *Call) acceptPeerFinal(final completion.Final) {
	_, _, _ = c.commit(final.Status, final.Trailer, completion.CauseRemote)
}

func (c *Call) Wait() completion.Final { return c.final.Wait() }

func (c *Call) Final() (completion.Final, bool) { return c.final.Snapshot() }

func (c *Call) Events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Event(nil), c.events...)
}

func (c *Call) recordLocked(kind EventKind, size int) {
	c.sequence++
	c.events = append(c.events, Event{Kind: kind, Sequence: c.sequence, At: c.clock.Now(), Size: size})
}

func (c *Call) signalRecvLocked() {
	if c.recvWake == nil {
		c.recvWake = make(chan struct{})
		return
	}
	close(c.recvWake)
	c.recvWake = make(chan struct{})
}

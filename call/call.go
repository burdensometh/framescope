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
	mu             sync.Mutex
	id             protocol.CallID
	parent         protocol.CallID
	state          State
	clock          deadline.Clock
	budget         deadline.Budget
	controller     *deadline.Controller
	final          *completion.Arbiter
	headerBuild    *metadata.Builder
	ownHeader      metadata.Bag
	ownSealed      bool
	rcvHeader      metadata.Bag
	headerResolved bool
	headerReady    chan struct{}
	inbound        [][]byte
	recvWake       chan struct{}
	peer           *Call
	sequence       uint64
	events         []Event
	tree           *Tree
	node           *Node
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
		recvWake: make(chan struct{}, 1), tree: options.Tree,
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
			c.commit(protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "deadline exceeded"), metadata.Empty(), completion.CauseDeadline)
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
	defer c.mu.Unlock()
	if c.ownSealed || c.state == StateFinal {
		return metadata.ErrSealed
	}
	return c.headerBuild.Add(key, value)
}

// SealHeader seals the header this call sends to its peer. Sealing is
// idempotent; once sealed, further AddHeader calls are rejected and the exact
// same immutable Bag is what the peer observes.
func (c *Call) SealHeader() metadata.Bag {
	c.mu.Lock()
	own := c.sealOwnHeaderLocked()
	peer := c.peer
	c.mu.Unlock()
	if peer != nil {
		peer.acceptHeader(own)
	}
	return own
}

func (c *Call) sealOwnHeaderLocked() metadata.Bag {
	if !c.ownSealed {
		c.ownHeader = c.headerBuild.Seal()
		c.ownSealed = true
		c.recordLocked(EventHeader, c.ownHeader.Size())
	}
	return c.ownHeader
}

// acceptHeaderLocked records the peer's outbound header. The first header
// wins: a later one can never be appended to or replace the sealed view, and a
// header arriving after this call finalized does not resurrect the wait.
func (c *Call) acceptHeaderLocked(header metadata.Bag) {
	if c.headerResolved {
		return
	}
	c.rcvHeader = header
	c.headerResolved = true
	close(c.headerReady)
}

func (c *Call) acceptHeader(header metadata.Bag) {
	c.mu.Lock()
	c.acceptHeaderLocked(header)
	c.mu.Unlock()
}

// resolveHeaderForFinalLocked guarantees Header never waits forever when a
// final is committed before (or without) any response header: the settled view
// is empty and the wait is released atomically with the final.
func (c *Call) resolveHeaderForFinalLocked() {
	if c.headerResolved {
		return
	}
	c.rcvHeader = metadata.Empty()
	c.headerResolved = true
	close(c.headerReady)
}

// Header returns the header delivered by the peer. It blocks only while the
// call is still open and no header has arrived; a committed final always
// releases the wait with whatever view was settled at that point.
func (c *Call) Header() metadata.Bag {
	c.mu.Lock()
	for {
		if c.headerResolved {
			header := c.rcvHeader
			c.mu.Unlock()
			return header
		}
		ready := c.headerReady
		c.mu.Unlock()
		<-ready
		c.mu.Lock()
	}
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
	// The sender's header is sealed and handed to the peer before the first
	// response message, so the peer can never observe an empty header while a
	// message is already queued.
	own := c.sealOwnHeaderLocked()
	peer := c.peer
	c.mu.Unlock()
	if peer == nil {
		return ErrNoPeer
	}
	peer.acceptHeader(own)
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
	_, _, _ = c.commit(protocol.ErrorStatus(protocol.CodeCanceled, message), metadata.Empty(), completion.CauseLocalCancel)
	if c.tree != nil {
		for _, child := range c.tree.Descendants(c.id) {
			child.CancelFromParent(protocol.ErrorStatus(protocol.CodeCanceled, "ancestor canceled"))
		}
	}
}

func (c *Call) CancelFromParent(status protocol.Status) {
	_, _, _ = c.commit(status, metadata.Empty(), completion.CauseParentCancel)
}

func (c *Call) commit(status protocol.Status, trailer metadata.Bag, cause completion.Cause) (completion.Final, bool, error) {
	// Seal and deliver this call's outbound header before the final becomes
	// visible on the peer, so the peer observes the same immutable view.
	c.mu.Lock()
	own := c.sealOwnHeaderLocked()
	peer := c.peer
	c.mu.Unlock()
	if peer != nil {
		peer.acceptHeader(own)
	}
	final, won, err := c.final.TryCommit(status, trailer, cause, c.clock.Now())
	if err != nil || !won {
		return final, won, err
	}
	c.mu.Lock()
	c.state = StateFinal
	c.resolveHeaderForFinalLocked()
	c.recordLocked(EventFinal, trailer.Size())
	c.signalRecvLocked()
	c.mu.Unlock()
	if c.controller != nil {
		c.controller.Stop()
	}
	if peer != nil && cause == completion.CauseRemote {
		peer.acceptPeerFinal(final)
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
	select {
	case c.recvWake <- struct{}{}:
	default:
	}
}

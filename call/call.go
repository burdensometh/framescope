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
	// Cause is the causal-chain identifier for cancellation, deadline and
	// transport finals. It is empty for successful or plain remote finals.
	Cause protocol.CauseID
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
			receipt := protocol.NewCauseReceipt(c.ID(), protocol.CauseDeadline, "deadline exceeded")
			c.commitWithReceipt(protocol.ErrorStatus(protocol.CodeDeadlineExceeded, "deadline exceeded"), metadata.Empty(), completion.CauseDeadline, receipt)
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

// Cancel starts a cancellation chain. The winning final records the direct
// reason (local-cancel) and the root cause; descendants receive copies with
// the same CauseID and preserved Root, but their Direct becomes parent-cancel.
func (c *Call) Cancel(message string) {
	receipt := protocol.NewCauseReceipt(c.id, protocol.CauseLocalCancel, message)
	status := protocol.ErrorStatus(protocol.CodeCanceled, protocol.BoundCauseDetail(message))
	final, _, _ := c.commitWithReceipt(status, metadata.Empty(), completion.CauseLocalCancel, receipt)
	// Propagate the chain that actually won the arbiter. If a deadline or
	// remote final committed first, descendants must cite that root, not the
	// cancel that lost the race.
	c.propagateCancel(final.Receipt)
}

// CancelWithReceipt cancels this call with an upstream receipt, typically one
// parsed from a wire cancel frame. The receipt's ID is adopted so the whole
// chain shares one identifier; at this hop the direct reason is that an
// ancestor canceled, while Root and Origin stay those of the upstream chain.
func (c *Call) CancelWithReceipt(receipt protocol.CauseReceipt, message string) {
	receipt = normalizeInboundReceipt(receipt, c.id, message).AtHop(c.id, protocol.CauseParentCancel, message)
	status := receipt.CancelStatus(message)
	final, _, _ := c.commitWithReceipt(status, metadata.Empty(), completion.CauseParentCancel, receipt)
	c.propagateCancel(final.Receipt)
}

func (c *Call) propagateCancel(origin protocol.CauseReceipt) {
	if c.tree == nil {
		return
	}
	state := origin.Normalize()
	if state.ID == "" {
		return
	}
	hops := c.tree.Descendants(c.id)
	for _, descendant := range hops {
		receipt := protocol.CauseReceipt{
			ID:     state.ID,
			Direct: protocol.CauseParentCancel,
			Root:   state.Root,
			Origin: state.Origin,
			Hop:    descendant.id,
			Detail: "ancestor canceled",
		}
		descendant.CancelFromParentReceipt(receipt, "ancestor canceled")
	}
}

// CancelFromParent preserves the historical API. It synthesizes a receipt so
// the final still carries a causal identifier; use CancelFromParentReceipt to
// join an existing chain.
func (c *Call) CancelFromParent(status protocol.Status) {
	receipt := protocol.NewCauseReceipt(c.id, protocol.CauseParentCancel, status.Message)
	c.CancelFromParentReceipt(receipt, status.Message)
}

// CancelFromParentReceipt records cancellation caused by an ancestor. Origin
// and Root are copied unchanged from the upstream receipt; only Hop and
// Direct are local, so depth does not change the receipt size.
func (c *Call) CancelFromParentReceipt(receipt protocol.CauseReceipt, message string) {
	receipt = normalizeInboundReceipt(receipt, c.id, message).AtHop(c.id, protocol.CauseParentCancel, message)
	_, _, _ = c.commitWithReceipt(receipt.CancelStatus(message), metadata.Empty(), completion.CauseParentCancel, receipt)
}

// normalizeInboundReceipt guarantees a valid chain ID even when a peer sent a
// malformed or empty receipt. The synthesized fallback is rooted at this hop,
// so the final still records that an ancestor (as far as this hop knows)
// canceled it.
func normalizeInboundReceipt(receipt protocol.CauseReceipt, hop protocol.CallID, detail string) protocol.CauseReceipt {
	normalized := receipt.Normalize()
	if normalized.ID == "" {
		normalized = protocol.NewCauseReceipt(hop, protocol.CauseParentCancel, detail)
	}
	return normalized
}

func (c *Call) commit(status protocol.Status, trailer metadata.Bag, cause completion.Cause) (completion.Final, bool, error) {
	return c.commitWithReceipt(status, trailer, cause, protocol.CauseReceipt{})
}

func (c *Call) commitWithReceipt(status protocol.Status, trailer metadata.Bag, cause completion.Cause, receipt protocol.CauseReceipt) (completion.Final, bool, error) {
	c.mu.Lock()
	c.sealHeaderLocked()
	c.mu.Unlock()
	// A receipt-less final (plain remote success) still needs an identifier so
	// observe events and branches can cite it; the record keeps Root empty
	// because there is no failure cause to propagate.
	if receipt.ID == "" && cause == completion.CauseRemote {
		receipt = protocol.NewCauseReceipt(c.id, protocol.CauseRemote, "")
	} else if receipt.ID != "" {
		receipt = receipt.Normalize()
	}
	final, won, err := c.final.TryCommitReceipt(status, trailer, cause, receipt, c.clock.Now())
	if err != nil || !won {
		return final, won, err
	}
	c.mu.Lock()
	c.state = StateFinal
	c.events = append(c.events, Event{Kind: EventFinal, Sequence: c.nextSequenceLocked(), At: c.clock.Now(), Size: trailer.Size(), Cause: final.Receipt.ID})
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
	receipt := final.Receipt
	if receipt.ID != "" {
		// The peer becomes a new hop on the same chain: Root and Origin stay
		// fixed, only Direct and Hop are local to this call.
		receipt = receipt.AtHop(c.id, protocol.CauseRemote, receipt.Detail)
	}
	_, _, _ = c.commitWithReceipt(final.Status, final.Trailer, completion.CauseRemote, receipt)
}

// Receipt returns the causal receipt of the committed final, if any.
func (c *Call) Receipt() (protocol.CauseReceipt, bool) {
	final, ok := c.final.Snapshot()
	if !ok || final.Receipt.ID == "" {
		return protocol.CauseReceipt{}, false
	}
	return final.Receipt, true
}

func (c *Call) Wait() completion.Final { return c.final.Wait() }

func (c *Call) Final() (completion.Final, bool) { return c.final.Snapshot() }

func (c *Call) Events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Event(nil), c.events...)
}

func (c *Call) recordLocked(kind EventKind, size int) {
	c.events = append(c.events, Event{Kind: kind, Sequence: c.nextSequenceLocked(), At: c.clock.Now(), Size: size})
}

func (c *Call) nextSequenceLocked() uint64 {
	c.sequence++
	return c.sequence
}

func (c *Call) signalRecvLocked() {
	select {
	case c.recvWake <- struct{}{}:
	default:
	}
}

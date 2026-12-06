package call

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"framescope/completion"
	"framescope/deadline"
	"framescope/metadata"
	"framescope/protocol"
	"framescope/quota"
)

var (
	ErrDuplicateCall = errors.New("call: duplicate call id")
	ErrUnknownParent = errors.New("call: unknown parent")
	ErrHalfClosed    = errors.New("call: send side half-closed")
	ErrFinal         = errors.New("call: already final")
	ErrRemoteClosed  = errors.New("call: remote send side half-closed")
	ErrNoPeer        = errors.New("call: no peer attached")

	// ErrQuotaExceeded is returned by the non-blocking TrySend path when every
	// outbound slot is still unread by the peer. Send blocks instead.
	ErrQuotaExceeded = errors.New("call: send quota exhausted")
	// ErrSendTimeout and ErrSendCanceled end a blocking Send before enough
	// quota is returned. Neither leaves the payload in the peer's queue.
	ErrSendTimeout  = errors.New("call: send timed out waiting for quota")
	ErrSendCanceled = errors.New("call: send canceled waiting for quota")
	// Aliases kept for callers that phrase the same condition differently.
	ErrQuota          = ErrQuotaExceeded
	ErrNoQuota        = ErrQuotaExceeded
	ErrQuotaExhausted = ErrQuotaExceeded
)

type EventKind uint8

const (
	EventHeader EventKind = iota + 1
	EventMessage
	EventHalfClose
	EventFinal

	// Send-side observation. A blocked event is recorded once per Send that
	// has to wait; accepted/rejected record the verdict; quota-released is
	// recorded on the sender when the peer actually dequeues a message.
	EventSendBlocked
	EventSendAccepted
	EventSendRejected
	EventQuotaReleased
)

func (k EventKind) String() string {
	switch k {
	case EventHeader:
		return "header"
	case EventMessage:
		return "message"
	case EventHalfClose:
		return "half-close"
	case EventFinal:
		return "final"
	case EventSendBlocked:
		return "send-blocked"
	case EventSendAccepted:
		return "send-accepted"
	case EventSendRejected:
		return "send-rejected"
	case EventQuotaReleased:
		return "quota-released"
	default:
		return "unknown"
	}
}

type Event struct {
	Kind     EventKind
	Sequence uint64
	At       time.Time
	Size     int
	Status   protocol.Status
	Labels   map[string]string

	// Quota accounting at the time of the event. QuotaLimit is the configured
	// outgoing quota (0 means unlimited). Outstanding is the number of
	// accepted-but-not-yet-read messages. Quota is the number of remaining
	// send slots, or -1 when the direction is unlimited.
	QuotaLimit  int
	Outstanding int
	Quota       int
	Reason      string
}

type inboundMessage struct {
	payload []byte
	sender  *Call
	slot    quota.Ticket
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
	inbound     []inboundMessage
	recvWake    chan struct{}
	peer        *Call
	sequence    uint64
	events      []Event
	tree        *Tree
	node        *Node

	// Outbound quota for this direction. The meter issues tickets that are
	// carried with each accepted message; the receiver presents the ticket
	// back when it hands the message to a reader. quota<=0 means unlimited.
	quota *quota.Meter
	order uint64
}

type Options struct {
	ID            protocol.CallID
	Parent        protocol.CallID
	Clock         deadline.Clock
	Budget        deadline.Budget
	Tree          *Tree
	MetadataLimit int

	// Quota bounds how many messages this call may have accepted by the peer
	// but not yet read from this call's send direction. Zero means unlimited.
	Quota          int
	SendQuota      int
	SendLimit      int
	MaxOutstanding int
	OutboundQuota  int
}

func (o Options) quotaLimit() int {
	for _, limit := range []int{o.Quota, o.SendQuota, o.SendLimit, o.MaxOutstanding, o.OutboundQuota} {
		if limit > 0 {
			return limit
		}
	}
	return 0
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
		quota: quota.New(options.quotaLimit()),
		order: nextOrder.Add(1),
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

// Send delivers one message, blocking while this direction has no free quota.
// Quota is returned only when the peer actually reads a message from the same
// direction. A Send that ends because of cancellation, timeout or a final
// status never deposits the message in the peer's queue.
func (c *Call) Send(payload []byte) error {
	return c.send(context.Background(), payload)
}

// SendContext is Send with a caller-supplied cancellation signal.
func (c *Call) SendContext(ctx context.Context, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return c.send(ctx, payload)
}

// SendWithTimeout is Send bounded by a deadline. A timeout while waiting for
// quota returns ErrSendTimeout and leaves the peer queue untouched.
func (c *Call) SendWithTimeout(payload []byte, timeout time.Duration) error {
	if timeout <= 0 {
		return c.Send(payload)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.send(ctx, payload)
}

func (c *Call) send(ctx context.Context, payload []byte) error {
	if len(payload) == 0 {
		return fmt.Errorf("call: empty message")
	}
	blocked := false
	for {
		// State check, ticket acquisition and wait-channel capture all happen
		// under c.mu. CloseSend, cancel and final also publish state under c.mu
		// and wake the meter under the same lock, so a send can never observe a
		// stale open state together with a wait channel that has already been
		// superseded.
		c.mu.Lock()
		if c.state == StateFinal {
			c.mu.Unlock()
			return c.rejectSend(len(payload), "call-final", ErrFinal)
		}
		if c.state == StateLocalHalfClosed || c.state == StateBothHalfClosed {
			c.mu.Unlock()
			return c.rejectSend(len(payload), "half-closed", ErrHalfClosed)
		}
		peer := c.peer
		if peer == nil {
			c.mu.Unlock()
			return c.rejectSend(len(payload), "no-peer", ErrNoPeer)
		}
		ticket, wait, ok := c.quota.TryAcquireOrWait()
		if !ok {
			if !blocked {
				c.recordSendLocked(EventSendBlocked, len(payload), "quota")
				blocked = true
			}
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return c.rejectSend(len(payload), contextReason(ctx), sendContextErr(ctx))
			case <-c.final.Done():
				return c.rejectSend(len(payload), "call-final", c.refusal())
			case <-peer.final.Done():
				return c.rejectSend(len(payload), "peer-final", peer.peerRefusal())
			case <-wait:
				// Re-check everything: another waiter may have taken the
				// released credit, in which case the next loop waits again.
			}
			continue
		}
		c.mu.Unlock()

		err := peer.acceptMessageFrom(c, ticket, len(payload), payload, ctx)
		if err == nil {
			return nil
		}
		// The peer rejected the deposit, so return the ticket; credit must not
		// be lost to a message that never entered the peer queue. This also
		// covers a cancel/final/half-close racing the send.
		ticket.Release()
		return c.rejectSend(len(payload), reasonFor(err, ctx), err)
	}
}

// rejectSend records exactly one rejection verdict for a Send that did not
// deposit a message. Pre-queue failures and failures reported by
// acceptMessageFrom both funnel here so the observation has one record per
// attempt along with the quota snapshot.
func (c *Call) rejectSend(size int, reason string, err error) error {
	c.recordSendRejected(size, reason)
	return err
}

// reasonFor maps a failure returned by acceptMessageFrom back to its label.
func reasonFor(err error, ctx context.Context) string {
	switch {
	case errors.Is(err, ErrFinal):
		return "peer-final"
	case errors.Is(err, ErrRemoteClosed):
		return "remote-half-closed"
	case errors.Is(err, ErrSendTimeout), errors.Is(err, ErrSendCanceled):
		return contextReason(ctx)
	case errors.Is(err, ErrHalfClosed):
		return "half-closed"
	default:
		return "rejected"
	}
}

// refusal reports why a blocked Send can no longer proceed. When the local
// call is final the local final status takes precedence.
func (c *Call) refusal() error {
	if final, ok := c.Final(); ok {
		if final.Status.Success() {
			return ErrRemoteClosed
		}
		return errors.New(final.Status.Error())
	}
	return ErrFinal
}

// peerRefusal describes a final status that closed the receiving side and
// therefore ends a blocked Send without depositing the message.
func (c *Call) peerRefusal() error {
	final, ok := c.Final()
	if !ok {
		return ErrRemoteClosed
	}
	if final.Status.Success() {
		return ErrRemoteClosed
	}
	return errors.New(final.Status.Error())
}

func (c *Call) recordSendRejected(size int, reason string) {
	c.mu.Lock()
	c.recordSendLocked(EventSendRejected, size, reason)
	c.mu.Unlock()
}

// recordQuotaReleased is called once per message actually read by this call's
// peer. The quota meter has already returned the credit; this records the
// matching observation on the sender side.
func (c *Call) recordQuotaReleased() {
	c.mu.Lock()
	c.recordSendLocked(EventQuotaReleased, 0, "")
	c.mu.Unlock()
}

// recordSendLocked records a send-side event with a snapshot of quota state.
// It must be called with c.mu held. The meter has its own lock; acquiring it
// here is safe because the meter never calls back into the Call while holding
// its lock.
func (c *Call) recordSendLocked(kind EventKind, size int, reason string) {
	c.recordLocked(kind, size)
	event := &c.events[len(c.events)-1]
	stats := c.quota.Stats()
	event.QuotaLimit = stats.Limit
	event.Outstanding = stats.Outstanding
	event.Quota = stats.Available
	event.Reason = reason
}

func sendContextErr(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrSendTimeout, ctx.Err())
	}
	return fmt.Errorf("%w: %v", ErrSendCanceled, ctx.Err())
}

func contextReason(ctx context.Context) string {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "timeout"
	}
	return "canceled"
}

// TrySend never blocks. It reports ErrQuotaExceeded when the direction has no
// free slot; the message is not accepted anywhere in that case.
func (c *Call) TrySend(payload []byte) error {
	if len(payload) == 0 {
		return fmt.Errorf("call: empty message")
	}
	c.mu.Lock()
	if c.state == StateFinal {
		c.mu.Unlock()
		return c.rejectSend(len(payload), "call-final", ErrFinal)
	}
	if c.state == StateLocalHalfClosed || c.state == StateBothHalfClosed {
		c.mu.Unlock()
		return c.rejectSend(len(payload), "half-closed", ErrHalfClosed)
	}
	peer := c.peer
	if peer == nil {
		c.mu.Unlock()
		return c.rejectSend(len(payload), "no-peer", ErrNoPeer)
	}
	c.mu.Unlock()
	// TrySend never waits: if no credit is available right now the message is
	// rejected and nothing is deposited in the peer queue.
	ticket, ok := c.quota.TryAcquire()
	if !ok {
		return c.rejectSend(len(payload), "quota", ErrQuotaExceeded)
	}
	err := peer.acceptMessageFrom(c, ticket, len(payload), payload, context.Background())
	if err != nil {
		ticket.Release()
		return c.rejectSend(len(payload), reasonFor(err, context.Background()), err)
	}
	return nil
}

// acceptMessageFrom deposits a peer message that already holds a quota ticket.
// Both calls are locked in a stable order (by call id) to avoid the two-sided
// send deadlock; the decision is atomic, so a message is either fully
// accepted (ticket kept, queued, observed) or fully rejected (the caller
// releases the ticket). The payload becomes visible to Recv only after the
// verdict is recorded, so an observe watcher that reacts to the message event
// already sees the matching send-accepted record.
//
// Rejections returned by this method are not recorded here; the caller
// records exactly one verdict for its attempt. This keeps one send outcome per
// call even when the send raced a cancel, final or half-close.
func (c *Call) acceptMessageFrom(sender *Call, ticket quota.Ticket, size int, payload []byte, ctx context.Context) error {
	lockPair(sender, c)
	defer unlockPair(sender, c)

	if sender.state == StateFinal || c.state == StateFinal {
		return ErrFinal
	}
	if sender.state == StateLocalHalfClosed || sender.state == StateBothHalfClosed {
		return ErrHalfClosed
	}
	if c.state == StateRemoteHalfClosed || c.state == StateBothHalfClosed {
		return ErrRemoteClosed
	}
	if err := ctx.Err(); err != nil {
		return sendContextErr(ctx)
	}
	c.sealHeaderLocked()
	sender.recordSendLocked(EventSendAccepted, size, "")
	c.inbound = append(c.inbound, inboundMessage{payload: append([]byte(nil), payload...), sender: sender, slot: ticket})
	c.recordLocked(EventMessage, size)
	c.signalRecvLocked()
	return nil
}

// lockPair acquires both call locks in a process-stable order. Sending in
// both directions concurrently would otherwise take them in opposite orders
// and deadlock.
func lockPair(a, b *Call) {
	if callLess(a, b) {
		a.mu.Lock()
		b.mu.Lock()
		return
	}
	b.mu.Lock()
	a.mu.Lock()
}

func unlockPair(a, b *Call) {
	a.mu.Unlock()
	b.mu.Unlock()
}

func callLess(a, b *Call) bool {
	if a.id != b.id {
		return a.id < b.id
	}
	return a.order < b.order
}

// nextOrder hands out a stable, process-unique tiebreaker for lock ordering
// when two calls happen to share the same id (Pair only requires ids to be
// non-empty, not distinct).
var nextOrder atomic.Uint64

func (c *Call) Recv() ([]byte, error) {
	for {
		c.mu.Lock()
		if len(c.inbound) > 0 {
			msg := c.inbound[0]
			copy(c.inbound, c.inbound[1:])
			c.inbound = c.inbound[:len(c.inbound)-1]
			c.mu.Unlock()
			// The message is removed above, so it cannot be read twice, and
			// the ticket itself releases at most once. The release is credited
			// back to the sender's direction only now, i.e. after an actual
			// read, not on notification.
			msg.slot.Release(func() { msg.sender.recordQuotaReleased() })
			return msg.payload, nil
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
	// Wake waiters while still holding c.mu: a blocked send checks state and
	// captures the meter wake channel under the same lock, so this ordering
	// guarantees it either sees the half-close or gets a post-change wake.
	c.quota.Wake()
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
	c.quota.Wake()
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
	c.mu.Lock()
	c.sealHeaderLocked()
	c.mu.Unlock()
	final, won, err := c.final.TryCommit(status, trailer, cause, c.clock.Now())
	if err != nil || !won {
		return final, won, err
	}
	c.mu.Lock()
	c.state = StateFinal
	c.recordSendLocked(EventFinal, trailer.Size(), cause.String())
	c.events[len(c.events)-1].Status = status.Clone()
	c.events[len(c.events)-1].Labels = map[string]string{"cause": cause.String()}
	c.signalRecvLocked()
	c.quota.Wake()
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

// Quota reports the configured outbound limit and the current send-side
// accounting: outstanding is the number of accepted messages the peer has not
// read yet, available is the remaining slot count (-1 when unlimited).
func (c *Call) Quota() (limit, outstanding, available int) {
	stats := c.quota.Stats()
	return stats.Limit, stats.Outstanding, stats.Available
}

// QuotaState is the exported view of the same accounting used by Quota.
type QuotaState struct {
	Limit       int
	Outstanding int
	Available   int
	Released    uint64
}

// QuotaState reports quota accounting together with the release counter.
func (c *Call) QuotaState() QuotaState {
	stats := c.quota.Stats()
	return QuotaState{Limit: stats.Limit, Outstanding: stats.Outstanding, Available: stats.Available, Released: stats.Released}
}

// Queued reports how many accepted messages are waiting to be read locally.
func (c *Call) Queued() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.inbound)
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

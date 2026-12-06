// Package resume adds temporary-disconnect resumption to long-lived FrameScope
// streams. A logical call survives one or more transport replacements: each
// direction resumes from its own last acknowledged position, already
// delivered frames are never redelivered, and a superseded connection
// generation is fenced so it can neither deliver frames nor acknowledge them.
package resume

import (
	"errors"
	"sync"

	"framescope/protocol"
)

// Transport is one physical connection generation bound to a logical call.
// Every replacement produced by a reconnect gets a strictly larger Generation.
type Transport interface {
	// Generation identifies the connection era. Reads and writes on a
	// transport whose generation is no longer current fail with
	// ErrFencedGeneration.
	Generation() uint64
	Read() (protocol.Frame, error)
	Write(frame protocol.Frame) error
	// Close releases the transport without disturbing the peer's transport.
	Close() error
}

// memQueue is the bounded in-memory channel carrying frames one way.
const memQueueDepth = 256

// memLink is the shared state of one connection generation. Breaking the link
// marks both halves broken; replacing it (reconnect) fences this generation.
type memLink struct {
	generation uint64
	broken     bool
	aToB       chan protocol.Frame
	bToA       chan protocol.Frame
	note       chan struct{}
	mu         sync.Mutex
}

func newMemLink(generation uint64) *memLink {
	return &memLink{
		generation: generation,
		aToB:       make(chan protocol.Frame, memQueueDepth),
		bToA:       make(chan protocol.Frame, memQueueDepth),
		note:       make(chan struct{}, 1),
	}
}

func (l *memLink) breakLink() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.broken {
		l.broken = true
		select {
		case l.note <- struct{}{}:
		default:
		}
	}
}

// MemNetwork hands out paired in-memory transports and tracks the current
// connection generation, so tests can sever and rebuild connections.
type MemNetwork struct {
	mu      sync.Mutex
	nextGen uint64
	current *memLink
}

// NewMemNetwork creates a network whose first connection generation is 1.
func NewMemNetwork() *MemNetwork {
	link := newMemLink(1)
	return &MemNetwork{nextGen: 2, current: link}
}

// Pipe returns the two ends of the current connection generation.
func (n *MemNetwork) Pipe() (a, b *MemTransport) {
	n.mu.Lock()
	link := n.current
	n.mu.Unlock()
	a = &MemTransport{network: n, link: link, sideA: true, done: make(chan struct{})}
	b = &MemTransport{network: n, link: link, sideA: false, done: make(chan struct{})}
	return a, b
}

// Break severs the current generation on both sides. Pending buffered frames
// remain inspectable until the generation is replaced.
func (n *MemNetwork) Break() {
	n.mu.Lock()
	link := n.current
	n.mu.Unlock()
	link.breakLink()
}

// Reconnect starts a fresh generation, fencing the previous one, and returns
// the paired transports of the new connection.
func (n *MemNetwork) Reconnect() (a, b *MemTransport) {
	n.mu.Lock()
	link := newMemLink(n.nextGen)
	n.nextGen++
	n.current = link
	n.mu.Unlock()
	a = &MemTransport{network: n, link: link, sideA: true, done: make(chan struct{})}
	b = &MemTransport{network: n, link: link, sideA: false, done: make(chan struct{})}
	return a, b
}

// CurrentGeneration reports the generation a reconnecting peer must adopt.
func (n *MemNetwork) CurrentGeneration() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.current.generation
}

var (
	// ErrFencedGeneration means the transport used belongs to a superseded
	// connection and must not move any more frames or acknowledgements.
	ErrFencedGeneration = errors.New("resume: transport generation fenced")
	// ErrTransportBroken means the current generation has been severed.
	ErrTransportBroken = errors.New("resume: transport broken")
	// ErrTransportClosed means this local transport end was closed.
	ErrTransportClosed = errors.New("resume: transport closed")
)

// MemTransport is one in-memory end of a MemNetwork connection generation.
type MemTransport struct {
	network *MemNetwork
	link    *memLink
	sideA   bool
	closed  bool
	mu      sync.Mutex
	done    chan struct{}
}

func (t *MemTransport) Generation() uint64 { return t.link.generation }

func (t *MemTransport) isCurrent() bool {
	t.network.mu.Lock()
	current := t.network.current
	t.network.mu.Unlock()
	// Compare the shared link, not the transport wrapper: the two ends of a
	// generation are distinct MemTransport values over one memLink.
	return current == t.link
}

// Read returns the next frame addressed to this end. A fenced generation
// yields ErrFencedGeneration even if frames remain in its buffer.
func (t *MemTransport) Read() (protocol.Frame, error) {
	if err := t.checkState(); err != nil {
		return protocol.Frame{}, err
	}
	var ch chan protocol.Frame
	if t.sideA {
		ch = t.link.bToA
	} else {
		ch = t.link.aToB
	}
	select {
	case frame := <-ch:
		// note may hold a stale edge signal; authoritative state is checked.
		if err := t.checkState(); err != nil {
			return protocol.Frame{}, err
		}
		return frame, nil
	case <-t.done:
		return protocol.Frame{}, ErrTransportClosed
	case <-t.link.note:
		return protocol.Frame{}, t.checkState()
	}
}

// checkState reports, in priority order, local close, generation fencing and
// link breakage so blocked readers never wait on a dead transport.
func (t *MemTransport) checkState() error {
	t.mu.Lock()
	closed := t.closed
	t.mu.Unlock()
	if closed {
		return ErrTransportClosed
	}
	if !t.isCurrent() {
		return ErrFencedGeneration
	}
	t.link.mu.Lock()
	broken := t.link.broken
	t.link.mu.Unlock()
	if broken {
		return ErrTransportBroken
	}
	return nil
}

// Write sends a frame to the peer end. Writes after replacement are rejected.
func (t *MemTransport) Write(frame protocol.Frame) error {
	if err := t.checkState(); err != nil {
		return err
	}
	var ch chan protocol.Frame
	if t.sideA {
		ch = t.link.aToB
	} else {
		ch = t.link.bToA
	}
	select {
	case ch <- frame:
	case <-t.done:
		return ErrTransportClosed
	case <-t.link.note:
		return t.checkState()
	}
	return t.checkState()
}

// Close shuts only this end; the peer transport is unaffected.
func (t *MemTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.closed = true
	close(t.done)
	return nil
}

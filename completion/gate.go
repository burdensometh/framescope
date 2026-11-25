package completion

import "sync"

// Gate is a small deterministic fault/interleaving hook. Production callers
// leave it open; tests may close it to pause at a named boundary.
type Gate struct {
	mu     sync.Mutex
	open   bool
	waitCh chan struct{}
}

func NewOpenGate() *Gate {
	ch := make(chan struct{})
	close(ch)
	return &Gate{open: true, waitCh: ch}
}

func NewClosedGate() *Gate { return &Gate{waitCh: make(chan struct{})} }

func (g *Gate) Wait() { <-g.Channel() }

func (g *Gate) Channel() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.waitCh
}

func (g *Gate) Open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.open {
		return
	}
	g.open = true
	close(g.waitCh)
}

func (g *Gate) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.open {
		return
	}
	g.open = false
	g.waitCh = make(chan struct{})
}

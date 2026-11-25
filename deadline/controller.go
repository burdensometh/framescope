package deadline

import (
	"sync"
	"time"
)

// Controller converts a Budget into a one-shot signal. Stop wins only if the
// deadline signal has not already been delivered.
type Controller struct {
	mu       sync.Mutex
	clock    Clock
	budget   Budget
	timer    Timer
	done     chan struct{}
	expired  bool
	stopped  bool
	onExpire func(time.Time)
}

func NewController(clock Clock, budget Budget, onExpire func(time.Time)) *Controller {
	if clock == nil {
		clock = RealClock{}
	}
	c := &Controller{clock: clock, budget: budget, done: make(chan struct{}), onExpire: onExpire}
	if !budget.HasDeadline() {
		return c
	}
	d := budget.Deadline.Sub(clock.Now())
	if d < 0 {
		d = 0
	}
	c.timer = clock.NewTimer(d)
	go c.wait()
	return c
}

func (c *Controller) wait() {
	at, ok := <-c.timer.C()
	if !ok {
		return
	}
	c.mu.Lock()
	if c.stopped || c.expired {
		c.mu.Unlock()
		return
	}
	c.expired = true
	close(c.done)
	fn := c.onExpire
	c.mu.Unlock()
	if fn != nil {
		fn(at)
	}
}

func (c *Controller) Done() <-chan struct{} { return c.done }

func (c *Controller) Stop() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.expired {
		return false
	}
	c.stopped = true
	if c.timer == nil {
		return true
	}
	return c.timer.Stop()
}

func (c *Controller) Expired() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.expired
}

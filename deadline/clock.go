package deadline

import (
	"sort"
	"sync"
	"time"
)

type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

type Clock interface {
	Now() time.Time
	NewTimer(time.Duration) Timer
}

type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }
func (RealClock) NewTimer(d time.Duration) Timer {
	return realTimer{time.NewTimer(d)}
}

type realTimer struct{ *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.Timer.C }

// ManualClock provides deterministic timing without sleeping.
type ManualClock struct {
	mu     sync.Mutex
	now    time.Time
	nextID uint64
	timers map[uint64]*manualTimer
}

type manualTimer struct {
	clock     *ManualClock
	id        uint64
	at        time.Time
	ch        chan time.Time
	stopped   bool
	delivered bool
}

func NewManualClock(start time.Time) *ManualClock {
	return &ManualClock{now: start, timers: make(map[uint64]*manualTimer)}
}

func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *ManualClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d < 0 {
		d = 0
	}
	c.nextID++
	t := &manualTimer{clock: c, id: c.nextID, at: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers[t.id] = t
	if d == 0 {
		t.delivered = true
		t.ch <- c.now
	}
	return t
}

func (t *manualTimer) C() <-chan time.Time { return t.ch }

func (t *manualTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.stopped || t.delivered {
		return false
	}
	t.stopped = true
	delete(t.clock.timers, t.id)
	return true
}

func (c *ManualClock) Advance(d time.Duration) {
	if d < 0 {
		panic("deadline: manual clock cannot move backwards")
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	var ready []*manualTimer
	for _, timer := range c.timers {
		if !timer.stopped && !timer.delivered && !timer.at.After(c.now) {
			ready = append(ready, timer)
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		if ready[i].at.Equal(ready[j].at) {
			return ready[i].id < ready[j].id
		}
		return ready[i].at.Before(ready[j].at)
	})
	for _, timer := range ready {
		timer.delivered = true
		delete(c.timers, timer.id)
		timer.ch <- timer.at
	}
	c.mu.Unlock()
}

func (c *ManualClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

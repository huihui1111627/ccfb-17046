package membernet

import (
	"context"
	"time"
)

// Clock abstracts time so the whole protocol can run on a simulated clock in
// tests and on wall time in real deployments.
type Clock interface {
	Now() time.Time
	// After schedules f to run once at t. The returned canceller is invoked
	// when the node shuts down or the wait is superseded.
	After(t time.Time, f func()) (cancel func())
}

// Transport delivers messages between nodes. The simulated implementation adds
// latency, loss and partitions; a real implementation would use UDP.
type Transport interface {
	Send(from, to string, msg *Message)
	// OnMessage registers the handler for messages addressed to id.
	OnMessage(id string, h func(from string, msg *Message))
}

// wallClock implements Clock with real goroutines/timers.
type wallClock struct{}

func NewWallClock() Clock { return wallClock{} }

func (wallClock) Now() time.Time { return time.Now() }

func (wallClock) After(t time.Time, f func()) func() {
	ctx, cancel := context.WithCancel(context.Background())
	d := time.Until(t)
	if d < 0 {
		d = 0
	}
	go func() {
		tm := time.NewTimer(d)
		defer tm.Stop()
		select {
		case <-ctx.Done():
		case <-tm.C:
			f()
		}
	}()
	return cancel
}

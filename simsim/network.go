// Package simsim runs many membernet.Node instances on one deterministic,
// single-threaded virtual clock over a simulated lossy network.
package simsim

import (
	"time"

	"membernet/membernet"
)

// eventKinds distinguish heap entries.
type eventKind uint8

const (
	evTimer  eventKind = iota // a Clock.After callback
	evPacket                  // a network delivery
)

type simEvent struct {
	at   time.Time
	seq  int64
	kind eventKind
	run  func()
}

type eventHeap []*simEvent

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at.Equal(h[j].at) {
		return h[i].seq < h[j].seq
	}
	return h[i].at.Before(h[j].at)
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*simEvent)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

// SimClock schedules timers onto the simulator heap. There are no goroutines
// in the protocol path, which makes runs bit-for-bit deterministic.
type SimClock struct {
	sim *Simulator
}

func (c *SimClock) Now() time.Time { return c.sim.now }

func (c *SimClock) After(t time.Time, f func()) func() {
	ev := &simEvent{at: t, kind: evTimer, run: f}
	c.sim.push(ev)
	return func() { c.sim.cancel(ev) }
}

// SimNetwork drops, delays and partitions messages.
type SimNetwork struct {
	sim *Simulator

	globalLoss float64
	nodeLoss   map[string]float64
	latencyMin time.Duration
	latencyMax time.Duration

	// partition[node] = group id; nodes in different groups cannot talk.
	partition map[string]int
}

func newSimNetwork(sim *Simulator) *SimNetwork {
	return &SimNetwork{
		sim:       sim,
		nodeLoss:  make(map[string]float64),
		partition: make(map[string]int),
	}
}

func (net *SimNetwork) Send(from, to string, msg *membernet.Message) {
	sim := net.sim
	if !sim.alive[from] || !sim.alive[to] {
		sim.dropped++
		return
	}
	if net.partition[from] != net.partition[to] {
		sim.dropped++
		return
	}
	loss := net.globalLoss
	if l, ok := net.nodeLoss[from]; ok && l > loss {
		loss = l
	}
	if l, ok := net.nodeLoss[to]; ok && l > loss {
		loss = l
	}
	if sim.rng.Float64() < loss {
		sim.dropped++
		return
	}
	span := float64(net.latencyMax - net.latencyMin)
	d := net.latencyMin
	if span > 0 {
		d += time.Duration(sim.rng.Float64() * span)
	}
	payload := *msg // copy; nodes must not mutate delivered messages
	sim.push(&simEvent{
		at:   sim.now.Add(d),
		kind: evPacket,
		run: func() {
			if !sim.alive[to] {
				sim.dropped++
				return
			}
			sim.delivered++
			h := sim.handlers[to]
			if h != nil {
				h(from, &payload)
			}
		},
	})
}

func (net *SimNetwork) OnMessage(id string, h func(string, *membernet.Message)) {
	net.sim.handlers[id] = h
}

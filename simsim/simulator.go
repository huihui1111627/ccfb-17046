package simsim

import (
	"container/heap"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"membernet/membernet"
)

// ChangeRecord is one observed membership transition, kept for the web UI.
type ChangeRecord struct {
	AtMs        int64           `json:"atMs"`
	Observer    string          `json:"observer"`
	Member      string          `json:"member"`
	Old         membernet.State `json:"old"`
	New         membernet.State `json:"new"`
	Incarnation uint64          `json:"incarnation"`
}

// Simulator owns the virtual clock, network and all protocol nodes.
type Simulator struct {
	// stepLock serializes virtual-clock advancement (Run/Step) so a pacing
	// loop and a scenario script cannot process events concurrently. The
	// read-write mu below guards data snapshots against those advances.
	stepLock sync.Mutex
	mu       sync.RWMutex // guards against a concurrent HTTP server
	rng      *rand.Rand
	now      time.Time
	t0       time.Time

	events    eventHeap
	seq       int64
	cancelled map[*simEvent]bool

	net      *SimNetwork
	nodes    map[string]*membernet.Node
	nodeSeed map[string]int64
	alive    map[string]bool
	handlers map[string]func(string, *membernet.Message)

	changes            []ChangeRecord
	dropped, delivered uint64

	tracker *propagationTracker

	// per-second traffic samples (logical seconds)
	traffic     []TrafficSample
	curSec      int64
	prevSent    uint64
	prevRecv    uint64
	prevDropped uint64

	cfg *membernet.Config
}

// TrafficSample aggregates sent/received messages in one logical second.
type TrafficSample struct {
	Second  int64 `json:"second"`
	Sent    int64 `json:"sent"`
	Recv    int64 `json:"recv"`
	Dropped int64 `json:"dropped"`
	Alive   int   `json:"alive"`
}

// New builds an empty simulator. seed makes every subsequent decision
// (loss, latency, shuffle, scheduling tie-breaks) reproducible.
func New(seed int64, cfg *membernet.Config) *Simulator {
	if cfg == nil {
		cfg = membernet.DefaultConfig()
	}
	s := &Simulator{
		rng:       rand.New(rand.NewSource(seed)),
		now:       time.Unix(1_700_000_000, 0),
		cancelled: make(map[*simEvent]bool),
		nodes:     make(map[string]*membernet.Node),
		nodeSeed:  make(map[string]int64),
		alive:     make(map[string]bool),
		handlers:  make(map[string]func(string, *membernet.Message)),
		cfg:       cfg,
	}
	s.t0 = s.now
	s.net = newSimNetwork(s)
	s.tracker = newPropagationTracker(s)
	return s
}

// Config exposes the protocol configuration in use.
func (s *Simulator) Config() *membernet.Config { return s.cfg }

// Network exposes loss/latency/partition controls.
func (s *Simulator) Network() *SimNetwork { return s.net }

func (s *Simulator) push(ev *simEvent) {
	s.seq++
	ev.seq = s.seq
	heap.Push(&s.events, ev)
}

func (s *Simulator) cancel(ev *simEvent) {
	s.mu.Lock()
	s.cancelled[ev] = true
	s.mu.Unlock()
}

// AddNode creates and starts one node. If bootstrap != "" it joins through
// that contact (requirement 8); the first node is started with "".
func (s *Simulator) AddNode(id, bootstrap string) {
	s.mu.Lock()
	seed := s.rng.Int63()
	s.mu.Unlock()
	rng := rand.New(rand.NewSource(seed))
	n := membernet.NewNode(id, "sim://"+id, s.cfg, &SimClock{sim: s}, s.net, rng)
	n.OnChange(func(e membernet.ChangeEvent) {
		s.mu.Lock()
		s.tracker.observe(e)
		s.changes = append(s.changes, ChangeRecord{
			AtMs: e.At.Sub(s.t0).Milliseconds(), Observer: e.NodeID, Member: e.MemberID,
			Old: e.OldState, New: e.NewState, Incarnation: e.Incarnation,
		})
		if len(s.changes) > 4000 {
			s.changes = s.changes[len(s.changes)-4000:]
		}
		s.mu.Unlock()
	})
	s.mu.Lock()
	s.nodes[id] = n
	s.nodeSeed[id] = seed
	s.alive[id] = true
	s.mu.Unlock()
	n.Start(bootstrap)
}

// AddNodes brings up n nodes. The first node is the seed; every later node
// joins through that single seed contact, which is the only existing member it
// knows (requirement 8). A shared reachable seed also prevents the member
// knowledge graph from fragmenting into closed cliques during cold start.
func (s *Simulator) AddNodes(n int, prefix string) {
	existing := s.NodeIDs()
	seed := ""
	if len(existing) > 0 {
		seed = existing[0]
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("%s%03d", prefix, i+1)
		if seed == "" {
			s.AddNode(id, "")
			seed = id
			continue
		}
		s.AddNode(id, seed)
	}
}

// Kill stops a node (its process dies; state is retained for Restart).
func (s *Simulator) Kill(id string) {
	s.mu.RLock()
	n := s.nodes[id]
	s.mu.RUnlock()
	if n != nil && n.IsAlive() {
		n.Shutdown()
		s.mu.Lock()
		s.alive[id] = false
		s.mu.Unlock()
	}
}

// Restart revives a killed node.
func (s *Simulator) Restart(id string) {
	s.mu.RLock()
	n := s.nodes[id]
	s.mu.RUnlock()
	if n != nil && !n.IsAlive() {
		n.Restart()
		s.mu.Lock()
		s.alive[id] = true
		s.mu.Unlock()
	}
}

// SetGlobalLoss sets the cluster-wide independent packet loss probability.
func (s *Simulator) SetGlobalLoss(p float64) { s.net.globalLoss = clamp01(p) }

// SetNodeLoss pins one node's loss floor (requirement: single-node high loss).
func (s *Simulator) SetNodeLoss(id string, p float64) { s.net.nodeLoss[id] = clamp01(p) }

// SetLatency sets the uniform latency range applied to delivered packets.
func (s *Simulator) SetLatency(min, max time.Duration) {
	s.net.latencyMin, s.net.latencyMax = min, max
}

// Partition puts nodes into groups; traffic only flows within a group.
// Passing groups nil clears the partition.
func (s *Simulator) Partition(groups map[string]int) {
	s.net.partition = groups
}

// Heal clears any partition.
func (s *Simulator) Heal() { s.net.partition = map[string]int{} }

func clamp01(p float64) float64 {
	if p < 0 {
		return 0
	}
	if p > 1 {
		return 1
	}
	return p
}

// Run advances the virtual clock until all events before t are processed.
func (s *Simulator) Run(t time.Duration) {
	s.stepLock.Lock()
	defer s.stepLock.Unlock()
	deadline := s.now.Add(t)
	for {
		s.mu.Lock()
		if len(s.events) == 0 {
			s.now = deadline
			s.mu.Unlock()
			return
		}
		ev := s.events[0]
		if ev.at.After(deadline) {
			s.now = deadline
			s.mu.Unlock()
			return
		}
		heap.Pop(&s.events)
		if s.cancelled[ev] {
			delete(s.cancelled, ev)
			s.mu.Unlock()
			continue
		}
		s.now = ev.at
		s.sampleTraffic()
		f := ev.run
		s.mu.Unlock()
		f()
	}
}

func (s *Simulator) sampleTraffic() {
	sec := int64(s.now.Sub(s.t0) / time.Second)
	for s.curSec < sec {
		sent, recv := s.totalCounters()
		s.traffic = append(s.traffic, TrafficSample{
			Second:  s.curSec,
			Sent:    int64(sent - s.prevSent),
			Recv:    int64(recv - s.prevRecv),
			Dropped: int64(s.dropped - s.prevDropped),
			Alive:   s.aliveCount(),
		})
		s.prevSent, s.prevRecv, s.prevDropped = sent, recv, s.dropped
		if len(s.traffic) > 600 {
			s.traffic = s.traffic[len(s.traffic)-600:]
		}
		s.curSec++
	}
}

func (s *Simulator) totalCounters() (sent, recv uint64) {
	for _, n := range s.nodes {
		v := n.Snapshot()
		sent += v.Counters.Sent
		recv += v.Counters.Recv
	}
	return
}

// Step advances the clock by one event (used by the web server's pacing loop).
func (s *Simulator) Step() (more bool) {
	s.stepLock.Lock()
	defer s.stepLock.Unlock()
	s.mu.Lock()
	if len(s.events) == 0 {
		s.mu.Unlock()
		return false
	}
	ev := s.events[0]
	heap.Pop(&s.events)
	if s.cancelled[ev] {
		delete(s.cancelled, ev)
		s.mu.Unlock()
		return true
	}
	s.now = ev.at
	s.sampleTraffic()
	f := ev.run
	s.mu.Unlock()
	f()
	return true
}

func (s *Simulator) aliveCount() int {
	c := 0
	for _, a := range s.alive {
		if a {
			c++
		}
	}
	return c
}

// Now returns the virtual clock time.
func (s *Simulator) Now() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.now
}

// Elapsed returns simulation time since startup.
func (s *Simulator) Elapsed() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.now.Sub(s.t0)
}

// NodeIDs returns sorted node identifiers.
func (s *Simulator) NodeIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	return sortedStrings(ids)
}

// IsNodeAlive reports whether the node process is running.
func (s *Simulator) IsNodeAlive(id string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.alive[id]
}

// Snapshot returns every node's local member view plus global statistics.
func (s *Simulator) Snapshot() map[string]membernet.NodeView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]membernet.NodeView, len(s.nodes))
	for id, n := range s.nodes {
		out[id] = n.Snapshot()
	}
	return out
}

// Changes returns the recent transition log.
func (s *Simulator) Changes() []ChangeRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make([]ChangeRecord, len(s.changes))
	copy(cp, s.changes)
	return cp
}

// Traffic returns per-second traffic samples.
func (s *Simulator) Traffic() []TrafficSample {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := make([]TrafficSample, len(s.traffic))
	copy(cp, s.traffic)
	return cp
}

// NetworkStats returns cumulative delivery counters.
func (s *Simulator) NetworkStats() (delivered, dropped uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.delivered, s.dropped
}

// RNG exposes the shared RNG for scenario scripts (deterministic).
func (s *Simulator) RNG() *rand.Rand { return s.rng }

func sortedStrings(in []string) []string {
	for i := 1; i < len(in); i++ {
		for j := i; j > 0 && in[j-1] > in[j]; j-- {
			in[j-1], in[j] = in[j], in[j-1]
		}
	}
	return in
}

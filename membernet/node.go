package membernet

import (
	"math/rand"
	"sort"
	"sync"
	"time"
)

// ChangeEvent is emitted whenever the local view of a member changes state.
type ChangeEvent struct {
	NodeID      string // observer
	MemberID    string // subject
	OldState    State
	NewState    State
	Incarnation uint64
	At          time.Time
}

// Counters holds per-node protocol counters exposed to the web UI and tests.
type Counters struct {
	Sent               uint64 `json:"sent"`
	Recv               uint64 `json:"recv"`
	GossipCarried      uint64 `json:"gossipCarried"`
	SuspectTransitions uint64 `json:"suspectTransitions"`
	DeadTransitions    uint64 `json:"deadTransitions"`
	Refutations        uint64 `json:"refutations"`
	IndirectProbes     uint64 `json:"indirectProbes"`
}

type gossipEntry struct {
	item      GossipItem
	remaining int
	expires   time.Time
}

type indWait struct {
	originator string
	target     string
	deadline   time.Time
	gotAck     bool
	targetInc  uint64
	cancel     func()
}

type probeState struct {
	target        string
	phase         probePhase
	directUntil   time.Time
	indirectUntil time.Time
	helpers       map[string]bool
	helperAcked   map[string]bool
	directAck     bool
	anyAck        bool
}

type probePhase uint8

const (
	phaseDirect probePhase = iota
	phaseIndirect
	phaseDone
)

// Node is one protocol instance (one relay station).
type Node struct {
	mu        sync.Mutex
	id        string
	addr      string
	cfg       *Config
	clock     Clock
	transport Transport
	rng       *rand.Rand
	onChange  func(ChangeEvent)

	members map[string]*Member
	ids     []string // refreshed lazily, kept sorted

	buffer []*gossipEntry

	probe      *probeState
	indirect   map[string]*indWait // key: originator|target
	syncCursor int
	round      int

	// smoothed estimate of "a probe round to a live node fails" probability.
	lossEWMA float64
	rttEWMA  time.Duration

	history   map[string][]time.Time
	flapUntil map[string]time.Time

	joinTarget string
	joinTries  int

	counters   Counters
	alive      bool
	started    time.Time
	stopped    bool
	tickCancel func()
}

// NewNode creates a protocol instance. The rng is injected so simulations are
// fully deterministic; pass nil only in wall-clock deployments.
func NewNode(id, addr string, cfg *Config, clock Clock, tr Transport, rng *rand.Rand) *Node {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	if rng == nil {
		rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	n := &Node{
		id:        id,
		addr:      addr,
		cfg:       cfg,
		clock:     clock,
		transport: tr,
		rng:       rng,
		members:   make(map[string]*Member),
		indirect:  make(map[string]*indWait),
		history:   make(map[string][]time.Time),
		flapUntil: make(map[string]time.Time),
		lossEWMA:  0.05,
		rttEWMA:   cfg.ProbeInterval / 4,
	}
	tr.OnMessage(id, n.handle)
	return n
}

// OnChange registers the state-change observer (used by the simulator).
func (n *Node) OnChange(f func(ChangeEvent)) {
	n.mu.Lock()
	n.onChange = f
	n.mu.Unlock()
}

// ID returns the node identifier.
func (n *Node) ID() string { return n.id }

// Start joins via bootstrap ("" means seed/standalone cluster start) and runs.
func (n *Node) Start(bootstrap string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = false
	n.alive = true
	n.started = n.clock.Now()
	n.members[n.id] = &Member{
		ID: n.id, Addr: n.addr, Incarnation: 1, State: StateAlive,
		lastStateChange: n.started,
	}
	n.rebuildIDs()
	// Announce ourselves: this is what lets a bootstrap contact hand the new
	// node's identity to the whole cluster via ordinary piggybacked gossip.
	n.enqueue(GossipItem{
		ID: n.id, Addr: n.addr, Incarnation: 1,
		State: StateAlive,
	}, n.cfg.GossipRetransmits)
	n.joinTarget = bootstrap
	n.joinTries = 0
	n.scheduleTick(n.cfg.ProbeInterval)
}

// Shutdown marks the node stopped (simulated kill). It stops all timers but
// keeps its state, so Restart can bring the same identity back.
func (n *Node) Shutdown() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = true
	n.alive = false
	n.cancelTimers()
}

// Restart brings a killed node back. Its incarnation is reconciled with the
// rest of the cluster through the normal header/gossip rules: peers still
// holding a higher incarnation force it to bump above theirs.
func (n *Node) Restart() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = false
	n.alive = true
	n.cancelTimers()
	n.probe = nil
	n.indirect = make(map[string]*indWait)
	// Forget dead/suspect peers conservatively? No — keep the view; gossip
	// ordering reconciles every disagreement. Re-announce self.
	self := n.members[n.id]
	if self == nil {
		self = &Member{ID: n.id, Addr: n.addr, State: StateUnknown}
		n.members[n.id] = self
	}
	// A restart is a new life: bump incarnation so stale suspect/dead views
	// (same incarnation, higher state rank) yield to this alive announcement.
	self.Incarnation++
	self.State = StateAlive
	self.probeFailures = 0
	self.suspectDeadline = time.Time{}
	n.rebuildIDs()
	n.enqueue(GossipItem{
		ID: n.id, Addr: n.addr, Incarnation: self.Incarnation,
		State: StateAlive, Flapping: self.Flapping,
	}, n.cfg.GossipRetransmits)
	n.scheduleTick(n.cfg.ProbeInterval / 4)
}

func (n *Node) cancelTimers() {
	if n.tickCancel != nil {
		n.tickCancel()
		n.tickCancel = nil
	}
	for _, w := range n.indirect {
		if w.cancel != nil {
			w.cancel()
		}
	}
}

func (n *Node) scheduleTick(d time.Duration) {
	if n.stopped {
		return
	}
	at := n.clock.Now().Add(d)
	n.tickCancel = n.clock.After(at, n.tick)
}

// --------------------------------------------------------------------------- //
//  Periodic tick: suspicion expiry, flap holdoff, gossip GC, probe rounds.
// --------------------------------------------------------------------------- //

func (n *Node) tick() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	now := n.clock.Now()
	n.round++

	// Expire suspicions whose adaptive deadline has passed -> declare dead.
	// A suspicion learned only through gossip is not promoted to dead until
	// this observer has independently failed to reach the member, so a single
	// node's bad link cannot make the whole healthy cluster condemn a live
	// member. Such unconfirmed suspicions keep waiting (and re-probing).
	for _, m := range n.members {
		if m.ID == n.id || m.State != StateSuspect {
			continue
		}
		if m.suspectDeadline.IsZero() || now.Before(m.suspectDeadline) {
			continue
		}
		if !m.locallyProbed || m.probeFailures < n.cfg.SuspectConfirmRounds {
			// Extend the window and keep the member suspect; the rotating
			// probe selection will reach it and confirm or clear the verdict.
			loss := m.failRate
			if loss < n.lossEWMA {
				loss = n.lossEWMA
			}
			rounds := SuspicionRounds(n.cfg, len(n.members), loss)
			m.suspectDeadline = now.Add(time.Duration(rounds) * n.cfg.ProbeInterval)
			continue
		}
		n.transition(m, StateDead, m.Incarnation, m.Flapping)
		m.probeFailures = 0
	}

	// Clear flap labels after a quiet holdoff period.
	for id, until := range n.flapUntil {
		if now.After(until) {
			if m := n.members[id]; m != nil && m.Flapping && n.quietSince(id, now) {
				m.Flapping = false
				n.enqueue(GossipItem{
					ID: id, Addr: m.Addr, Incarnation: m.Incarnation,
					State: m.State, Flapping: false,
				}, n.cfg.GossipRetransmits)
			}
			delete(n.flapUntil, id)
		}
	}

	// Reap dead members whose retention window has elapsed, keeping member
	// tables bounded across long runs. A returning node is re-learned through
	// the join/anti-entropy path with a fresh incarnation.
	if n.cfg.DeadRetain > 0 {
		for id, m := range n.members {
			if id == n.id || m.State != StateDead {
				continue
			}
			if now.Sub(m.lastStateChange) > n.cfg.DeadRetain {
				delete(n.members, id)
				delete(n.history, id)
				delete(n.flapUntil, id)
				n.rebuildIDs()
			}
		}
	}

	// Garbage-collect exhausted/expired gossip entries.
	kept := n.buffer[:0]
	for _, e := range n.buffer {
		if e.remaining > 0 && (e.expires.IsZero() || now.Before(e.expires)) {
			kept = append(kept, e)
		}
	}
	n.buffer = kept

	// Advance the in-flight probe through its direct/indirect phases. The
	// single periodic tick drives all phase changes, so there is exactly one
	// timer per node and no cross-cancellation to get wrong.
	if n.probe != nil {
		n.advanceProbe(now)
	}
	if n.probe == nil {
		n.startProbe(now)
	}
	n.scheduleTick(n.cfg.ProbeInterval)
	n.mu.Unlock()
}

func (n *Node) quietSince(id string, now time.Time) bool {
	for _, t := range n.history[id] {
		if now.Sub(t) < n.cfg.FlapHoldoff {
			return false
		}
	}
	if m := n.members[id]; m != nil {
		for _, t := range m.restartTimes {
			if now.Sub(t) < n.cfg.FlapHoldoff {
				return false
			}
		}
	}
	return true
}

// --------------------------------------------------------------------------- //
//  Probe round: direct ping, then k indirect helpers, then suspicion.
// --------------------------------------------------------------------------- //

func (n *Node) startProbe(now time.Time) {
	// Bootstrap phase: keep poking the join contact until we learn the view.
	if n.joinTarget != "" {
		if n.joinTries >= 20 || len(n.members) > 1 {
			n.joinTarget = ""
		} else {
			n.joinTries++
			n.joinPing(n.joinTarget)
			return
		}
	}

	target := n.pickTarget()
	if target == "" {
		return
	}
	ps := &probeState{
		target:        target,
		phase:         phaseDirect,
		directUntil:   now.Add(n.directTimeout()),
		indirectUntil: now.Add(n.directTimeout() + n.cfg.IndirectTimeout),
		helpers:       map[string]bool{},
		helperAcked:   map[string]bool{},
	}
	n.probe = ps
	n.send(target, n.baseMessage(MsgPing, target))
}

// advanceProbe moves the in-flight probe through its phases purely from the
// virtual clock, so timing is deterministic and independent of timer churn.
func (n *Node) advanceProbe(now time.Time) {
	p := n.probe
	if p == nil {
		return
	}
	switch p.phase {
	case phaseDirect:
		if p.anyAck {
			n.finishProbe(true)
			return
		}
		if !now.Before(p.directUntil) {
			// Direct ack missed: ask k helpers before suspecting anything.
			p.phase = phaseIndirect
			helpers := n.pickHelpers(p.target, n.cfg.IndirectChecks)
			for _, h := range helpers {
				p.helpers[h] = false
				n.counters.IndirectProbes++
				n.send(h, n.baseMessage(MsgIndirectPing, p.target))
			}
		}
	case phaseIndirect:
		if p.anyAck {
			n.finishProbe(true)
			return
		}
		if !now.Before(p.indirectUntil) {
			n.finishProbe(false)
		}
	case phaseDone:
		n.probe = nil
	}
}

func (n *Node) finishProbe(success bool) {
	p := n.probe
	if p == nil {
		return
	}
	target := p.target
	m := n.members[target]
	n.probe = nil

	const alpha = 0.25
	if success {
		n.lossEWMA = n.lossEWMA * (1 - alpha)
		if m != nil {
			m.locallyProbed = true
			m.probeFailures = 0
			m.failRate = m.failRate * (1 - alpha)
		}
	} else {
		n.lossEWMA = n.lossEWMA*(1-alpha) + alpha
		if m != nil {
			m.locallyProbed = true
			m.probeFailures++
			m.failRate = m.failRate*(1-alpha) + alpha
			need := 1
			if m.Flapping {
				need = n.cfg.FlapProbeFails
			}
			// Only enter suspicion after direct + all helpers failed, and
			// flapping nodes get extra consecutive-failure patience.
			if m.State == StateAlive && m.probeFailures >= need {
				n.beginSuspect(m)
			}
		}
	}
}

// joinPing sends a bootstrap ping flagged JoinReq so the contact replies once
// with its complete member list (one-time O(N) transfer, requirement 8).
func (n *Node) joinPing(contact string) {
	msg := n.baseMessage(MsgPing, contact)
	msg.JoinReq = true
	n.send(contact, msg)
}

func (n *Node) directTimeout() time.Duration {
	d := time.Duration(float64(n.rttEWMA) * n.cfg.ACKTimeoutMultiplier)
	min := n.cfg.ProbeInterval / 10
	if d < min {
		d = min
	}
	if d > n.cfg.IndirectTimeout {
		d = n.cfg.IndirectTimeout
	}
	return d
}

// pickTarget rotates through the member list. Most rounds probe a live/suspect
// member; every DeadProbePeriod rounds one dead member is re-probed so healed
// partitions and restarted nodes are rediscovered at O(1) cost per round.
// pickTarget chooses one member to probe this round. Selection is randomized
// (the standard SWIM choice) rather than a shared rotating cursor: with an
// identical sorted member list on every node, synchronized cursors would make
// the whole cluster probe the same target each round, leaving every other
// member unchecked for ~N rounds. Random selection spreads the constant
// per-node probe load uniformly, so each member is probed by about one peer
// per round regardless of cluster size. Dead members are still re-probed
// periodically so restarts and partition heal are rediscovered.
func (n *Node) pickTarget() string {
	var alive, dead, suspect []string
	for _, id := range n.ids {
		if id == n.id {
			continue
		}
		m := n.members[id]
		switch m.State {
		case StateDead:
			dead = append(dead, id)
		case StateSuspect:
			suspect = append(suspect, id)
		default:
			alive = append(alive, id)
		}
	}
	if len(alive) == 0 && len(dead) == 0 && len(suspect) == 0 {
		return ""
	}
	// A member we currently suspect is re-probed with priority so the local
	// confirmation (or a refutation) happens in a few consecutive rounds
	// instead of waiting ~N rounds for random selection to come back to it.
	// This keeps the strict local-confirmation gate cheap.
	if len(suspect) > 0 {
		return suspect[n.rng.Intn(len(suspect))]
	}
	// Dead members are only re-probed on a sparse schedule (one per
	// DeadProbePeriod rounds) so a restarted or partition-healed node is
	// rediscovered at O(1) cost without flooding a genuinely dead node.
	if len(dead) > 0 && n.round > 0 && n.round%n.cfg.DeadProbePeriod == 0 {
		return dead[n.rng.Intn(len(dead))]
	}
	if len(alive) == 0 {
		return ""
	}
	return alive[n.rng.Intn(len(alive))]
}

// pickHelpers chooses k random non-dead peers to relay an indirect probe.
func (n *Node) pickHelpers(target string, k int) []string {
	var pool []string
	for _, id := range n.ids {
		if id == n.id || id == target {
			continue
		}
		if m := n.members[id]; m != nil && m.State != StateDead {
			pool = append(pool, id)
		}
	}
	n.rng.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
	if len(pool) > k {
		pool = pool[:k]
	}
	return pool
}

func (n *Node) beginSuspect(m *Member) {
	// Patience is driven by THIS member's observed failure rate, not the
	// observer's global link quality: a hard-to-reach but live node earns a
	// long suspicion window, while a cleanly-dead node on a healthy link is
	// declared dead quickly.
	loss := m.failRate
	if loss < n.lossEWMA {
		loss = n.lossEWMA
	}
	rounds := SuspicionRounds(n.cfg, len(n.members), loss)
	n.transition(m, StateSuspect, m.Incarnation, m.Flapping)
	m.suspectDeadline = n.clock.Now().Add(time.Duration(rounds) * n.cfg.ProbeInterval)
}

// clusterLoss returns the estimated probability that one probe round fails to
// reach a genuinely live node, used when no per-target estimate exists yet.
func (n *Node) clusterLoss() float64 {
	return n.lossEWMA
}

// --------------------------------------------------------------------------- //
//  Message handling
// --------------------------------------------------------------------------- //

func (n *Node) handle(from string, msg *Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	n.counters.Recv++

	// Reconcile the sender from the message header even if its gossip items
	// have already been fully retransmitted elsewhere.
	n.reconcileHeader(from, msg.FromInc, msg.FromState)
	// The sender's view of the message target (lets a wrongly-dead target
	// refute immediately on a direct or indirect ping).
	if msg.Target == n.id && msg.TargetInc > 0 {
		n.refuteIfNeeded(msg.TargetInc, msg.TargetState)
	}
	n.mergeGossip(msg.Gossip)
	n.mergeGossip(msg.SyncMembers)
	n.mergeGossip(msg.FullSync)

	switch msg.Type {
	case MsgPing:
		// Direct ping (possibly forwarded by a helper). Acknowledge; if
		// forwarded, the ack is converted to an indirect ack when the helper
		// wait expires.
		if msg.IndirectFor != "" {
			n.startIndirectWait(msg.IndirectFor, from)
		}
		ack := n.baseMessage(MsgAck, from)
		ack.IndirectFor = msg.IndirectFor
		if msg.JoinReq {
			// One-time full member-list handoff for a joining node.
			for _, id := range n.ids {
				m := n.members[id]
				if m.State == StateDead {
					continue
				}
				ack.JoinMembers = append(ack.JoinMembers, GossipItem{
					ID: m.ID, Addr: m.Addr, Incarnation: m.Incarnation,
					State: m.State, Flapping: m.Flapping,
				})
			}
		}
		n.send(from, ack)
	case MsgAck:
		if msg.JoinReq && len(msg.JoinMembers) > 0 {
			n.mergeGossip(msg.JoinMembers)
			n.joinTarget = ""
		}
		n.onAck(from, msg)
	case MsgIndirectPing:
		// Originator asks us (helper) to probe Target.
		if n.startIndirectWait(from, msg.Target) != nil {
			ping := n.baseMessage(MsgPing, msg.Target)
			ping.IndirectFor = from
			n.send(msg.Target, ping)
		}
	case MsgIndirectAck:
		n.onIndirectAck(from, msg)
	}
}

func (n *Node) onAck(from string, msg *Message) {
	// Ack may answer our own probe and/or a forwarded indirect probe.
	if n.probe != nil && n.probe.target == from {
		n.probe.directAck = true
		n.probe.anyAck = true
		n.updateRTT()
	}
	// A direct response proves the sender is reachable right now. If we held
	// it in suspect at a compatible incarnation, reinstate it locally and
	// spread the recovery on ordinary gossip.
	if m := n.members[from]; m != nil && m.State == StateSuspect &&
		msg.FromInc >= m.Incarnation {
		n.reinstate(m, msg.FromInc)
	}
	if forID := msg.IndirectFor; forID != "" {
		key := forID + "|" + from
		if w := n.indirect[key]; w != nil {
			w.gotAck = true
			w.targetInc = msg.FromInc
		}
	}
}

// reinstate moves a locally-suspect member back to alive after direct proof
// of reachability, and gossips the recovery piggybacked on normal traffic.
func (n *Node) reinstate(m *Member, inc uint64) {
	if inc > m.Incarnation {
		m.Incarnation = inc
	}
	m.State = StateAlive
	m.probeFailures = 0
	m.suspectDeadline = time.Time{}
	m.lastStateChange = n.clock.Now()
	n.emitChange(m.ID, StateSuspect, StateAlive, m.Incarnation)
	n.enqueue(GossipItem{
		ID: m.ID, Addr: m.Addr, Incarnation: m.Incarnation,
		State: StateAlive, Flapping: m.Flapping,
	}, n.cfg.GossipRetransmits)
}

func (n *Node) onIndirectAck(helper string, msg *Message) {
	if n.probe == nil || n.probe.target != msg.Target {
		return
	}
	n.probe.helperAcked[helper] = true
	// Only a positive acknowledgement from a helper proves the target is
	// alive. A negative (helper also failed to reach it) verdict must not
	// cancel the failure path.
	if msg.TargetState != StateAlive {
		return
	}
	n.probe.anyAck = true
	if m := n.members[msg.Target]; m != nil && msg.TargetInc > 0 {
		if m.State == StateSuspect || m.State == StateDead {
			n.reinstate(m, msg.TargetInc)
		} else {
			n.adopt(GossipItem{
				ID: msg.Target, Addr: m.Addr, Incarnation: msg.TargetInc,
				State: StateAlive, Flapping: m.Flapping,
			})
		}
	}
	n.updateRTT()
}

func (n *Node) startIndirectWait(originator, target string) *indWait {
	if originator == "" || target == "" || target == n.id {
		return nil
	}
	key := originator + "|" + target
	if _, exists := n.indirect[key]; exists {
		return n.indirect[key]
	}
	w := &indWait{originator: originator, target: target, deadline: n.clock.Now().Add(n.cfg.IndirectTimeout)}
	n.indirect[key] = w
	w.cancel = n.clock.After(w.deadline, func() { n.finishIndirect(key) })
	return w
}

func (n *Node) finishIndirect(key string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	w := n.indirect[key]
	if w == nil {
		return
	}
	delete(n.indirect, key)
	ack := n.baseMessage(MsgIndirectAck, w.target)
	if w.gotAck {
		ack.TargetState = StateAlive
		ack.TargetInc = w.targetInc
	} else {
		ack.TargetState = StateDead
	}
	n.send(w.originator, ack)
}

func (n *Node) updateRTT() {
	// The simulated transport stamps send time into the RTT context via the
	// clock; without per-message timestamps we simply relax the EWMA toward
	// half an indirect timeout, which keeps direct waits conservative.
	target := n.cfg.IndirectTimeout / 2
	n.rttEWMA = (n.rttEWMA*3 + target) / 4
}

// --------------------------------------------------------------------------- //
//  Gossip: bounded piggybacking on every ordinary message.
// --------------------------------------------------------------------------- //

const gossipBufferCap = 256
const gossipTTL = 30 * time.Second

// enqueue adds a membership change to the local gossip buffer. Changes about
// flapping nodes get a small budget and coalesce, satisfying requirement 6.
func (n *Node) enqueue(item GossipItem, budget int) {
	item.remaining = budget
	for _, e := range n.buffer {
		if e.item.ID == item.ID && e.item.Incarnation == item.Incarnation && e.item.State == item.State {
			if e.remaining < budget {
				e.remaining = budget
			}
			e.item.Flapping = e.item.Flapping || item.Flapping
			return
		}
	}
	// Coalesce rapid flapper churn: replace an existing pending item for the
	// same flapping node instead of letting the buffer grow.
	if item.Flapping {
		for i, e := range n.buffer {
			if e.item.ID == item.ID {
				n.buffer[i] = &gossipEntry{
					item: item, remaining: n.cfg.FlapRetransmits,
					expires: n.clock.Now().Add(gossipTTL),
				}
				return
			}
		}
	}
	e := &gossipEntry{
		item: item, remaining: budget,
		expires: n.clock.Now().Add(gossipTTL),
	}
	n.buffer = append(n.buffer, e)
	cap := n.gossipCap()
	if len(n.buffer) > cap {
		// First reclaim fully-spent entries (common during a join storm),
		// then evict the entry with the smallest remaining budget.
		kept := n.buffer[:0]
		for _, old := range n.buffer {
			if old.remaining > 0 {
				kept = append(kept, old)
			}
		}
		n.buffer = kept
		if len(n.buffer) > cap {
			worst := 0
			for i := range n.buffer {
				if n.buffer[i].remaining < n.buffer[worst].remaining {
					worst = i
				}
			}
			n.buffer = append(n.buffer[:worst], n.buffer[worst+1:]...)
		}
	}
}

// gossipCap grows with cluster size so a join storm cannot evict fresh
// membership entries before they propagate. Steady-state buffer occupancy is
// bounded by change rate times retransmit budget, not by this cap.
func (n *Node) gossipCap() int {
	// Keep room for every member's entry plus a margin for transient changes;
	// alive entries are the long-lived backbone of the member view.
	c := 8 * len(n.members)
	if c < gossipBufferCap {
		c = gossipBufferCap
	}
	if c > 4096 {
		c = 4096
	}
	return c
}

// selectGossip returns up to cap items and spends one retransmit per pick.
// Selection is weighted toward items with the largest remaining budget so
// freshly enqueued changes spread through the whole cluster before aging out,
// while old items fade away — giving bounded, fast epidemic propagation.
func (n *Node) selectGossip(cap int) []GossipItem {
	if len(n.buffer) == 0 || cap <= 0 {
		return nil
	}
	used := make(map[int]bool, cap)
	var out []GossipItem
	for len(out) < cap {
		total := 0
		for i, e := range n.buffer {
			if e.remaining > 0 && !used[i] {
				total += e.remaining
			}
		}
		if total == 0 {
			break
		}
		pick := n.rng.Intn(total)
		chosen := -1
		for i, e := range n.buffer {
			if e.remaining <= 0 || used[i] {
				continue
			}
			pick -= e.remaining
			if pick < 0 {
				chosen = i
				break
			}
		}
		if chosen < 0 {
			break
		}
		used[chosen] = true
		e := n.buffer[chosen]
		out = append(out, e.item)
		e.remaining--
		n.counters.GossipCarried++
	}
	return out
}

func (n *Node) mergeGossip(items []GossipItem) {
	for _, it := range items {
		n.adopt(it)
	}
}

// adopt applies one gossiped membership item under incarnation/state ordering.
func (n *Node) adopt(it GossipItem) {
	if it.ID == "" {
		return
	}
	// Refutation path: news about ourselves.
	if it.ID == n.id {
		n.refuteIfNeeded(it.Incarnation, it.State)
		return
	}
	m, ok := n.members[it.ID]
	if !ok {
		m = &Member{ID: it.ID, Addr: it.Addr, State: StateUnknown, lastStateChange: n.clock.Now()}
		n.members[it.ID] = m
		n.rebuildIDs()
	}
	if !n.shouldAdopt(m, it) {
		// Flap labels propagate independently of the state/incarnation order.
		n.applyFlapLabel(it.ID, m, it.Flapping)
		return
	}
	old := m.State
	// A higher incarnation on an alive announcement means the member
	// restarted. Record it for flap detection before applying the new state.
	if it.Incarnation > m.Incarnation && it.State == StateAlive && m.Incarnation > 0 {
		n.noteRestart(it.ID, m)
	}
	m.Incarnation = it.Incarnation
	// Always fill in a missing address even when the state does not advance,
	// so header-created shells can never become permanent holes.
	if it.Addr != "" && m.Addr == "" {
		m.Addr = it.Addr
	}
	if it.State != StateUnknown {
		m.State = it.State
	}
	n.applyFlapLabel(it.ID, m, it.Flapping)
	n.recordTransition(it.ID, old, m.State)
	if old != m.State {
		m.lastStateChange = n.clock.Now()
		n.emitChange(it.ID, old, m.State, it.Incarnation)
		if m.State == StateSuspect {
			n.counters.SuspectTransitions++
			if old == StateAlive {
				// Use whatever this observer has measured about the target;
				// fall back to its own link quality with a conservative floor
				// so gossiped suspicions are not cut short by a healthy
				// observer's low local loss estimate.
				loss := m.failRate
				if loss < n.lossEWMA {
					loss = n.lossEWMA
				}
				rounds := SuspicionRounds(n.cfg, len(n.members), loss)
				m.suspectDeadline = n.clock.Now().Add(
					time.Duration(rounds) * n.cfg.ProbeInterval)
			}
		}
		if m.State == StateDead {
			n.counters.DeadTransitions++
			m.suspectDeadline = time.Time{}
		}
	}
	budget := n.cfg.GossipRetransmits
	if m.Flapping {
		budget = n.cfg.FlapRetransmits
	}
	n.enqueue(it, budget)
}

// shouldAdopt encodes the total ordering: higher incarnation wins; at equal
// incarnation the "deader" state wins (dead > suspect > alive). A local
// Unknown shell (header-only, no authoritative news yet) always accepts the
// first real state it is offered.
func (n *Node) shouldAdopt(m *Member, it GossipItem) bool {
	if m.State == StateUnknown && it.State != StateUnknown {
		return true
	}
	if it.Incarnation > m.Incarnation {
		return true
	}
	if it.Incarnation < m.Incarnation {
		return false
	}
	return stateRank(it.State) > stateRank(m.State)
}

func stateRank(s State) int {
	switch s {
	case StateAlive:
		return 1
	case StateSuspect:
		return 2
	case StateDead:
		return 3
	default:
		return 0
	}
}

// reconcileHeader applies sender identity carried in every message header.
func (n *Node) reconcileHeader(id string, inc uint64, state State) {
	if id == "" || id == n.id {
		if id == n.id {
			n.refuteIfNeeded(inc, state)
		}
		return
	}
	m, ok := n.members[id]
	if !ok {
		// Header-only news lacks an address; the gossip items will introduce
		// this node authoritatively. Ignore until then.
		return
	}
	n.adopt(GossipItem{ID: id, Addr: m.Addr, Incarnation: inc, State: state, Flapping: m.Flapping})
}

// refuteIfNeeded implements requirement 3: a live node that learns it is
// suspected/dead bumps its incarnation and re-announces itself alive. The
// refutation rides the same piggyback channel as the suspicion.
func (n *Node) refuteIfNeeded(remoteInc uint64, remoteState State) {
	self := n.members[n.id]
	if self == nil {
		return
	}
	bump := false
	if remoteInc > self.Incarnation {
		self.Incarnation = remoteInc
		bump = true
	} else if remoteInc == self.Incarnation && remoteState != StateAlive && remoteState != StateUnknown {
		bump = true
	}
	if !bump {
		return
	}
	self.Incarnation++
	self.State = StateAlive
	self.probeFailures = 0
	n.counters.Refutations++
	n.emitChange(n.id, StateSuspect, StateAlive, self.Incarnation)
	n.enqueue(GossipItem{
		ID: n.id, Addr: n.addr, Incarnation: self.Incarnation,
		State: StateAlive, Flapping: self.Flapping,
	}, n.cfg.GossipRetransmits)
}

// --------------------------------------------------------------------------- //
//  Flap detection (requirement 6)
// --------------------------------------------------------------------------- //

// applyFlapLabel applies a gossiped flap flag. Setting a label refreshes the
// local holdoff; clearing one is honored immediately and re-gossiped with a
// normal budget so the "stabilized" verdict propagates as reliably as the
// original "flapping" verdict.
func (n *Node) applyFlapLabel(id string, m *Member, flapping bool) {
	if flapping {
		if !m.Flapping {
			m.Flapping = true
		}
		n.flapUntil[id] = n.clock.Now().Add(n.cfg.FlapHoldoff)
		return
	}
	if m.Flapping {
		// Only clear if locally calm; an observer still seeing restarts keeps
		// its own label until its holdoff expires.
		if n.quietSince(id, n.clock.Now()) {
			m.Flapping = false
			delete(n.flapUntil, id)
			n.enqueue(GossipItem{
				ID: id, Addr: m.Addr, Incarnation: m.Incarnation,
				State: m.State, Flapping: false,
			}, n.cfg.GossipRetransmits)
		}
	}
}

// noteRestart records an incarnation increase (a real restart) for a member
// and classifies it as flapping when restarts recur within the flap window.
// Restart signals propagate immediately via gossip, unlike the slow
// alive->suspect->dead state path, so this catches fast battery-driven cycles.
func (n *Node) noteRestart(id string, m *Member) {
	now := n.clock.Now()
	m.restartTimes = append(m.restartTimes, now)
	cutoff := now.Add(-n.cfg.FlapWindow)
	kept := m.restartTimes[:0]
	for _, t := range m.restartTimes {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) > n.cfg.HistoryCap {
		kept = kept[len(kept)-n.cfg.HistoryCap:]
	}
	m.restartTimes = kept
	// FlapThreshold restarts within the window => flapping. A restart produces
	// one incarnation bump, so the threshold counts restart cycles directly.
	if !m.Flapping && len(kept) >= n.cfg.FlapThreshold {
		m.Flapping = true
		n.flapUntil[id] = now.Add(n.cfg.FlapHoldoff)
		n.enqueue(GossipItem{
			ID: id, Addr: m.Addr, Incarnation: m.Incarnation,
			State: m.State, Flapping: true,
		}, n.cfg.FlapRetransmits)
	}
}

func (n *Node) recordTransition(id string, old, new State) {
	if old == new || old == StateUnknown {
		return
	}
	now := n.clock.Now()
	h := n.history[id]
	h = append(h, now)
	cutoff := now.Add(-n.cfg.FlapWindow)
	kept := h[:0]
	for _, t := range h {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	if len(kept) > n.cfg.HistoryCap {
		kept = kept[len(kept)-n.cfg.HistoryCap:]
	}
	n.history[id] = kept
	if m := n.members[id]; m != nil && !m.Flapping && len(kept) >= n.cfg.FlapThreshold {
		m.Flapping = true
		n.flapUntil[id] = now.Add(n.cfg.FlapHoldoff)
		n.enqueue(GossipItem{
			ID: id, Addr: m.Addr, Incarnation: m.Incarnation,
			State: m.State, Flapping: true,
		}, n.cfg.FlapRetransmits)
	}
}

func (n *Node) transition(m *Member, newState State, inc uint64, flap bool) {
	old := m.State
	m.State = newState
	m.Incarnation = inc
	if old != newState {
		m.lastStateChange = n.clock.Now()
	}
	n.recordTransition(m.ID, old, newState)
	n.emitChange(m.ID, old, newState, inc)
	if newState == StateSuspect {
		n.counters.SuspectTransitions++
	}
	if newState == StateDead {
		n.counters.DeadTransitions++
	}
	budget := n.cfg.GossipRetransmits
	if flap {
		budget = n.cfg.FlapRetransmits
	}
	n.enqueue(GossipItem{
		ID: m.ID, Addr: m.Addr, Incarnation: inc,
		State: newState, Flapping: flap,
	}, budget)
}

func (n *Node) emitChange(memberID string, old, new State, inc uint64) {
	if n.onChange == nil || old == new {
		return
	}
	n.onChange(ChangeEvent{
		NodeID: n.id, MemberID: memberID, OldState: old, NewState: new,
		Incarnation: inc, At: n.clock.Now(),
	})
}

// --------------------------------------------------------------------------- //
//  Helpers
// --------------------------------------------------------------------------- //

func (n *Node) memberInc(id string) uint64 {
	if m := n.members[id]; m != nil {
		return m.Incarnation
	}
	return 0
}

func (n *Node) viewOf(id string) (uint64, State) {
	if m := n.members[id]; m != nil {
		return m.Incarnation, m.State
	}
	return 0, StateUnknown
}

func (n *Node) rebuildIDs() {
	ids := make([]string, 0, len(n.members))
	for id := range n.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	n.ids = ids
}

// syncSlice returns one rotating member-view entry for continuous
// anti-entropy. It rides every ordinary ping/ack at O(1) extra cost per
// message, so over N probe rounds each node has offered its whole view to
// every peer it contacts; a member missing from a receiver's view is thus
// rediscovered through normal probe traffic, never needing a broadcast.
func (n *Node) syncSlice() []GossipItem {
	if n.cfg.AntiEntropyPeriod <= 0 || len(n.ids) == 0 {
		return nil
	}
	// Only attach on the configured fraction of rounds to bound overhead.
	if n.cfg.AntiEntropyPeriod > 1 && n.round > 0 && n.round%n.cfg.AntiEntropyPeriod != 0 {
		return nil
	}
	size := n.cfg.AntiEntropySize
	if size <= 0 {
		size = 1
	}
	out := make([]GossipItem, 0, size)
	for steps := 0; len(out) < size && steps < len(n.ids); steps++ {
		id := n.ids[n.syncCursor%len(n.ids)]
		n.syncCursor++
		m := n.members[id]
		if m.State == StateDead {
			continue
		}
		out = append(out, GossipItem{
			ID: m.ID, Addr: m.Addr, Incarnation: m.Incarnation,
			State: m.State, Flapping: m.Flapping,
		})
	}
	return out
}

// fullView returns the member view for periodic full-state anti-entropy: all
// non-dead members plus a bounded number of recently-dead ones, so partition
// halves reconcile dead verdicts when they reconnect.
func (n *Node) fullView() []GossipItem {
	out := make([]GossipItem, 0, len(n.ids))
	deadIncluded := 0
	for _, id := range n.ids {
		m := n.members[id]
		if m.State == StateDead {
			if deadIncluded >= n.cfg.MaxDeadInSync {
				continue
			}
			if n.cfg.DeadRetain > 0 && n.clock.Now().Sub(m.lastStateChange) > n.cfg.DeadRetain {
				continue
			}
			deadIncluded++
		}
		out = append(out, GossipItem{
			ID: m.ID, Addr: m.Addr, Incarnation: m.Incarnation,
			State: m.State, Flapping: m.Flapping,
		})
	}
	return out
}

// baseMessage builds an envelope whose header carries this node's identity and
// whose body is filled with bounded piggybacked gossip.
func (n *Node) baseMessage(t MsgType, target string) *Message {
	self := n.members[n.id]
	inc, state := uint64(0), StateUnknown
	if self != nil {
		inc, state = self.Incarnation, self.State
	}
	tInc, tState := n.viewOf(target)
	msg := &Message{
		Type: t, From: n.id, Target: target,
		FromInc: inc, FromState: state,
		TargetInc: tInc, TargetState: tState,
		Gossip: n.selectGossip(n.cfg.GossipPerMessage),
	}
	msg.SyncMembers = n.syncSlice()
	if n.cfg.FullSyncPeriod > 0 && n.round > 0 && n.round%n.cfg.FullSyncPeriod == 0 {
		msg.FullSync = n.fullView()
	}
	return msg
}

func (n *Node) send(to string, msg *Message) {
	if n.stopped {
		return
	}
	n.counters.Sent++
	n.transport.Send(n.id, to, msg)
}

// --------------------------------------------------------------------------- //
//  Snapshots for the web UI / tests
// --------------------------------------------------------------------------- //

// MemberView is a point-in-time copy of one member as seen by this node.
type MemberView struct {
	ID           string    `json:"id"`
	Incarnation  uint64    `json:"incarnation"`
	State        State     `json:"state"`
	Flapping     bool      `json:"flapping"`
	ProbeFails   int       `json:"probeFailures"`
	SuspectUntil time.Time `json:"suspectUntil,omitempty"`
}

// NodeView is the full observable state of one node.
type NodeView struct {
	ID       string       `json:"id"`
	Alive    bool         `json:"alive"`
	Round    int          `json:"round"`
	LossEWMA float64      `json:"lossEwma"`
	RTT      float64      `json:"rttMs"`
	Counters Counters     `json:"counters"`
	Members  []MemberView `json:"members"`
}

// Snapshot copies the node's view under lock.
func (n *Node) Snapshot() NodeView {
	n.mu.Lock()
	defer n.mu.Unlock()
	v := NodeView{
		ID: n.id, Alive: n.alive, Round: n.round,
		LossEWMA: n.lossEWMA, RTT: float64(n.rttEWMA) / float64(time.Millisecond),
		Counters: n.counters,
	}
	for _, id := range n.ids {
		m := n.members[id]
		v.Members = append(v.Members, MemberView{
			ID: m.ID, Incarnation: m.Incarnation, State: m.State,
			Flapping: m.Flapping, ProbeFails: m.probeFailures,
			SuspectUntil: m.suspectDeadline,
		})
	}
	return v
}

// MemberState returns this node's current view of one member.
func (n *Node) MemberState(id string) (State, uint64, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	m, ok := n.members[id]
	if !ok {
		return StateUnknown, 0, false
	}
	return m.State, m.Incarnation, true
}

// IsAlive reports whether this node process itself is running.
func (n *Node) IsAlive() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.alive
}

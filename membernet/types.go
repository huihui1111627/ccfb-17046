// Package membernet implements a decentralized SWIM-style membership protocol.
//
// The design is centered on eight properties (see README):
//   - probing load per node is constant in cluster size (one probe/round);
//   - a node is never declared dead on a single direct failure, k helpers are
//     asked first (indirect probes), then the node is only "suspected";
//   - a suspected live node refutes by bumping its incarnation; the refutation
//     piggybacks on ordinary probe traffic just like the suspicion;
//   - the suspicion timeout grows like log(N) so the per-node false-death
//     probability stays bounded independently of cluster size;
//   - membership changes are never broadcast on their own, they piggyback on
//     the periodic probe messages and each change is gossiped a bounded number
//     of times;
//   - flapping (low-battery, repeatedly restarting) nodes are detected, marked
//     and their gossip is throttled so churn cannot amplify network load;
//   - network partitions heal: incarnation/state ordering reconciles the two
//     halves and periodic dead-member re-probes re-contact returning nodes;
//   - a new node only needs the address of any single existing member.
package membernet

import (
	"math"
	"time"
)

// State of a member as seen by the local node.
type State uint8

const (
	StateUnknown State = iota
	StateAlive
	StateSuspect
	StateDead
)

func (s State) String() string {
	switch s {
	case StateAlive:
		return "alive"
	case StateSuspect:
		return "suspect"
	case StateDead:
		return "dead"
	default:
		return "unknown"
	}
}

// MarshalJSON gives the web API stable string labels.
func (s State) MarshalJSON() ([]byte, error) {
	return []byte(`"` + s.String() + `"`), nil
}

// Message types exchanged between nodes.
type MsgType uint8

const (
	MsgPing MsgType = iota
	MsgAck
	MsgIndirectPing
	MsgIndirectAck
)

func (m MsgType) String() string {
	switch m {
	case MsgPing:
		return "ping"
	case MsgAck:
		return "ack"
	case MsgIndirectPing:
		return "indirect-ping"
	case MsgIndirectAck:
		return "indirect-ack"
	default:
		return "unknown"
	}
}

// Member is the locally held view of one cluster member.
type Member struct {
	ID          string `json:"id"`
	Addr        string `json:"addr"`
	Incarnation uint64 `json:"incarnation"`
	State       State  `json:"state"`
	Flapping    bool   `json:"flapping"`
	// LocalOnly bookkeeping (kept out of gossip by explicit item construction).
	suspectDeadline time.Time
	probeFailures   int
	lastStateChange time.Time
	// failRate is this observer's EWMA of failed probe rounds toward THIS
	// member. Suspicion patience is derived per target from it, so a node on a
	// lossy link gets more time than the observer's own link quality implies.
	failRate float64
	// locallyProbed is set once this observer has run at least one direct or
	// indirect probe round against the member. A suspicion learned purely from
	// gossip cannot be promoted to dead until the observer independently
	// confirms it cannot reach the member itself (requirement 2/4).
	locallyProbed bool
	// restartTimes timestamps incarnation increases observed for this member.
	// Each restart bumps the incarnation, which is propagated immediately, so
	// it is a reliable, low-latency signal for flap detection even when the
	// slow alive->suspect->dead state machine cannot keep up with fast cycles.
	restartTimes []time.Time
}

// GossipItem is one membership change piggybacked on ordinary messages.
// It carries the full ordered identity of the change (state + incarnation).
type GossipItem struct {
	ID          string `json:"id"`
	Addr        string `json:"addr,omitempty"`
	Incarnation uint64 `json:"incarnation"`
	State       State  `json:"state"`
	Flapping    bool   `json:"flapping"`
	// retransmit budget is local state, never compared across nodes.
	remaining int
	deadline  time.Time
}

// Message is the single wire envelope. Every message, including acks and
// indirect probes, carries a bounded batch of gossip — that is how state
// changes spread without any dedicated broadcast.
type Message struct {
	Type MsgType
	From string
	// Target of the original probe; used by indirect helpers.
	Target string
	// Incarnation/state of the sender, letting receivers reconcile the header
	// even when the matching gossip item has already been fully retransmitted.
	FromInc   uint64
	FromState State
	// Incarnation/state of Target as seen by the sender; lets a wrongly-dead
	// target refute immediately and carries indirect-ack verdicts.
	TargetInc   uint64
	TargetState State
	// IndirectFor marks a ping forwarded by a helper on behalf of another node.
	IndirectFor string
	// JoinReq marks a bootstrap ping; the receiver answers once with its full
	// member list in JoinMembers. This one-time O(N) transfer is the only
	// bulk message in the protocol; steady-state traffic stays O(1)/node.
	JoinReq     bool
	JoinMembers []GossipItem
	// SyncMembers is the anti-entropy slice: every AntiEntropyPeriod rounds a
	// ping and its ack carry a rotating chunk of the sender's full member
	// view, so members missing from a receiver's view are rediscovered
	// through ordinary probe traffic (no dedicated broadcast).
	SyncMembers []GossipItem
	// FullSync carries the sender's whole non-dead member view. It is attached
	// only once every FullSyncPeriod rounds (full-state anti-entropy, SWIM's
	// reconciliation guarantee), so the amortized cost stays O(1) per round;
	// it makes partition heal and any knowledge gap converge with certainty.
	FullSync []GossipItem
	Gossip   []GossipItem
}

// Config tunes one protocol instance. Zero values are replaced by defaults in
// NewNode, so callers only need to set what they care about.
type Config struct {
	// ProbeInterval is the period between probe rounds.
	ProbeInterval time.Duration
	// IndirectTimeout bounds the wait for direct ack before/while helpers probe.
	IndirectTimeout time.Duration
	// ACKTimeout multiplies the estimated RTT for direct ack waits.
	ACKTimeoutMultiplier float64
	// IndirectChecks is the number of helper nodes asked per failed probe.
	IndirectChecks int
	// GossipPerMessage caps how many items ride along on one message.
	GossipPerMessage int
	// GossipRetransmits is the initial retransmit budget per change.
	GossipRetransmits int
	// FlapRetransmits is the smaller budget given to changes about flappers.
	FlapRetransmits int
	// FlapWindow / FlapThreshold classify a node as flapping: at least
	// FlapThreshold state transitions within FlapWindow.
	FlapWindow    time.Duration
	FlapThreshold int
	// FlapHoldoff is how long a flapper must stay quiet to clear the label.
	FlapHoldoff time.Duration
	// FlapProbeFails is how many consecutive failed probe rounds a flapper
	// needs before it may enter suspect (extra patience for dying batteries).
	FlapProbeFails int
	// SuspectConfirmRounds is how many of an observer's own failed probe rounds
	// are required before a suspicion (especially one learned via gossip) can
	// be promoted to dead. It prevents a healthy observer from condemning a
	// live member purely on someone else's report.
	SuspectConfirmRounds int
	// TargetFalsePositive is the per-suspicion false-death probability p* used
	// to derive the suspicion timeout. It is independent of cluster size; the
	// size dependence enters only through log(N).
	TargetFalsePositive float64
	// MaxSuspicionMult caps the suspicion timeout in probe-round multiples.
	MaxSuspicionMult float64
	// MinSuspicionMult floors it.
	MinSuspicionMult float64
	// DeadProbePeriod re-probes one dead member every N probe rounds so that
	// partition healing / restarts are rediscovered. O(1) per round.
	DeadProbePeriod int
	// AntiEntropyPeriod piggybacks a small slice of the full member view onto
	// probe messages. It guarantees no membership entry is ever lost
	// permanently. A period of 1 attaches the slice to every ping/ack; the
	// slice size (AntiEntropySize) keeps that at O(1) bytes per message.
	AntiEntropyPeriod int
	// AntiEntropySize is how many rotating full-view entries are attached.
	AntiEntropySize int
	// FullSyncPeriod: once every this many rounds a probe message and its ack
	// carry the complete non-dead member view. With N members this amortizes
	// to N/FullSyncPeriod entries spread across rounds — O(1) per round —
	// while guaranteeing any two connected nodes' views eventually reconcile.
	FullSyncPeriod int
	// DeadRetain is how long a dead member is kept (and included in full
	// syncs) before being forgotten. Bounded retention keeps member tables
	// small while giving partition heal / restart reconciliation enough time
	// to observe the dead verdict.
	DeadRetain time.Duration
	// MaxDeadInSync caps how many dead entries ride one FullSync message.
	MaxDeadInSync int
	// HistoryCap bounds the local transition history used for flap detection.
	HistoryCap int
}

// DefaultConfig returns the settings used by the 200-node simulation.
func DefaultConfig() *Config {
	return &Config{
		ProbeInterval:        200 * time.Millisecond,
		IndirectTimeout:      100 * time.Millisecond,
		ACKTimeoutMultiplier: 3,
		IndirectChecks:       3,
		GossipPerMessage:     8,
		GossipRetransmits:    40,
		FlapRetransmits:      2,
		FlapWindow:           10 * time.Second,
		FlapThreshold:        6, // three full dead->alive restart cycles
		FlapHoldoff:          8 * time.Second,
		FlapProbeFails:       2,
		SuspectConfirmRounds: 2,
		TargetFalsePositive:  1e-4,
		MinSuspicionMult:     4,
		MaxSuspicionMult:     60,
		DeadProbePeriod:      4,
		AntiEntropyPeriod:    1,
		AntiEntropySize:      8,
		FullSyncPeriod:       25,
		DeadRetain:           5 * time.Minute,
		MaxDeadInSync:        16,
		HistoryCap:           64,
	}
}

// SuspicionRounds returns the number of probe rounds a node stays suspected
// before being declared dead.
//
// Derivation (see README "误判率" section): let q be the estimated probability
// that one probe round fails to reach a live node (network loss). Over r rounds
// the miss probability is q^r. Requiring q^r <= p* gives
//
//	r >= log(p*) / log(q)
//
// so r grows like log(N) when the effective q grows with the fan-out of
// indirect probes (q ~ 1 - (1-loss)^(k+1), and the per-round chance that none
// of the helpers is a healthy contact shrinks as N grows). The result is a
// logarithmic size adjustment that keeps the false-death probability pinned at
// p* instead of letting it rise with N.
func SuspicionRounds(cfg *Config, clusterSize int, lossEstimate float64) int {
	pStar := cfg.TargetFalsePositive
	if pStar <= 0 || pStar >= 1 {
		pStar = 1e-4
	}
	q := math.Max(math.Min(lossEstimate, 0.999999), 1e-6)
	r := math.Log(pStar) / math.Log(q)
	// Size term: the suspicion timeout must scale with cluster size even when
	// the observer's own loss estimate is low, because a gossiped suspicion has
	// to give every other member time to independently hear a refutation. This
	// log(N) floor is what keeps the false-death rate from rising with N, per
	// requirement 4.
	sizeTerm := math.Log2(math.Max(float64(clusterSize), 2)) * 2.0
	if r < sizeTerm {
		r = sizeTerm
	}
	r = math.Max(r, cfg.MinSuspicionMult)
	r = math.Min(r, cfg.MaxSuspicionMult)
	return int(math.Ceil(r))
}

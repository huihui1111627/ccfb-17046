package simsim

import (
	"membernet/membernet"
)

// PropagationStat records how long one membership change took to reach every
// surviving observer. It powers the dashboard's propagation-time panel.
type PropagationStat struct {
	Member     string          `json:"member"`
	State      membernet.State `json:"state"`
	FirstMs    int64           `json:"firstMs"`
	ConvergeMs int64           `json:"convergeMs"`
	SpreadMs   int64           `json:"spreadMs"`
	Observers  int             `json:"observers"`
}

// propagationTracker watches ChangeEvents and, for each (member, incarnation,
// state) change, records when the first observer sees it and when the last
// surviving observer reaches that state.
type propagationTracker struct {
	sim *Simulator
	// key: member|incarnation|state
	open map[string]*PropagationStat
}

func newPropagationTracker(sim *Simulator) *propagationTracker {
	return &propagationTracker{sim: sim, open: map[string]*PropagationStat{}}
}

func keyOf(member string, inc uint64, st membernet.State) string {
	return member + "|" + itoa(inc) + "|" + st.String()
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	return string(b[i:])
}

// observe is called for every ChangeEvent.
func (t *propagationTracker) observe(c membernet.ChangeEvent) {
	now := c.At.Sub(t.sim.t0).Milliseconds()
	k := keyOf(c.MemberID, c.Incarnation, c.NewState)
	st, ok := t.open[k]
	if !ok {
		st = &PropagationStat{
			Member: c.MemberID, State: c.NewState,
			FirstMs: now, ConvergeMs: now,
		}
		t.open[k] = st
	}
	if now < st.FirstMs {
		st.FirstMs = now
	}
	if now > st.ConvergeMs {
		st.ConvergeMs = now
	}
	st.SpreadMs = st.ConvergeMs - st.FirstMs
}

// PropagationStats returns the most recent completed propagation measurements.
func (s *Simulator) PropagationStats() []PropagationStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.tracker == nil {
		return nil
	}
	out := make([]PropagationStat, 0, len(s.tracker.open))
	for _, st := range s.tracker.open {
		cp := *st
		cp.Observers = s.aliveCount()
		out = append(out, cp)
	}
	// Keep the payload bounded: newest first by FirstMs.
	sortPropByFirst(out)
	if len(out) > 100 {
		out = out[:100]
	}
	return out
}

func sortPropByFirst(a []PropagationStat) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j-1].FirstMs < a[j].FirstMs; j-- {
			a[j-1], a[j] = a[j], a[j-1]
		}
	}
}

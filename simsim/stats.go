package simsim

import (
	"time"

	"membernet/membernet"
)

// AliveViews returns, for a given subject, the set of observers whose local
// view currently labels it in state want.
func (s *Simulator) AliveViews(subject string, want membernet.State) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	for id, n := range s.nodes {
		if !s.alive[id] {
			continue
		}
		st, _, ok := n.MemberState(subject)
		if ok && st == want {
			out = append(out, id)
		}
	}
	return sortedStrings(out)
}

// TimeUntilConverged polls (in virtual time) until every surviving observer
// views subject in state want, or maxWait elapses. Returns the elapsed virtual
// time and whether convergence was reached.
func (s *Simulator) TimeUntilConverged(subject string, want membernet.State, maxWait time.Duration, step time.Duration) (time.Duration, bool) {
	deadline := s.Elapsed() + maxWait
	for s.Elapsed() < deadline {
		s.Run(step)
		if s.converged(subject, want) {
			return s.Elapsed(), true
		}
	}
	return maxWait, false
}

func (s *Simulator) converged(subject string, want membernet.State) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for id, n := range s.nodes {
		if !s.alive[id] || id == subject {
			continue
		}
		st, _, ok := n.MemberState(subject)
		if !ok || st != want {
			return false
		}
	}
	return true
}

// FalseJudgements counts observers that currently label a process which is
// actually alive as dead. healthyOnly restricts subjects to nodes whose loss
// floor is below maxLoss and which are not partitioned from the observer.
func (s *Simulator) FalseJudgements(maxNodeLoss float64) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bad := 0
	for subject, running := range s.alive {
		if !running {
			continue
		}
		if l := s.net.nodeLoss[subject]; l > maxNodeLoss {
			continue
		}
		subjectGroup := s.net.partition[subject]
		for id, n := range s.nodes {
			if !s.alive[id] || id == subject {
				continue
			}
			if s.net.partition[id] != subjectGroup {
				continue // partitioned peers are allowed to suspect
			}
			if st, _, ok := n.MemberState(subject); ok && st == membernet.StateDead {
				bad++
			}
		}
	}
	return bad
}

// FalseJudgementSamples repeatedly advances the clock by step until maxWait,
// sampling the count of false death judgements against healthy (loss floor
// below maxNodeLoss), mutually-connected, genuinely-alive members. It returns
// the peak count observed — the right metric for "never falsely condemned at
// any moment".
func (s *Simulator) FalseJudgementSamples(maxNodeLoss float64, maxWait, step time.Duration) int {
	deadline := s.Elapsed() + maxWait
	peak := 0
	for s.Elapsed() < deadline {
		s.Run(step)
		if v := s.FalseJudgements(maxNodeLoss); v > peak {
			peak = v
		}
	}
	return peak
}

// TotalMessages returns cumulative sent/recv across all nodes.
func (s *Simulator) TotalMessages() (sent, recv uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, n := range s.nodes {
		v := n.Snapshot()
		sent += v.Counters.Sent
		recv += v.Counters.Recv
	}
	return
}

// PerNodeMessageStats returns mean and max sent-message counts across nodes.
func (s *Simulator) PerNodeMessageStats() (mean, max float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var sum, mx float64
	k := 0
	for _, n := range s.nodes {
		c := float64(n.Snapshot().Counters.Sent)
		sum += c
		if c > mx {
			mx = c
		}
		k++
	}
	if k == 0 {
		return 0, 0
	}
	return sum / float64(k), mx
}

// FlapLabels reports which observers currently flag subject as flapping.
func (s *Simulator) FlapLabels(subject string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []string
	for id, n := range s.nodes {
		if !s.alive[id] {
			continue
		}
		v := n.Snapshot()
		for _, m := range v.Members {
			if m.ID == subject && m.Flapping {
				out = append(out, id)
			}
		}
	}
	return sortedStrings(out)
}

// ViewAgreement checks that all surviving, mutually-connected observers hold
// the same (state, incarnation) for every member. Used after partition heal.
func (s *Simulator) ViewAgreement() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ref := map[string]membernet.MemberView{}
	first := true
	for id, n := range s.nodes {
		if !s.alive[id] {
			continue
		}
		view := map[string]membernet.MemberView{}
		for _, m := range n.Snapshot().Members {
			view[m.ID] = m
		}
		if first {
			ref = view
			first = false
			continue
		}
		if len(view) != len(ref) {
			return false
		}
		for mid, rm := range ref {
			vm, ok := view[mid]
			if !ok || vm.State != rm.State || vm.Incarnation != rm.Incarnation {
				return false
			}
		}
	}
	return true
}

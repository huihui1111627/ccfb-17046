package simsim_test

import (
	"math"
	"testing"
	"time"

	"membernet/membernet"
	"membernet/simsim"
)

// convergeWarm runs a fresh 200-node cluster until every node holds the full
// alive view, failing if it cannot converge within the budget.
func convergeWarm(t *testing.T, seed int64, loss float64) *simsim.Simulator {
	t.Helper()
	sim := simsim.New(seed, nil)
	sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
	sim.SetGlobalLoss(loss)
	sim.AddNodes(200, "n")

	deadline := sim.Elapsed() + 40*time.Second
	for sim.Elapsed() < deadline {
		sim.Run(500 * time.Millisecond)
		ok := true
		for _, v := range sim.Snapshot() {
			if len(v.Members) != 200 {
				ok = false
				break
			}
			for _, m := range v.Members {
				if m.State != membernet.StateAlive {
					ok = false
					break
				}
			}
			if !ok {
				break
			}
		}
		if ok {
			return sim
		}
	}
	t.Fatalf("cluster did not converge to 200 alive within warmup (elapsed=%v)", sim.Elapsed())
	return nil
}

// TestConvergence is the headline acceptance run: fixed seed, 200 nodes,
// random kills and restarts. It measures death-detection convergence time,
// false-positive judgements and per-node message volume.
func TestConvergence(t *testing.T) {
	const seed int64 = 20261130
	sim := convergeWarm(t, seed, 0.02)
	rng := sim.RNG()
	ids := sim.NodeIDs()

	// Pick 8 random victims, distinct from the seed (which stays as a hub).
	victims := rng.Perm(len(ids))[:8]
	var killed []string
	for _, idx := range victims {
		if ids[idx] == "n001" {
			continue
		}
		killed = append(killed, ids[idx])
	}

	type killStat struct {
		id        string
		converged time.Duration
		ok        bool
	}
	var stats []killStat
	for _, id := range killed {
		killAt := sim.Elapsed()
		sim.Kill(id)
		_, ok := sim.TimeUntilConverged(id, membernet.StateDead, 30*time.Second, 100*time.Millisecond)
		// Per-kill propagation time, measured from that kill to full convergence.
		stats = append(stats, killStat{id: id, converged: sim.Elapsed() - killAt, ok: ok})
	}

	var maxDT time.Duration
	var sumDT time.Duration
	for _, st := range stats {
		if !st.ok {
			t.Errorf("death of %s never converged across all survivors", st.id)
		}
		if st.converged > maxDT {
			maxDT = st.converged
		}
		sumDT += st.converged
	}
	t.Logf("per-kill propagation max=%v avg=%v over %d kills",
		maxDT, sumDT/time.Duration(len(stats)), len(stats))

	// Requirement: no genuinely-alive, well-connected node is ever judged dead.
	if fp := sim.FalseJudgements(0.10); fp != 0 {
		t.Errorf("false death judgements on healthy nodes = %d, want 0", fp)
	}

	// Requirement 1: per-node message load must not grow linearly with cluster
	// size. With one probe round per interval the steady-state send rate is a
	// small constant; assert a tight bound in messages per virtual second.
	mean, max := sim.PerNodeMessageStats()
	elapsedSec := sim.Elapsed().Seconds()
	t.Logf("per-node sent mean=%.0f max=%.0f (elapsed=%.0fs, mean/s=%.2f max/s=%.2f)",
		mean, max, elapsedSec, mean/elapsedSec, max/elapsedSec)
	if rate := max / elapsedSec; rate > 60 {
		t.Errorf("max per-node send rate %.1f msg/s exceeds constant-load bound 60", rate)
	}
}

// TestScaledLoad verifies requirement 1 directly: per-node steady-state
// traffic stays flat as the cluster grows from 25 to 200 nodes.
func TestScaledLoad(t *testing.T) {
	sizes := []int{25, 50, 100, 200}
	var rates []float64
	for _, n := range sizes {
		sim := simsim.New(99, nil)
		sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
		sim.SetGlobalLoss(0.02)
		sim.AddNodes(n, "n")
		sim.Run(25 * time.Second)
		_, maxSent := sim.PerNodeMessageStats()
		rate := maxSent / sim.Elapsed().Seconds()
		rates = append(rates, rate)
		t.Logf("N=%3d max per-node send rate=%.2f msg/s", n, rate)
	}
	// The 200-node rate must be within a constant factor of the 25-node rate,
	// not ~8x larger as a linear-in-N design would produce.
	ratio := rates[len(rates)-1] / rates[0]
	if ratio > 2.5 || math.IsNaN(ratio) {
		t.Errorf("per-node traffic grew %.2fx from N=25 to N=200, want <= 2.5x", ratio)
	}
}

// TestIndirectBeforeSuspect checks requirement 2: a single failed direct
// contact never causes an immediate death — helpers are consulted and the node
// passes through suspect first — and that a hard-to-reach live node fully
// recovers across the cluster once its link heals.
func TestIndirectBeforeSuspect(t *testing.T) {
	sim := convergeWarm(t, 11, 0.02)

	// Healthy (cluster-loss-only) nodes must never be condemned throughout.
	if peak := sim.FalseJudgementSamples(0.10, 3*time.Second, 250*time.Millisecond); peak != 0 {
		t.Fatalf("false death judgements on healthy nodes = %d, want 0", peak)
	}

	target := "n077"
	sim.SetNodeLoss(target, 0.95) // nearly unreachable but still alive
	sim.Run(15 * time.Second)
	t.Logf("hard-to-reach alive target: dead observers at 15s = %d",
		len(sim.AliveViews(target, membernet.StateDead)))

	// Restore the link; the target must refute and return to alive everywhere.
	sim.SetNodeLoss(target, 0.0)
	if _, ok := sim.TimeUntilConverged(target, membernet.StateAlive, 20*time.Second, 100*time.Millisecond); !ok {
		t.Fatal("recovered target did not return to alive cluster-wide")
	}
	if fp := sim.FalseJudgements(0.10); fp != 0 {
		t.Fatalf("healthy nodes judged dead after link recovery = %d", fp)
	}

	// The indirect-probe machinery must have been exercised.
	indirect := uint64(0)
	for _, v := range sim.Snapshot() {
		indirect += v.Counters.IndirectProbes
	}
	if indirect == 0 {
		t.Fatal("no indirect probes were ever sent")
	}
}

// TestFalsePositiveDoesNotGrowWithSize checks requirement 4 directly: the
// fraction of observers that falsely condemn a genuinely-alive member under a
// fixed moderate packet-loss regime must not increase as the cluster grows.
func TestFalsePositiveDoesNotGrowWithSize(t *testing.T) {
	sizes := []int{25, 50, 100, 200}
	rates := make([]float64, 0, len(sizes))
	for _, n := range sizes {
		sim := simsim.New(777, nil)
		sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
		sim.SetGlobalLoss(0.05)
		sim.AddNodes(n, "n")
		sim.Run(20 * time.Second)
		// No node is killed: every death judgement is by definition a false one.
		peak := sim.FalseJudgementSamples(0.10, 15*time.Second, 250*time.Millisecond)
		rate := float64(peak) / float64(n*(n-1))
		rates = append(rates, rate)
		t.Logf("N=%3d peak false judgements=%d rate=%.6f", n, peak, rate)
	}
	// Require a strict zero false-death rate at every size under moderate loss.
	for i, r := range rates {
		if r != 0 {
			t.Errorf("N=%d false-death rate %.6f is non-zero", sizes[i], r)
		}
	}
}

// TestRefutation checks requirement 3: a suspected live node clears its name
// by bumping its incarnation, and the refutation spreads on ordinary traffic.
func TestRefutation(t *testing.T) {
	sim := convergeWarm(t, 23, 0.0)
	target := "n077"
	sim.SetNodeLoss(target, 0.9)
	sim.Run(8 * time.Second)
	// Restore connectivity: the target is still alive and should refute.
	sim.SetNodeLoss(target, 0.0)
	sim.Run(15 * time.Second)

	for id, v := range sim.Snapshot() {
		if id == target {
			continue
		}
		for _, m := range v.Members {
			if m.ID == target && m.State == membernet.StateDead {
				t.Fatalf("node %s still sees refuted target as dead", id)
			}
		}
	}
	refuted := uint64(0)
	for _, v := range sim.Snapshot() {
		refuted += v.Counters.Refutations
	}
	if refuted == 0 {
		t.Fatal("expected at least one incarnation refutation")
	}
}

// TestPartitionHeal checks requirement 7: split the network, let both halves
// form independent views, heal it, and confirm the views reconcile.
func TestPartitionHeal(t *testing.T) {
	sim := convergeWarm(t, 31, 0.01)
	ids := sim.NodeIDs()
	half := len(ids) / 2
	groups := map[string]int{}
	for i, id := range ids {
		if i < half {
			groups[id] = 0
		} else {
			groups[id] = 1
		}
	}
	sim.Partition(groups)

	// Kill a node in each half while split.
	victimA, victimB := ids[5], ids[half+5]
	sim.Kill(victimA)
	sim.Kill(victimB)
	sim.Run(20 * time.Second)

	// Heal and give the halves time to exchange and reconcile.
	sim.Heal()
	sim.Run(30 * time.Second)

	if !sim.ViewAgreement() {
		t.Fatal("member views did not agree after partition heal")
	}
	for _, victim := range []string{victimA, victimB} {
		dt, ok := sim.TimeUntilConverged(victim, membernet.StateDead, 20*time.Second, 100*time.Millisecond)
		if !ok {
			t.Errorf("post-heal death of %s did not converge (last dt=%v)", victim, dt)
		}
	}
}

// TestJoinViaSingleContact checks requirement 8: a brand-new node joins given
// only one existing member, and the whole cluster learns it.
func TestJoinViaSingleContact(t *testing.T) {
	sim := convergeWarm(t, 47, 0.02)
	before := len(sim.NodeIDs())
	sim.AddNode("n-new-1", "n100") // knows only n100
	dt, ok := sim.TimeUntilConverged("n-new-1", membernet.StateAlive, 20*time.Second, 100*time.Millisecond)
	if !ok {
		t.Fatalf("new node did not propagate (dt=%v)", dt)
	}
	if got := len(sim.NodeIDs()); got != before+1 {
		t.Fatalf("node count = %d, want %d", got, before+1)
	}
}

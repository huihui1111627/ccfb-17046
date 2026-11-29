package simsim_test

import (
	"testing"
	"time"

	"membernet/membernet"
)

// TestFlappingNode checks requirement 6: a low-battery node that repeatedly
// restarts is detected and labeled flapping cluster-wide, and its churn does
// not make the network-wide message rate grow without bound.
func TestFlappingNode(t *testing.T) {
	sim := convergeWarm(t, 555, 0.02)
	flapper := "n123"

	// Baseline steady-state traffic over a quiet window.
	baseSent, _ := sim.TotalMessages()
	sim.Run(10 * time.Second)
	quietSent, _ := sim.TotalMessages()
	quietRate := float64(quietSent-baseSent) / 10.0

	// Make the flapper bounce: short up/down cycles, like a dying battery.
	for cycle := 0; cycle < 12; cycle++ {
		sim.Kill(flapper)
		sim.Run(700 * time.Millisecond)
		sim.Restart(flapper)
		sim.Run(700 * time.Millisecond)
	}
	churnSent, _ := sim.TotalMessages()
	churnElapsed := 12 * 1400 * time.Millisecond
	churnRate := float64(churnSent-quietSent) / churnElapsed.Seconds()

	t.Logf("quiet rate=%.0f msg/s, churn rate=%.0f msg/s (ratio=%.2f)",
		quietRate, churnRate, churnRate/quietRate)

	// The flapper must have been labeled by a strong majority of survivors.
	labels := sim.FlapLabels(flapper)
	survivors := len(sim.NodeIDs()) - 1
	if len(labels) < survivors*3/4 {
		t.Fatalf("flapper labeled by only %d/%d survivors", len(labels), survivors)
	}

	// Requirement: churn must not amplify network-wide traffic beyond a small
	// constant factor (bounded retransmits for flapper gossip).
	if churnRate > quietRate*2.0 {
		t.Fatalf("flap churn inflated message rate %.1fx, want <= 2.0x",
			churnRate/quietRate)
	}

	// Let it stay dead and confirm the cluster still converges correctly and
	// no healthy node is ever falsely condemned.
	sim.Kill(flapper)
	if fp := sim.FalseJudgementSamples(0.10, 12*time.Second, 250*time.Millisecond); fp != 0 {
		t.Fatalf("false judgements during flap scenario = %d", fp)
	}
}

// TestFlapCalmsDown verifies the flap label eventually clears after the node
// stabilizes, so the marking is not permanent.
func TestFlapCalmsDown(t *testing.T) {
	sim := convergeWarm(t, 556, 0.02)
	flapper := "n130"
	// Dense, fast restarts so many transitions land inside the flap window.
	for cycle := 0; cycle < 10; cycle++ {
		sim.Kill(flapper)
		sim.Run(450 * time.Millisecond)
		sim.Restart(flapper)
		sim.Run(450 * time.Millisecond)
	}
	// Give the flap label time to form and spread.
	sim.Run(8 * time.Second)
	if len(sim.FlapLabels(flapper)) == 0 {
		t.Fatal("flapper was never labeled")
	}
	// Stable for well beyond the flap holdoff window plus propagation time.
	sim.Run(30 * time.Second)
	if labels := sim.FlapLabels(flapper); len(labels) > 0 {
		t.Fatalf("flap label did not clear after stabilization: %d observers", len(labels))
	}
	// And the node is seen alive everywhere again.
	if _, ok := sim.TimeUntilConverged(flapper, membernet.StateAlive, 15*time.Second, 100*time.Millisecond); !ok {
		t.Fatal("stabilized flapper did not return to alive cluster-wide")
	}
}

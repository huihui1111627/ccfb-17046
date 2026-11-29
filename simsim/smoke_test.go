package simsim_test

import (
	"testing"
	"time"

	"membernet/membernet"
	"membernet/simsim"
)

func TestSmoke(t *testing.T) {
	sim := simsim.New(42, nil)
	sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
	sim.SetGlobalLoss(0.02)
	sim.AddNodes(200, "n")
	sim.Run(20 * time.Second)

	// Every surviving node should know every other surviving node as alive.
	views := sim.Snapshot()
	for id, v := range views {
		if len(v.Members) != 200 {
			t.Fatalf("node %s sees %d members, want 200", id, len(v.Members))
		}
		for _, m := range v.Members {
			if m.State != membernet.StateAlive {
				t.Fatalf("node %s sees %s as %s before any kill", id, m.ID, m.State)
			}
		}
	}

	target := "n050"
	sim.Kill(target)
	dt, ok := sim.TimeUntilConverged(target, membernet.StateDead, 30*time.Second, 100*time.Millisecond)
	if !ok {
		t.Fatalf("death of %s did not converge", target)
	}
	t.Logf("death converged in %v", dt)
}

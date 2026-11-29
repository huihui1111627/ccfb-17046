package simsim_test

import (
	"testing"
	"time"

	"membernet/membernet"
	"membernet/simsim"
)

// TestDeterminism verifies that two runs with the same seed produce identical
// membership views and counters — required for reproducible simulation.
func TestDeterminism(t *testing.T) {
	run := func() (uint64, map[string]membernet.NodeView) {
		sim := simsim.New(12345, nil)
		sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
		sim.SetGlobalLoss(0.03)
		sim.AddNodes(60, "n")
		sim.Run(15 * time.Second)
		sim.Kill("n030")
		sim.Run(10 * time.Second)
		sim.Restart("n030")
		sim.Run(5 * time.Second)
		sent, _ := sim.TotalMessages()
		return sent, sim.Snapshot()
	}

	sentA, viewA := run()
	sentB, viewB := run()
	if sentA != sentB {
		t.Fatalf("non-deterministic total messages: %d vs %d", sentA, sentB)
	}
	if len(viewA) != len(viewB) {
		t.Fatalf("view size mismatch: %d vs %d", len(viewA), len(viewB))
	}
	for id, va := range viewA {
		vb, ok := viewB[id]
		if !ok {
			t.Fatalf("node %s missing in second run", id)
		}
		if va.Counters != vb.Counters || len(va.Members) != len(vb.Members) {
			t.Fatalf("node %s differs between runs", id)
		}
		for i := range va.Members {
			if va.Members[i] != vb.Members[i] {
				t.Fatalf("node %s member view %d differs: %+v vs %+v",
					id, i, va.Members[i], vb.Members[i])
			}
		}
	}
}

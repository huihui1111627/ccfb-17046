// Command membernet-sim runs the deterministic 200-node membership simulation
// and serves the live member-view dashboard.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"membernet/membernet"
	"membernet/simsim"
	"membernet/web"
)

func main() {
	var (
		nodes    = flag.Int("nodes", 200, "number of simulated stations")
		seed     = flag.Int64("seed", 20261130, "fixed RNG seed for reproducible runs")
		loss     = flag.Float64("loss", 0.02, "global independent packet loss")
		addr     = flag.String("addr", ":8080", "HTTP listen address")
		speed    = flag.Int("speed", 25, "virtual ticks per wall-clock second")
		warmup   = flag.Duration("warmup", 20*time.Second, "virtual warmup before serving")
		scenario = flag.Bool("scenario", true, "inject kills/restarts/partition/high-loss/flap")
	)
	flag.Parse()

	cfg := membernet.DefaultConfig()
	sim := simsim.New(*seed, cfg)
	sim.SetLatency(2*time.Millisecond, 8*time.Millisecond)
	sim.SetGlobalLoss(*loss)
	sim.AddNodes(*nodes, "n")

	// Bring the cluster to a converged alive view before the dashboard opens.
	log.Printf("warming up %d nodes (seed=%d loss=%.2f)...", *nodes, *seed, *loss)
	sim.Run(*warmup)

	if *scenario {
		go injectScenario(sim, *nodes)
	}

	mux := http.NewServeMux()
	srv := web.NewServer(sim)
	srv.Routes(mux)

	stop := make(chan struct{})
	go srv.Pace(*speed, stop)

	log.Printf("dashboard ready on http://localhost%s", *addr)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatal(err)
	}
	close(stop)
}

// injectScenario runs a deterministic script exercising every requirement:
// random kills, restarts, a network partition that heals, one high-loss node
// and a battery-dead flapping node. All timing is virtual-time based via the
// simulator's own scheduling helpers.
func injectScenario(sim *simsim.Simulator, n int) {
	rng := sim.RNG()
	id := func(i int) string {
		// Match the n%03d naming used by AddNodes.
		return sim.NodeIDs()[i%len(sim.NodeIDs())]
	}

	// 1) Repeated random kills with restarts.
	for cycle := 0; cycle < 6; cycle++ {
		victim := id(20 + rng.Intn(n-40))
		sim.Kill(victim)
		sim.Run(12 * time.Second)
		sim.Restart(victim)
		sim.Run(8 * time.Second)
	}

	// 2) One node pushed to very high loss but kept alive (false-death guard).
	hiccup := id(n / 2)
	sim.SetNodeLoss(hiccup, 0.9)
	sim.Run(15 * time.Second)
	sim.SetNodeLoss(hiccup, 0.0)
	sim.Run(10 * time.Second)

	// 3) A battery-dead flapping node: many short restart cycles.
	flapper := id(7)
	for i := 0; i < 14; i++ {
		sim.Kill(flapper)
		sim.Run(500 * time.Millisecond)
		sim.Restart(flapper)
		sim.Run(500 * time.Millisecond)
	}
	sim.Run(10 * time.Second)

	// 4) Split into two halves, kill across the split, then heal.
	ids := sim.NodeIDs()
	groups := map[string]int{}
	for i, x := range ids {
		if i < len(ids)/2 {
			groups[x] = 0
		} else {
			groups[x] = 1
		}
	}
	sim.Partition(groups)
	sim.Kill(ids[3])
	sim.Kill(ids[len(ids)-4])
	sim.Run(18 * time.Second)
	sim.Heal()
	sim.Run(30 * time.Second)
}

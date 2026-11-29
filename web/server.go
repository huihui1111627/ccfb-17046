// Package web serves the membership visualization over HTTP and drives a
// background simulator on a pacing loop so the virtual cluster can be watched
// in (slowed) real time.
package web

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"membernet/membernet"
	"membernet/simsim"
)

// Server wraps a simulator and exposes its observable state as JSON.
type Server struct {
	sim *simsim.Simulator
}

// NewServer builds a server around an already-constructed simulator.
func NewServer(sim *simsim.Simulator) *Server {
	return &Server{sim: sim}
}

// Routes registers the HTTP handlers.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.HandleFunc("/api/state", s.handleState)
	mux.HandleFunc("/api/changes", s.handleChanges)
	mux.HandleFunc("/api/traffic", s.handleTraffic)
	mux.HandleFunc("/api/propagation", s.handlePropagation)
	mux.HandleFunc("/", s.handleIndex)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("encode: %v", err)
	}
}

// stateResponse is the full snapshot consumed by the single-page UI.
type stateResponse struct {
	ElapsedMs int64                         `json:"elapsedMs"`
	Nodes     map[string]membernet.NodeView `json:"nodes"`
	Alive     map[string]bool               `json:"alive"`
	Delivered uint64                        `json:"delivered"`
	Dropped   uint64                        `json:"dropped"`
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	delivered, dropped := s.sim.NetworkStats()
	writeJSON(w, stateResponse{
		ElapsedMs: s.sim.Elapsed().Milliseconds(),
		Nodes:     s.sim.Snapshot(),
		Alive:     s.aliveMap(),
		Delivered: delivered,
		Dropped:   dropped,
	})
}

func (s *Server) aliveMap() map[string]bool {
	out := map[string]bool{}
	for _, id := range s.sim.NodeIDs() {
		out[id] = s.sim.IsNodeAlive(id)
	}
	return out
}

func (s *Server) handleChanges(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.sim.Changes())
}

func (s *Server) handleTraffic(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.sim.Traffic())
}

func (s *Server) handlePropagation(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.sim.PropagationStats())
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(indexHTML))
}

// Pace runs the simulator one virtual tick at a time, sleeping wall-clock so
// a long virtual run is watchable. ticksPerSec controls playback speed.
func (s *Server) Pace(ticksPerSec int, stop <-chan struct{}) {
	if ticksPerSec <= 0 {
		ticksPerSec = 20
	}
	ticker := time.NewTicker(time.Second / time.Duration(ticksPerSec))
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if !s.sim.Step() {
				return
			}
		}
	}
}

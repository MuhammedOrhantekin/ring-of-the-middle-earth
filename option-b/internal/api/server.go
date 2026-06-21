package api

import (
	"context"
	"net/http"
	_ "net/http/pprof" // pprof endpoints for B9 verification
	"time"

	"github.com/gorilla/mux"
)

// Server bundles the HTTP routing layer (spec §34).
type Server struct {
	Addr     string
	Handlers *Handlers
	Analysis *AnalysisHandlers
	SSE      *SSEBroker

	srv *http.Server
}

// Start binds the HTTP listener and returns immediately. The server
// goroutine runs until Shutdown is called.
func (s *Server) Start() {
	r := mux.NewRouter()

	// Game and order endpoints mutate or expose the authoritative cache.
	r.HandleFunc("/game/start", s.Handlers.GameStart).Methods(http.MethodPost)
	r.HandleFunc("/game/end-turn", s.Handlers.EndTurn).Methods(http.MethodPost)
	r.HandleFunc("/order", s.Handlers.SubmitOrder).Methods(http.MethodPost)
	r.HandleFunc("/game/state", s.Handlers.GameState).Methods(http.MethodGet)
	r.HandleFunc("/orders/available", s.Handlers.AvailableOrders).Methods(http.MethodGet)
	// Analysis endpoints run the two in-memory pipelines against a snapshot.
	r.HandleFunc("/analysis/routes", s.Analysis.Routes).Methods(http.MethodGet)
	r.HandleFunc("/analysis/intercept", s.Analysis.Intercept).Methods(http.MethodGet)
	// /events is long-lived Server-Sent Events; nginx disables buffering for it.
	r.HandleFunc("/events", s.SSE.HandleEvents).Methods(http.MethodGet)
	r.HandleFunc("/health", s.Handlers.Health).Methods(http.MethodGet)

	s.srv = &http.Server{
		Addr:              s.Addr,
		Handler:           r,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			panic(err)
		}
	}()

	// pprof on :6060 — required by spec §31 for goroutine leak verification.
	go func() {
		_ = http.ListenAndServe(":6060", nil)
	}()
}

// Shutdown stops the HTTP server gracefully with a timeout.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

// timeNow is replaceable in tests if needed.
func timeNow() int64 { return time.Now().UnixMilli() }

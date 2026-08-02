package web

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"time"

	"smokeping-go/internal/config"
	"smokeping-go/internal/storage"
)

//go:embed static/*
var staticFS embed.FS

// Server represents the HTTP API and web interface server.
type Server struct {
	store      *storage.Store
	config     *config.Config
	router     *http.ServeMux
	httpServer *http.Server
}

// NewServer initializes routes and returns a new Server instance.
func NewServer(store *storage.Store, cfg *config.Config) (*Server, error) {
	subFS, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, fmt.Errorf("failed to create sub filesystem for static files: %w", err)
	}

	mux := http.NewServeMux()
	s := &Server{
		store:  store,
		config: cfg,
		router: mux,
	}

	// Register API endpoints
	mux.HandleFunc("/api/targets", s.handleGetTargets)
	mux.HandleFunc("/api/series", s.handleGetSeries)

	// Serve static web UI
	mux.Handle("/", http.FileServer(http.FS(subFS)))

	return s, nil
}

// ServeHTTP satisfies the http.Handler interface.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

// Start launches the HTTP server listening on the specified address.
func (s *Server) Start(addr string) error {
	s.httpServer = &http.Server{
		Addr:         addr,
		Handler:      s.router,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	return s.httpServer.ListenAndServe()
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.httpServer != nil {
		return s.httpServer.Shutdown(ctx)
	}
	return nil
}

// handleGetTargets handles GET /api/targets requests and returns configured targets list.
func (s *Server) handleGetTargets(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.config.Targets)
}

// handleGetSeries handles GET /api/series?target={targetID}&res={raw|hourly}&start={start}&end={end}
func (s *Server) handleGetSeries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	targetID := strings.TrimSpace(r.URL.Query().Get("target"))
	if targetID == "" {
		http.Error(w, `{"error":"missing required query parameter 'target'"}`, http.StatusBadRequest)
		return
	}

	res := strings.TrimSpace(r.URL.Query().Get("res"))
	if res == "" {
		res = "raw"
	}

	now := time.Now().UTC()
	end := now
	start := now.Add(-24 * time.Hour)

	if sStr := r.URL.Query().Get("start"); sStr != "" {
		if t, err := time.Parse(time.RFC3339, sStr); err == nil {
			start = t
		}
	}

	if eStr := r.URL.Query().Get("end"); eStr != "" {
		if t, err := time.Parse(time.RFC3339, eStr); err == nil {
			end = t
		}
	}

	series, err := s.store.GetSeries(targetID, res, start, end)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(series)
}

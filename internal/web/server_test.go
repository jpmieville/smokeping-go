package web_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"smokeping-go/internal/config"
	"smokeping-go/internal/probe"
	"smokeping-go/internal/storage"
	"smokeping-go/internal/web"
)

func TestWebServerEndpoints(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "web_test.db")

	store, err := storage.NewStore(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	cfg := &config.Config{
		Global: config.GlobalConfig{
			Interval:       60 * time.Second,
			PingCount:      20,
			RawCapacity:    3600,
			HourlyCapacity: 8760,
		},
		Targets: []config.Target{
			{
				ID:      "target-1",
				Name:    "Test Target 1",
				Address: "127.0.0.1",
			},
		},
	}

	// Insert test data into store
	now := time.Now().Truncate(time.Second)
	res := probe.ProbeResult{
		TargetID:      "target-1",
		Timestamp:     now.Add(-5 * time.Minute),
		PingsSent:     20,
		PingsReceived: 20,
		LossRate:      0.0,
		Latencies:     []time.Duration{10 * time.Millisecond},
		MedianLatency: 10 * time.Millisecond,
	}
	if err := store.SaveRawResult(res); err != nil {
		t.Fatalf("failed to save raw result: %v", err)
	}

	srv, err := web.NewServer(store, cfg)
	if err != nil {
		t.Fatalf("failed to create web server: %v", err)
	}

	// 1. Test GET /api/targets
	reqTargets := httptest.NewRequest(http.MethodGet, "/api/targets", nil)
	recTargets := httptest.NewRecorder()
	srv.ServeHTTP(recTargets, reqTargets)

	if recTargets.Code != http.StatusOK {
		t.Errorf("expected 200 OK for /api/targets, got %d", recTargets.Code)
	}

	var targets []config.Target
	if err := json.NewDecoder(recTargets.Body).Decode(&targets); err != nil {
		t.Fatalf("failed to decode targets response: %v", err)
	}
	if len(targets) != 1 || targets[0].ID != "target-1" {
		t.Errorf("unexpected targets response: %+v", targets)
	}

	// 2. Test GET /api/series?target=target-1&res=raw
	reqSeries := httptest.NewRequest(http.MethodGet, "/api/series?target=target-1&res=raw", nil)
	recSeries := httptest.NewRecorder()
	srv.ServeHTTP(recSeries, reqSeries)

	if recSeries.Code != http.StatusOK {
		t.Errorf("expected 200 OK for /api/series, got %d", recSeries.Code)
	}

	var series []probe.ProbeResult
	if err := json.NewDecoder(recSeries.Body).Decode(&series); err != nil {
		t.Fatalf("failed to decode series response: %v", err)
	}
	if len(series) != 1 || series[0].TargetID != "target-1" {
		t.Errorf("unexpected series response: %+v", series)
	}

	// 3. Test GET / (embedded static index.html)
	reqStatic := httptest.NewRequest(http.MethodGet, "/", nil)
	recStatic := httptest.NewRecorder()
	srv.ServeHTTP(recStatic, reqStatic)

	if recStatic.Code != http.StatusOK {
		t.Errorf("expected 200 OK for /, got %d", recStatic.Code)
	}
	bodyStr := recStatic.Body.String()
	if len(bodyStr) == 0 || recStatic.Body.Len() == 0 {
		t.Errorf("expected static index.html content for /")
	}
}

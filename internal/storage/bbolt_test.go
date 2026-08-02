package storage_test

import (
	"path/filepath"
	"testing"
	"time"

	"smokeping-go/internal/probe"
	"smokeping-go/internal/storage"
)

func TestStoreOperations(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test_smokeping.db")

	store, err := storage.NewStore(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	now := time.Now().Truncate(time.Second)

	// 1. Test SaveRawResult & GetSeries ("raw")
	res1 := probe.ProbeResult{
		TargetID:      "google-dns",
		Timestamp:     now.Add(-10 * time.Minute),
		PingsSent:     20,
		PingsReceived: 20,
		LossRate:      0.0,
		Latencies:     []time.Duration{10 * time.Millisecond, 15 * time.Millisecond},
		MedianLatency: 12 * time.Millisecond,
	}

	res2 := probe.ProbeResult{
		TargetID:      "google-dns",
		Timestamp:     now.Add(-5 * time.Minute),
		PingsSent:     20,
		PingsReceived: 18,
		LossRate:      0.1,
		Latencies:     []time.Duration{12 * time.Millisecond, 18 * time.Millisecond},
		MedianLatency: 15 * time.Millisecond,
	}

	if err := store.SaveRawResult(res1); err != nil {
		t.Fatalf("failed to save raw result 1: %v", err)
	}
	if err := store.SaveRawResult(res2); err != nil {
		t.Fatalf("failed to save raw result 2: %v", err)
	}

	series, err := store.GetSeries("google-dns", "raw", now.Add(-15*time.Minute), now)
	if err != nil {
		t.Fatalf("failed to get raw series: %v", err)
	}
	if len(series) != 2 {
		t.Fatalf("expected 2 raw results, got %d", len(series))
	}
	if series[0].TargetID != "google-dns" || series[1].LossRate != 0.1 {
		t.Errorf("unexpected series data: %+v", series)
	}

	// 2. Test PurgeOldRaw
	if err := store.PurgeOldRaw("google-dns", 1); err != nil {
		t.Fatalf("failed to purge old raw results: %v", err)
	}

	seriesPurged, err := store.GetSeries("google-dns", "raw", now.Add(-15*time.Minute), now)
	if err != nil {
		t.Fatalf("failed to get raw series after purge: %v", err)
	}
	if len(seriesPurged) != 1 {
		t.Fatalf("expected 1 raw result after purge to maxCapacity=1, got %d", len(seriesPurged))
	}
	if seriesPurged[0].Timestamp.UnixMilli() != res2.Timestamp.UnixMilli() {
		t.Errorf("expected newest result to remain, got timestamp %v", seriesPurged[0].Timestamp)
	}
}

func TestHourlyConsolidation(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test_smokeping_consolidation.db")

	store, err := storage.NewStore(dbPath)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	startHour := time.Now().UTC().Truncate(time.Hour).Add(-1 * time.Hour)

	// Save 3 raw results in the window
	for i := 0; i < 3; i++ {
		res := probe.ProbeResult{
			TargetID:      "cloudflare-dns",
			Timestamp:     startHour.Add(time.Duration(i*10) * time.Minute),
			PingsSent:     10,
			PingsReceived: 10,
			LossRate:      0.0,
			Latencies:     []time.Duration{10 * time.Millisecond},
			MedianLatency: 10 * time.Millisecond,
		}
		if err := store.SaveRawResult(res); err != nil {
			t.Fatalf("failed to save raw result %d: %v", i, err)
		}
	}

	endHour := startHour.Add(1 * time.Hour)
	if err := store.ConsolidateWindow("cloudflare-dns", startHour, endHour); err != nil {
		t.Fatalf("failed to consolidate window: %v", err)
	}

	// Verify raw results were purged/archived
	rawSeries, err := store.GetSeries("cloudflare-dns", "raw", startHour, endHour.Add(-1*time.Second))
	if err != nil {
		t.Fatalf("failed to get raw series: %v", err)
	}
	if len(rawSeries) != 0 {
		t.Errorf("expected raw series to be emptied after consolidation, got %d points", len(rawSeries))
	}

	// Verify hourly aggregate result
	hourlySeries, err := store.GetSeries("cloudflare-dns", "hourly", startHour, endHour)
	if err != nil {
		t.Fatalf("failed to get hourly series: %v", err)
	}
	if len(hourlySeries) != 1 {
		t.Fatalf("expected 1 hourly aggregate point, got %d", len(hourlySeries))
	}
	if hourlySeries[0].PingsSent != 30 || hourlySeries[0].PingsReceived != 30 {
		t.Errorf("unexpected aggregated pings: sent=%d, recv=%d", hourlySeries[0].PingsSent, hourlySeries[0].PingsReceived)
	}
}

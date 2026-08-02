package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"smokeping-go/internal/config"
	"smokeping-go/internal/probe"
	"smokeping-go/internal/storage"
	"smokeping-go/internal/web"
)

func main() {
	// Parse CLI flags
	configPath := flag.String("config", "config.yaml", "Path to SmokePing YAML configuration file")
	dbPath := flag.String("db", "smokeping.db", "Path to BBolt time-series database file")
	listenPort := flag.String("port", ":8080", "HTTP Web server listen port/address")
	flag.Parse()

	log.Println("=== SmokePing Go Starting ===")

	// 1. Load Configuration
	log.Printf("[Config] Loading configuration from %q...", *configPath)
	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("[Config Error] Failed to load configuration: %v", err)
	}
	log.Printf("[Config] Successfully loaded %d targets (probe interval: %v, ping count: %d)",
		len(cfg.Targets), cfg.Global.Interval, cfg.Global.PingCount)

	// 2. Initialize BBolt Database Storage
	log.Printf("[Storage] Initializing BBolt database at %q...", *dbPath)
	store, err := storage.NewStore(*dbPath)
	if err != nil {
		log.Fatalf("[Storage Error] Failed to initialize database: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			log.Printf("[Storage Error] Error closing database: %v", err)
		}
	}()

	// 3. Create context for graceful cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup

	// 4. Initialize ICMP Probe Engine
	engineCfg := probe.EngineConfig{
		Interval:     cfg.Global.Interval,
		PingCount:    cfg.Global.PingCount,
		Timeout:      2 * time.Second,
		WorkerCount:  10,
		PingInterval: probe.DefaultPingInterval,
	}
	engine := probe.NewEngine(engineCfg, cfg.Targets)
	log.Printf("[Probe Engine] Burst of %d pings takes at most %v per target",
		cfg.Global.PingCount, engineCfg.BurstOptions().MaxBurstDuration())

	// Launch Engine Probing Loop
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("[Probe Engine] Starting ICMP probing engine...")
		if err := engine.Start(ctx); err != nil && err != context.Canceled {
			log.Printf("[Probe Engine Error] Engine stopped with error: %v", err)
		}
	}()

	// 5. Ingestion Loop: Store Probe Results into BBolt
	wg.Add(1)
	go func() {
		defer wg.Done()
		for res := range engine.Results() {
			if err := store.SaveRawResult(res); err != nil {
				log.Printf("[Storage Error] Failed to save raw result for target %s: %v", res.TargetID, err)
				continue
			}

			if err := store.PurgeOldRaw(res.TargetID, cfg.Global.RawCapacity); err != nil {
				log.Printf("[Storage Error] Failed to purge old raw metrics for target %s: %v", res.TargetID, err)
			}

			log.Printf("[Probe Result] Target: %-15s | Received: %2d/%2d | Loss: %5.1f%% | Median RTT: %v",
				res.TargetID, res.PingsReceived, res.PingsSent, res.LossRate*100, res.MedianLatency)
		}
	}()

	// 6. Background Goroutine for Hourly RRA Consolidation
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				log.Println("[Consolidation] Running hourly RRA metric aggregation...")
				for _, target := range cfg.Targets {
					if err := store.ConsolidateHourly(target.ID); err != nil {
						log.Printf("[Consolidation Error] Target %s consolidation failed: %v", target.ID, err)
					} else {
						log.Printf("[Consolidation] Consolidated target %s", target.ID)
					}
				}
			}
		}
	}()

	// 7. Start HTTP Web Server
	webServer, err := web.NewServer(store, cfg)
	if err != nil {
		log.Fatalf("[Web Server Error] Failed to create web server: %v", err)
	}

	go func() {
		log.Printf("[Web Server] Listening on http://localhost%s", *listenPort)
		if err := webServer.Start(*listenPort); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[Web Server Error] Server failed: %v", err)
		}
	}()

	// 8. Intercept System Signals for Graceful Shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	sig := <-sigChan
	log.Printf("[Shutdown] Signal %v received. Stopping services gracefully...", sig)

	// Step A: Cancel context to stop engine and workers
	cancel()

	// Step B: Graceful shutdown of HTTP server
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := webServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("[Shutdown Error] HTTP server shutdown error: %v", err)
	} else {
		log.Println("[Shutdown] HTTP server stopped successfully.")
	}

	// Step C: Wait for goroutines to complete
	wg.Wait()
	log.Println("[Shutdown] All background workers stopped.")
	log.Println("=== SmokePing Go Shutdown Complete ===")
}

/*
================================================================================
                      BUILD AND RUN INSTRUCTIONS
================================================================================

1. Build the SmokePing binary:
   $ go build -o smokeping ./cmd/smokeping

2. Grant ICMP raw socket privileges to the binary (Linux non-root execution):
   $ sudo setcap cap_net_raw=+ep ./smokeping

3. Execute SmokePing:
   $ ./smokeping -config config.yaml -db smokeping.db -port :8080

4. Access the Web Dashboard:
   Open your browser at http://localhost:8080

================================================================================
*/

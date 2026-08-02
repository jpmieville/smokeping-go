# SmokePing Go 🚀

A lightweight, high-performance, pure-Go clone of SmokePing designed for network latency and packet loss monitoring. SmokePing Go collects ICMP ping metrics across multiple target hosts, stores them in an embedded BBolt time-series database with Round Robin Archive (RRA) consolidation, and renders interactive, dark-mode latency graphs using **uPlot**.

---

## ✨ Features

- **ICMP Probe Engine**: Sends ICMP Echo Request bursts across IPv4 (`ip4:icmp`) and IPv6 (`ip6:ipv6-icmp`) with unprivileged UDP fallback (`udp4`/`udp6`).
- **Concurrent Worker Pool**: Parallel probing across configured targets with zero system overload.
- **Embedded Time-Series Storage**: Uses **BBolt** key-value storage (`go.etcd.io/bbolt`) with lexicographically sortable timestamp keys for fast range scans.
- **Hourly RRA Downsampling**: Automatic background consolidation of 1-minute raw data into hourly Round Robin Archives.
- **Interactive uPlot Dashboard**: Embedded modern dark-mode frontend showcasing:
  - **Median Latency Line** (in cyan/blue).
  - **Smoke Band Effect** (translucent red shading representing latency variation up to Max RTT).
  - **Packet Loss Rate** (translucent red vertical bars on a secondary 0–100% Y-axis).
  - **Auto-refresh**: Automatic polling every 10 seconds.
- **Single-Binary Deployment**: Static web assets embedded directly into the Go executable via `//go:embed`.

---

## 🏗️ Architecture & Project Structure

```
smokeping-go/
├── cmd/
│   └── smokeping/
│       └── main.go           # Main application entry point & signal orchestration
├── config.yaml               # YAML configuration file
├── go.mod                    # Go module dependencies
├── internal/
│   ├── config/
│   │   ├── config.go         # Config structs & YAML parser
│   │   └── config_test.go    # Config unit tests
│   ├── probe/
│   │   ├── icmp.go           # ICMP packet builder, burst engine & worker pool
│   │   └── icmp_test.go      # Probe & median calculation unit tests
│   ├── storage/
│   │   ├── bbolt.go          # BBolt database storage & RRA consolidation
│   │   └── bbolt_test.go     # Storage & purge unit tests
│   └── web/
│       ├── server.go         # HTTP Web API router & static handler
│       ├── server_test.go    # HTTP endpoint unit tests
│       └── static/
│           └── index.html    # Modern uPlot dark mode web interface
└── README.md
```

---

## ⚙️ Configuration (`config.yaml`)

```yaml
# SmokePing Go Configuration File

global:
  interval: 60s          # Probe frequency per target
  ping_count: 20         # Number of ICMP pings per burst cycle
  raw_capacity: 3600     # Maximum raw 1-minute points retained per target
  hourly_capacity: 8760  # Maximum hourly RRA points retained per target

targets:
  - id: google-dns
    name: "Google Primary DNS"
    address: "8.8.8.8"

  - id: cloudflare-dns
    name: "Cloudflare DNS"
    address: "1.1.1.1"

  - id: quad9-dns
    name: "Quad9 DNS"
    address: "9.9.9.9"

  - id: local-gateway
    name: "Local Gateway"
    address: "192.168.1.1"
```

---

## 🚀 Quick Start

### 1. Build the Binary
```bash
go build -o smokeping ./cmd/smokeping
```

### 2. Grant ICMP Capabilities (Linux Non-Root Execution)
To allow the binary to open raw ICMP sockets without requiring `root` / `sudo`:
```bash
sudo setcap cap_net_raw=+ep ./smokeping
```

### 3. Run SmokePing Go
```bash
./smokeping -config config.yaml -db smokeping.db -port :8080
```

#### Command-Line Flags
- `-config`: Path to YAML configuration file (default: `"config.yaml"`).
- `-db`: Path to BBolt database file (default: `"smokeping.db"`).
- `-port`: HTTP server listen address (default: `":8080"`).

### 4. Access Dashboard
Open your browser and navigate to:
```
http://localhost:8080
```

---

## 📡 REST API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/` | Embedded uPlot Web Dashboard |
| `GET` | `/api/targets` | JSON list of configured targets (`id`, `name`, `address`) |
| `GET` | `/api/series?target={id}&res={raw\|hourly}&start={ISO}&end={ISO}` | Time-series data points ordered chronologically |

---

## 🧪 Running Unit Tests

Run the unit test suite across all packages:

```bash
go test -v ./...
```

---

## 📄 License

Distributed under the MIT License.

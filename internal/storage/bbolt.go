package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	bbolt "go.etcd.io/bbolt"

	"smokeping-go/internal/probe"
)

var (
	rawBucket    = []byte("raw")
	hourlyBucket = []byte("hourly")
)

// Store encapsulates the BBolt database instance for SmokePing metrics storage.
type Store struct {
	db *bbolt.DB
}

// NewStore opens or creates a BBolt database at dbPath and initializes required buckets.
func NewStore(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil && filepath.Dir(dbPath) != "." {
		return nil, fmt.Errorf("failed to create storage directory: %w", err)
	}

	db, err := bbolt.Open(dbPath, 0600, &bbolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("failed to open bbolt database at %q: %w", dbPath, err)
	}

	// Initialize buckets
	err = db.Update(func(tx *bbolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(rawBucket); err != nil {
			return fmt.Errorf("failed to create raw bucket: %w", err)
		}
		if _, err := tx.CreateBucketIfNotExists(hourlyBucket); err != nil {
			return fmt.Errorf("failed to create hourly bucket: %w", err)
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	return &Store{db: db}, nil
}

// Close closes the underlying BBolt database.
func (s *Store) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// makeKey formats a sortable BBolt key for a given target ID and timestamp.
// Example format: "targetID:0001770000000"
func makeKey(targetID string, t time.Time) []byte {
	return []byte(fmt.Sprintf("%s:%013d", targetID, t.UTC().UnixMilli()))
}

// targetPrefix returns the key prefix byte slice for a target ID.
func targetPrefix(targetID string) []byte {
	return []byte(fmt.Sprintf("%s:", targetID))
}

// SaveRawResult stores a single ProbeResult into the raw bucket.
func (s *Store) SaveRawResult(result probe.ProbeResult) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("failed to marshal ProbeResult: %w", err)
	}

	key := makeKey(result.TargetID, result.Timestamp)

	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(rawBucket)
		if b == nil {
			return errors.New("raw bucket not initialized")
		}
		return b.Put(key, data)
	})
}

// PurgeOldRaw enforces a ring-buffer capacity limit per targetID in the raw bucket.
// If the number of raw metrics for targetID exceeds maxCapacity, the oldest entries are deleted.
func (s *Store) PurgeOldRaw(targetID string, maxCapacity int) error {
	if maxCapacity <= 0 {
		return nil
	}

	prefix := targetPrefix(targetID)

	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(rawBucket)
		if b == nil {
			return errors.New("raw bucket not initialized")
		}

		c := b.Cursor()
		var keys [][]byte

		for k, _ := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, _ = c.Next() {
			kCopy := make([]byte, len(k))
			copy(kCopy, k)
			keys = append(keys, kCopy)
		}

		if len(keys) > maxCapacity {
			overflow := len(keys) - maxCapacity
			for i := 0; i < overflow; i++ {
				if err := b.Delete(keys[i]); err != nil {
					return fmt.Errorf("failed to purge old key %s: %w", string(keys[i]), err)
				}
			}
		}

		return nil
	})
}

// ConsolidateHourly aggregates raw probe data from the last completed hour for a targetID,
// stores the consolidated metric in the hourly bucket, and purges the processed raw points.
func (s *Store) ConsolidateHourly(targetID string) error {
	now := time.Now().UTC()
	endHour := now.Truncate(time.Hour)
	startHour := endHour.Add(-1 * time.Hour)

	return s.ConsolidateWindow(targetID, startHour, endHour)
}

// ConsolidateWindow aggregates raw probe data between start and end for a targetID into the hourly bucket.
func (s *Store) ConsolidateWindow(targetID string, start, end time.Time) error {
	prefix := targetPrefix(targetID)
	startKey := makeKey(targetID, start)
	endKey := makeKey(targetID, end)

	var rawPoints []probe.ProbeResult
	var keysToDelete [][]byte

	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(rawBucket)
		if b == nil {
			return errors.New("raw bucket not initialized")
		}

		c := b.Cursor()
		for k, v := c.Seek(startKey); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if bytes.Compare(k, endKey) >= 0 {
				break
			}

			var res probe.ProbeResult
			if err := json.Unmarshal(v, &res); err != nil {
				continue
			}

			rawPoints = append(rawPoints, res)
			kCopy := make([]byte, len(k))
			copy(kCopy, k)
			keysToDelete = append(keysToDelete, kCopy)
		}
		return nil
	})

	if err != nil {
		return err
	}

	if len(rawPoints) == 0 {
		// No raw points to aggregate for this window
		return nil
	}

	// Calculate hourly aggregate metrics
	var totalPingsSent, totalPingsReceived int
	var sumLossRate float64
	var sumMedianLatency time.Duration
	var validLatencies []time.Duration

	for _, pt := range rawPoints {
		totalPingsSent += pt.PingsSent
		totalPingsReceived += pt.PingsReceived
		sumLossRate += pt.LossRate
		sumMedianLatency += pt.MedianLatency
		validLatencies = append(validLatencies, pt.Latencies...)
	}

	count := float64(len(rawPoints))
	avgLossRate := sumLossRate / count
	avgMedianLatency := time.Duration(float64(sumMedianLatency) / count)

	sort.Slice(validLatencies, func(i, j int) bool {
		return validLatencies[i] < validLatencies[j]
	})

	aggregated := probe.ProbeResult{
		TargetID:      targetID,
		Timestamp:     start.UTC(),
		PingsSent:     totalPingsSent,
		PingsReceived: totalPingsReceived,
		LossRate:      avgLossRate,
		Latencies:     validLatencies,
		MedianLatency: avgMedianLatency,
	}

	aggData, err := json.Marshal(aggregated)
	if err != nil {
		return fmt.Errorf("failed to marshal hourly aggregated ProbeResult: %w", err)
	}

	hourlyKey := makeKey(targetID, start)

	return s.db.Update(func(tx *bbolt.Tx) error {
		hBucket := tx.Bucket(hourlyBucket)
		if hBucket == nil {
			return errors.New("hourly bucket not initialized")
		}

		if err := hBucket.Put(hourlyKey, aggData); err != nil {
			return fmt.Errorf("failed to save hourly aggregate: %w", err)
		}

		// Clean up archived raw data
		rBucket := tx.Bucket(rawBucket)
		if rBucket != nil {
			for _, k := range keysToDelete {
				_ = rBucket.Delete(k)
			}
		}

		return nil
	})
}

// GetSeries queries time-series data for a given targetID and resolution ("raw" or "hourly")
// within the time range [start, end].
func (s *Store) GetSeries(targetID string, resolution string, start time.Time, end time.Time) ([]probe.ProbeResult, error) {
	var targetBucket []byte
	switch strings.ToLower(resolution) {
	case "raw":
		targetBucket = rawBucket
	case "hourly":
		targetBucket = hourlyBucket
	default:
		return nil, fmt.Errorf("invalid resolution %q: must be 'raw' or 'hourly'", resolution)
	}

	prefix := targetPrefix(targetID)
	startKey := makeKey(targetID, start)
	endKey := makeKey(targetID, end)

	var results []probe.ProbeResult

	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(targetBucket)
		if b == nil {
			return fmt.Errorf("bucket %s not initialized", string(targetBucket))
		}

		c := b.Cursor()
		for k, v := c.Seek(startKey); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			if bytes.Compare(k, endKey) > 0 {
				break
			}

			var res probe.ProbeResult
			if err := json.Unmarshal(v, &res); err != nil {
				return fmt.Errorf("failed to unmarshal time series entry: %w", err)
			}

			results = append(results, res)
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	return results, nil
}

package main

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"strconv"
	"sync"
	"time"
)

var deviceIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type deviceResult struct {
	connected    bool
	attempted    int
	acknowledged int
	err          error
}

type fleetResult struct {
	connected     int
	peakConnected int
	failed        int
	attempted     int
	acknowledged  int
}

type measurementWindow struct {
	start time.Time
	end   time.Time
}

func (w measurementWindow) includes(observedAt time.Time) bool {
	return w.start.IsZero() || (!observedAt.Before(w.start) && observedAt.Before(w.end))
}

type connectionStats struct {
	mu     sync.Mutex
	active int
	peak   int
}

func (s *connectionStats) opened() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active++
	s.peak = max(s.peak, s.active)
}

func (s *connectionStats) closed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
}

func deviceIDs(base string, count int) ([]string, error) {
	if count < 1 {
		return nil, fmt.Errorf("device count must be positive")
	}
	if !deviceIDPattern.MatchString(base) {
		return nil, fmt.Errorf("invalid device ID %q", base)
	}
	if count == 1 {
		return []string{base}, nil
	}
	if len(base)+1+len(strconv.Itoa(count)) > 64 {
		return nil, fmt.Errorf("device ID %q is too long after adding a fleet suffix", base)
	}
	ids := make([]string, count)
	for i := range ids {
		ids[i] = base + "-" + strconv.Itoa(i+1)
	}
	return ids, nil
}

func runFleet(ctx context.Context, ids []string, runDevice func(context.Context, string, *connectionStats) deviceResult) fleetResult {
	connections := &connectionStats{}
	results := make(chan deviceResult)
	for _, id := range ids {
		go func() {
			result := runDevice(ctx, id, connections)
			if result.err != nil {
				log.Printf("device %s failed: %v", id, result.err)
			}
			results <- result
		}()
	}

	// The coordinator receives one result after each device has finished.
	total := fleetResult{}
	for range ids {
		result := <-results
		if result.connected {
			total.connected++
		}
		if result.err != nil {
			total.failed++
		}
		total.attempted += result.attempted
		total.acknowledged += result.acknowledged
	}
	total.peakConnected = connections.peak
	return total
}

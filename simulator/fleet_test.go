package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMeasurementWindowIncludesStartAndExcludesEnd(t *testing.T) {
	start := time.Unix(10, 0)
	end := start.Add(time.Second)
	window := measurementWindow{start: start, end: end}
	if window.includes(start.Add(-time.Microsecond)) || !window.includes(start) ||
		!window.includes(end.Add(-time.Microsecond)) || window.includes(end) {
		t.Fatal("measurement window must include its start and exclude its end")
	}
	if !(measurementWindow{}).includes(start) {
		t.Fatal("a regular run should count every reading")
	}
}

func TestDeviceIDs(t *testing.T) {
	single, err := deviceIDs("demo", 1)
	if err != nil || !slices.Equal(single, []string{"demo"}) {
		t.Fatalf("unexpected single device ID: %v, %v", single, err)
	}
	fleet, err := deviceIDs("demo", 3)
	if err != nil || !slices.Equal(fleet, []string{"demo-1", "demo-2", "demo-3"}) {
		t.Fatalf("unexpected fleet IDs: %v, %v", fleet, err)
	}
	if _, err := deviceIDs("demo/invalid", 1); err == nil {
		t.Fatal("accepted a slash in a device ID")
	}
	if _, err := deviceIDs(strings.Repeat("a", 63), 2); err == nil {
		t.Fatal("accepted a device ID that exceeds 64 characters with its suffix")
	}
}

func TestFleetRunsDevicesConcurrentlyAndTotalsResults(t *testing.T) {
	ids, err := deviceIDs("fleet", 200)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{}, len(ids))
	release := make(chan struct{})
	finished := make(chan fleetResult, 1)
	go func() {
		finished <- runFleet(ctx, ids, func(ctx context.Context, id string, connections *connectionStats) deviceResult {
			connections.opened()
			defer connections.closed()
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return deviceResult{connected: true, err: ctx.Err()}
			case <-release:
			}
			if id == "fleet-1" {
				return deviceResult{connected: true, attempted: 2, acknowledged: 1, err: errors.New("publish failed")}
			}
			return deviceResult{connected: true, attempted: 2, acknowledged: 2}
		})
	}()
	for range ids {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("the fleet did not start all devices concurrently")
		}
	}
	close(release)
	select {
	case total := <-finished:
		want := fleetResult{connected: 200, peakConnected: 200, failed: 1, attempted: 400, acknowledged: 399}
		if total != want {
			t.Fatalf("fleet result = %+v, want %+v", total, want)
		}
	case <-ctx.Done():
		t.Fatal("the fleet did not collect all device results")
	}
}

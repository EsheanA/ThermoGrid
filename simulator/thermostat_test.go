package main

import (
	"math"
	"regexp"
	"testing"
	"time"
)

func TestHeatingRaisesTemperatureAndReportsEnergyUse(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("local", -8*60*60))
	device := newThermostat("demo-1", start)
	sampleTime := start.Add(30 * time.Second)
	first := device.sample(sampleTime)
	if first.IndoorCelsius <= 19.5 || first.HVACState != "HEATING" {
		t.Fatalf("expected active heating, got %+v", first)
	}
	if want := heaterWatts * (30 * time.Second).Hours(); math.Abs(first.EstimatedEnergyWh-want) > 1e-9 {
		t.Fatalf("energy = %v Wh, want %v Wh", first.EstimatedEnergyWh, want)
	}
	if first.DeviceID != "demo-1" || !first.ObservedAt.Equal(sampleTime) || first.ObservedAt.Location() != time.UTC {
		t.Fatalf("wrong sample identity or timestamp: %+v", first)
	}

	second := device.sample(sampleTime.Add(time.Second))
	v4 := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	if !v4.MatchString(first.EventID) || !v4.MatchString(second.EventID) || first.EventID == second.EventID {
		t.Fatalf("expected two distinct v4 UUIDs, got %q and %q", first.EventID, second.EventID)
	}
}

func TestHeaterStaysIdleUntilLowerThreshold(t *testing.T) {
	start := time.Unix(0, 0)
	device := newThermostat("demo-1", start)
	off := device.sample(start.Add(20 * time.Minute))
	if off.HVACState != "IDLE" || off.IndoorCelsius < targetCelsius+deadbandCelsius {
		t.Fatalf("heater should switch off at the upper threshold: %+v", off)
	}

	cooling := device.sample(start.Add(22 * time.Minute))
	if cooling.HVACState != "IDLE" || cooling.EstimatedEnergyWh != 0 {
		t.Fatalf("heater should stay off while cooling above the lower threshold: %+v", cooling)
	}

	on := device.sample(start.Add(40 * time.Minute))
	if on.HVACState != "HEATING" || on.EstimatedEnergyWh != 0 || on.IndoorCelsius > targetCelsius-deadbandCelsius {
		t.Fatalf("heater should turn on again after an idle interval: %+v", on)
	}
}

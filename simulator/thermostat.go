package main

import (
	"crypto/rand"
	"fmt"
	"math"
	"time"
)

type telemetry struct {
	EventID           string    `json:"eventId"`
	DeviceID          string    `json:"deviceId"`
	ObservedAt        time.Time `json:"observedAt"`
	IndoorCelsius     float64   `json:"indoorCelsius"`
	TargetCelsius     float64   `json:"targetCelsius"`
	HumidityPercent   float64   `json:"humidityPercent"`
	HVACState         string    `json:"hvacState"`
	EstimatedEnergyWh float64   `json:"estimatedEnergyWh"`
}

const (
	targetCelsius    = 21.0
	deadbandCelsius  = 0.25
	outdoorCelsius   = 8.0
	heaterWatts      = 2000.0
	thermalTime      = 2 * time.Hour
	heatingLift      = 27.0
	relativeHumidity = 45.0
)

type thermostat struct {
	deviceID           string
	indoorCelsius      float64
	heating            bool
	previousObservedAt time.Time
}

func newThermostat(deviceID string, now time.Time) thermostat {
	return thermostat{deviceID: deviceID, indoorCelsius: 19.5, heating: true, previousObservedAt: now}
}

func (t *thermostat) sample(now time.Time) telemetry {
	elapsed := now.Sub(t.previousObservedAt)
	t.previousObservedAt = now
	equilibrium := outdoorCelsius
	energyWh := 0.0
	if t.heating {
		equilibrium += heatingLift
		energyWh = heaterWatts * elapsed.Hours()
	}
	t.indoorCelsius += (equilibrium - t.indoorCelsius) * -math.Expm1(-elapsed.Seconds()/thermalTime.Seconds())

	// Hysteresis keeps the heater from rapidly switching near the setpoint.
	if t.indoorCelsius >= targetCelsius+deadbandCelsius {
		t.heating = false
	} else if t.indoorCelsius <= targetCelsius-deadbandCelsius {
		t.heating = true
	}

	state := "IDLE"
	if t.heating {
		state = "HEATING"
	}
	return telemetry{
		EventID: newUUID(), DeviceID: t.deviceID, ObservedAt: now.UTC(),
		IndoorCelsius: t.indoorCelsius, TargetCelsius: targetCelsius,
		HumidityPercent: relativeHumidity, HVACState: state, EstimatedEnergyWh: energyWh,
	}
}

func newUUID() string {
	var id [16]byte
	rand.Read(id[:])
	id[6] = (id[6] & 0x0f) | 0x40 // UUID version 4.
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 9562 variant.
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

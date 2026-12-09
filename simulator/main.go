package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const (
	mqttTimeout      = 5 * time.Second
	qos              = 1
	windowTimeFormat = "2006-01-02T15:04:05.000000Z07:00"
)

func main() {
	broker := os.Getenv("THERMOGRID_MQTT_URL")
	if broker == "" {
		broker = "tcp://127.0.0.1:1883"
	}
	flag.StringVar(&broker, "broker", broker, "MQTT broker URL")
	deviceID := flag.String("device-id", "thermostat-001", "device ID for one thermostat, or ID prefix for a fleet")
	devices := flag.Int("devices", 1, "number of thermostats to simulate")
	interval := flag.Duration("interval", time.Second, "publishing interval per thermostat, e.g. 500ms or 2s")
	count := flag.Int("count", 0, "readings per thermostat, or 0 to run until interrupted")
	warmup := flag.Duration("warmup", 0, "unmeasured publishing time before a timed run")
	duration := flag.Duration("duration", 0, "measurement duration after warm-up")
	flag.Parse()

	if flag.NArg() != 0 || *count < 0 || *interval <= 0 || *warmup < 0 || *duration < 0 ||
		(*duration == 0 && *warmup != 0) || (*duration > 0 && *count != 0) {
		flag.Usage()
		os.Exit(2)
	}
	ids, err := deviceIDs(*deviceID, *devices)
	if err != nil {
		log.Print(err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	window := measurementWindow{}
	if *duration > 0 {
		window.start = time.Now().Add(*warmup).Truncate(time.Microsecond)
		window.end = window.start.Add(*duration).Truncate(time.Microsecond)
		if !window.end.After(window.start) {
			log.Print("measurement duration must cover at least one microsecond")
			os.Exit(2)
		}
		runContext, cancel := context.WithDeadline(ctx, window.end)
		defer cancel()
		ctx = runContext
		fmt.Printf("Benchmark window start=%s end=%s\n",
			window.start.UTC().Format(windowTimeFormat), window.end.UTC().Format(windowTimeFormat))
	}
	config := simulationConfig{
		broker: broker, interval: *interval, count: *count, window: window,
		logEachReading: *devices == 1 && *duration == 0,
	}
	result := runFleet(ctx, ids, func(ctx context.Context, id string, connections *connectionStats) deviceResult {
		return simulate(ctx, id, config, connections)
	})
	fmt.Printf("Fleet summary requested=%d connected=%d peak_connected=%d failed=%d attempted=%d acknowledged=%d\n",
		len(ids), result.connected, result.peakConnected, result.failed, result.attempted, result.acknowledged)
	if result.failed > 0 {
		os.Exit(1)
	}
}

type simulationConfig struct {
	broker         string
	interval       time.Duration
	count          int
	window         measurementWindow
	logEachReading bool
}

func simulate(ctx context.Context, deviceID string, config simulationConfig, connections *connectionStats) deviceResult {
	result := deviceResult{}
	if ctx.Err() != nil {
		return result
	}
	options := mqtt.NewClientOptions().
		AddBroker(config.broker).
		SetClientID("thermogrid-device-" + newUUID()).
		SetProtocolVersion(4). // MQTT 3.1.1.
		SetConnectTimeout(mqttTimeout).
		SetWriteTimeout(mqttTimeout).
		SetAutoReconnect(false)
	client := mqtt.NewClient(options)
	if token := client.Connect(); !token.WaitTimeout(mqttTimeout + time.Second) {
		result.err = fmt.Errorf("connect to MQTT: timeout")
		return result
	} else if err := token.Error(); err != nil {
		result.err = fmt.Errorf("connect to MQTT: %w", err)
		return result
	}
	result.connected = true
	connections.opened()
	defer func() {
		client.Disconnect(250)
		connections.closed()
	}()

	device := newThermostat(deviceID, time.Now())
	topic := "thermogrid/v1/devices/" + deviceID + "/telemetry"
	ticker := time.NewTicker(config.interval)
	defer ticker.Stop()

	for config.count == 0 || result.acknowledged < config.count {
		select {
		case <-ctx.Done():
			return result
		case <-ticker.C:
		}

		now := time.Now()
		if !config.window.end.IsZero() && !now.Before(config.window.end) {
			return result
		}
		event := device.sample(now)
		// Align the timestamp with PostgreSQL's microsecond precision.
		event.ObservedAt = event.ObservedAt.Truncate(time.Microsecond)
		measured := config.window.includes(event.ObservedAt)
		payload, err := json.Marshal(event)
		if err != nil {
			result.err = fmt.Errorf("encode event %s: %w", event.EventID, err)
			return result
		}
		if measured {
			result.attempted++
		}
		token := client.Publish(topic, qos, false, payload)
		if !token.WaitTimeout(mqttTimeout) {
			result.err = fmt.Errorf("waiting for broker acknowledgment for %s: timeout", event.EventID)
			return result
		}
		if err := token.Error(); err != nil {
			result.err = fmt.Errorf("publish event %s: %w", event.EventID, err)
			return result
		}
		if measured {
			result.acknowledged++
		}
		if config.logEachReading {
			log.Printf("Broker acknowledged event_id=%s device_id=%s indoor_celsius=%.3f", event.EventID, deviceID, event.IndoorCelsius)
		}
	}
	return result
}

# ThermoGrid

ThermoGrid is an IoT backend for simulated smart thermostats. A Go fleet sends readings over MQTT, and a Java 21 Spring Boot service validates and stores them in PostgreSQL.

In two load tests with 1,000 concurrent devices, batched writes increased committed throughput by **35–36%** and cut p99 commit latency by **57–74%**. The repeat reached **9,999.6 committed readings/s**. See the [benchmark results](#benchmark-results) for the workload, delivery counts, and commands.

## Why I built this

I wanted to see what happens when a fleet of connected devices publishes faster than a backend can write to its database. ThermoGrid lets me run the same workload against single-row and batched writes and check the results against the readings that PostgreSQL actually stored.

## Features

- Simulated thermostats with configurable fleet size, publishing interval, and run length. Each thermostat models temperature drift, heater switching, and estimated energy use.
- Two ingestion modes with a configurable queue, batch size, flush interval, and worker count in batch mode.
- An end-to-end smoke test that verifies the number of distinct readings stored for each device.
- A benchmark runner that reports committed throughput, latency percentiles, delivery gaps, database transactions, and container resource usage.

## Tech stack

- **Java 21 and Spring Boot** for the ingestion service
- **Go** for the thermostat simulator
- **MQTT, Eclipse Mosquitto, and Eclipse Paho** for message delivery
- **PostgreSQL, JDBC, and HikariCP** for storage and connection pooling
- **Docker Compose, Python, JUnit, and Go tests** for running and testing the system

## Architecture

- [Simulator](simulator/) runs one goroutine, MQTT connection, and publishing timer per thermostat. Each device waits for its own broker acknowledgment before sending its next reading.
- [Mosquitto](infra/mosquitto/) routes device telemetry to the Java subscriber.
- [Java backend](backend/) validates readings and writes them directly or through a bounded FIFO and batch workers.
- PostgreSQL stores the readings and provides transaction commit timestamps to the [benchmark report](scripts/baseline-report.sql).

## How it works

1. A thermostat publishes a JSON reading with an event UUID and timestamp to `thermogrid/v1/devices/{deviceId}/telemetry` at MQTT QoS 1.
2. The Java service subscribes to `thermogrid/v1/devices/+/telemetry`. It checks field ranges and verifies that the device ID in the payload matches the topic. Invalid readings are logged and discarded.
3. In direct mode, the MQTT callback performs one autocommit insert per reading. In batch mode, workers collect readings until they reach the batch limit or the oldest reading reaches its flush deadline. Each batch commits in one transaction.
4. Java acknowledges deliveries to Mosquitto after the relevant database commit. Batch acknowledgments follow receive order, so a worker can finish its write and still wait for an older batch before acknowledging.

## Running the project

Use Docker Engine with the Docker Compose plugin. Run the commands from the repository root.

### 1. Start the stack and run a smoke test

```sh
sh scripts/smoke-test.sh
```

The script builds and starts the services, waits for the Java subscriber, and checks that five distinct readings from a fresh device ID reached PostgreSQL. The build runs the Java and Go tests. If port 1883 is already in use, change the loopback port mapping in `compose.yaml`.

### 2. Inspect stored readings

```sh
docker compose exec postgres psql -U thermogrid -d thermogrid -c \
  'SELECT device_id, event_id, observed_at, indoor_celsius, hvac_state, estimated_energy_wh FROM telemetry ORDER BY id DESC LIMIT 10;'
```

### 3. Stop the stack

```sh
docker compose down
```

The named PostgreSQL volume keeps readings between runs. With Java 21, Maven, and Go 1.24+ installed locally, you can run the unit tests directly.

```sh
mvn -f backend/pom.xml test
(cd simulator && go test ./...)
```

## Example capabilities

### Simulate a larger fleet

Run the smoke test with 200 devices and five readings each. It checks that the connections overlap and that the database contains five distinct readings per device.

```sh
sh scripts/smoke-test.sh 200 5
```

Once the backend is running, use the simulator directly to change how often devices publish. The default interval is one second. A count of zero runs until interrupted. Use `-warmup` and `-duration` for timed workloads.

```sh
docker compose run --rm simulator -device-id thermostat-001 -count 5
docker compose run --rm simulator -device-id lab -devices 200 -interval 500ms -count 5
```

### Compare direct and batched writes

The stack starts in direct mode by default. Select batch mode for the smoke test, or run the benchmark with Python 3.10+ to compare both modes on fresh Compose stacks and databases.

```sh
THERMOGRID_INGESTION_MODE=batch sh scripts/smoke-test.sh 200 5
python3 scripts/benchmark.py --mode both --devices 1000 --interval-ms 100 --seconds 20
```

The benchmark uses the same workload, warm-up, measurement window, drain period, and Docker resource allocation for each mode. It saves JSON summaries, logs, and CPU and memory samples under `benchmark-results/`.

| Benchmark option | Compose environment | Default |
| --- | --- | ---: |
| `--batch-size` | `THERMOGRID_INGESTION_BATCH_SIZE` | 16 readings |
| `--flush-ms` | `THERMOGRID_INGESTION_FLUSH_MS` | 2 ms |
| `--workers` | `THERMOGRID_INGESTION_WORKERS` | 2 workers |
| `--queue-capacity` | `THERMOGRID_INGESTION_QUEUE_CAPACITY` | 256 readings |

### Benchmark results

Both comparisons ran on an Apple Silicon Mac with Docker Engine 28.3.3, eight CPUs, and 7.65 GiB allocated to Docker. Each run targeted 10,000 publishes/s from 1,000 concurrent devices, with five seconds of warm-up, a 20-second measurement window, and a five-second drain.

| Run | Direct commits/s | Batched commits/s | Direct p99 | Batched p99 | Missing after drain, direct | Missing after drain, batched |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 7,326.50 | 9,893.65 | 172.0 ms | 73.8 ms | 52,618 | 2,127 |
| Repeat | 7,374.40 | 9,999.60 | 157.6 ms | 41.5 ms | 51,584 | 0 |

In the repeat, the batched run stored all **200,000 distinct readings** by the drain deadline. Eight committed after the measurement window. The direct run attempted 200,107 publishes. The p99 figures cover readings that committed.

<details>
<summary>Measurement definitions, baseline runs, and resource samples</summary>

| Measurement | Definition |
| --- | --- |
| Attempted and acknowledged | Publications generated in the measurement window and the subset the broker acknowledged. |
| Persisted events per second | Unique measured events with a PostgreSQL commit timestamp inside the measurement window, divided by the window length. |
| Delivery and backlog | The report counts duplicate rows, commits after the measurement window, and publish attempts without an observed unique row by the drain deadline. A reading may arrive after that deadline. |
| p50, p95, p99 latency | Device-generated timestamp to the first PostgreSQL commit timestamp for each unique reading observed by the drain deadline. PostgreSQL records this timestamp during commit. The measurement ends before the database response reaches Java. |
| Database writes | Distinct insertion transactions and measured rows per transaction. The direct-write path uses one autocommit insert per reading. |
| CPU and memory | Docker samples for Java, PostgreSQL and Mosquitto taken inside the measurement window. Reported memory is peak sampled usage. |

Measured on an Apple Silicon Mac with Docker Engine 28.3.3, eight CPUs and 7.65 GiB available to Docker. Each row is one run with five seconds of warm-up and a five-second drain.

| Peak connections | Interval | Window | Attempted | Committed in window | Commits/s | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1 s | 15 s | 1,500 | 1,500 | 100 | 20.0 ms | 39.4 ms | 49.0 ms |
| 500 | 1 s | 15 s | 7,500 | 7,500 | 500 | 53.9 ms | 88.2 ms | 95.9 ms |
| 1,000 | 250 ms | 20 s | 80,000 | 80,000 | 4,000 | 58.8 ms | 110.9 ms | 144.0 ms |
| 1,000 | 100 ms | 20 s | 200,000 | 145,243 | 7,262.15 | 114.5 ms | 143.5 ms | 194.1 ms |

The first three runs observed zero missing readings and duplicate rows. At 10,000 attempted readings/s, Mosquitto acknowledged all 200,000 publishes and PostgreSQL committed 146,278 by the drain deadline, including 1,035 after the measurement window. The other 53,722 readings (26.86%) were absent at that deadline. The latency percentiles cover readings that committed. Every persisted reading used one insert transaction, with zero duplicate rows observed across all four runs.

| Load attempted | Java mean CPU / peak RAM | PostgreSQL mean CPU / peak RAM | Mosquitto mean CPU / peak RAM |
| ---: | ---: | ---: | ---: |
| 4,000/s | 29.79% / 242.5 MiB | 16.83% / 52.8 MiB | 7.29% / 10.61 MiB |
| 10,000/s | 51.81% / 242.5 MiB | 28.69% / 62.41 MiB | 13.3% / 10.85 MiB |

Each resource result above uses six Docker samples. Increasing the send rate at the same connection count increased both latency and the delivery gap. Java processes callbacks serially and waits for a database write on each one, making the serial write path the first optimization candidate. The run recorded zero insert failures. It shows a gap between broker acknowledgments and database commits without isolating the exact point at which individual messages disappeared.

### First direct-versus-batch comparison

| Measurement | Direct | Batch size 16, 2 workers |
| --- | ---: | ---: |
| Persisted readings/s during the window | 7,326.50 | 9,893.65 |
| Readings present by the drain deadline | 147,382 | 197,873 |
| Readings absent at the drain deadline | 52,618 | 2,127 |
| p50 commit latency | 95.5 ms | 14.2 ms |
| p95 commit latency | 138.7 ms | 32.9 ms |
| p99 commit latency | 172.0 ms | 73.8 ms |
| Insert transactions for persisted readings | 147,382 | 12,925 |
| Mean readings per transaction | 1.0 | 15.3 |
| Java mean sampled CPU / peak RAM | 51.84% / 250.3 MiB | 28.88% / 255.8 MiB |
| PostgreSQL mean sampled CPU / peak RAM | 28.26% / 62.44 MiB | 10.47% / 72.62 MiB |

In the first comparison, Mosquitto logged outgoing drops for the Java subscriber in both modes. The Java application queue peaked at 20 readings, with two active writers and zero waits for queue space.

These commands run the direct-write baseline at different rates.

```sh
python3 scripts/benchmark.py --devices 100 500
python3 scripts/benchmark.py --devices 100 500 1000 --warmup 10 --seconds 30 --drain 10 --repeats 3
python3 scripts/benchmark.py --devices 1000 --interval-ms 250 --seconds 20
python3 scripts/benchmark.py --devices 1000 --interval-ms 100 --seconds 20
```

The benchmark enables PostgreSQL commit timestamp tracking on an isolated database. The default workload uses a one-second publish interval, five seconds of warm-up, 15 seconds of measurement, and five seconds of drain. Compare runs under the same settings with other resource-intensive workloads stopped.

</details>

## What I learned

- Broker acknowledgments and database commits measure different stages. Counting distinct stored events can reveal a delivery gap even when every publish received an acknowledgment.
- Batching can lower tail latency under load because readings share transaction costs and the backlog clears faster.
- The broker can drop deliveries while the application queue still has space. Looking at queue depth alongside broker logs helped locate the pressure in the first comparison.

## Limitations

- When the application queue fills, the callback waits for space. This bounds pending work in Java, and sustained pressure can fill Mosquitto's delivery buffers.
- A batch write or acknowledgment failure stops batch ingestion and disconnects the subscriber. After restoring dependencies, run `docker compose restart backend`.
- Clean MQTT sessions and a nonpersistent broker can lose pending readings during a disruption. Replaying an event that committed before its acknowledgment can create a duplicate row.
- The local broker allows anonymous MQTT on a loopback-only port. PostgreSQL uses development credentials on the Compose network.
- Humidity is fixed. Energy estimates come from the simulated heater's wattage and run time.

## Future improvements

- Deduplicate replayed readings by event ID and test recovery after database or broker restarts.
- Add per-stage timing and broker queue metrics so a slow run shows where readings waited.
- Run longer benchmarks with the load generator and backend on separate hosts.

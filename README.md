# ThermoGrid

ThermoGrid ingests smart thermostat telemetry over MQTT and stores it in PostgreSQL. A Go simulator generates readings, Eclipse Mosquitto routes them, and a Java 21 Spring Boot service validates and writes them. The simulator models temperature drift, heater switching and energy use.

Across two 20-second comparisons with **1,000 concurrent devices** sending **10,000 readings/s**, batched writes increased committed throughput by **35–36%** and reduced p99 commit latency by **57–74%**. In the repeat, all **200,000 readings** were stored by the five-second drain deadline. See the [measured comparison](#measured-comparison) for both runs and the commands that reproduce them.

## Run the telemetry pipeline

Use Docker Engine with the Docker Compose plugin. The first run pulls images and downloads dependencies. Run the following from the project root to build the services, publish five readings under a fresh device ID and verify the stored rows.

```sh
sh scripts/smoke-test.sh
```

The Maven build runs the JUnit tests and the simulator image build runs the Go tests. The smoke check waits for the MQTT subscription and queries PostgreSQL for five rows with distinct event IDs and expected field values. If port 1883 is occupied, update the loopback port mapping in `compose.yaml` before starting the stack.

Inspect recent rows or send another five readings.

```sh
docker compose run --rm simulator -device-id thermostat-001 -count 5
docker compose exec postgres psql -U thermogrid -d thermogrid -c \
  'SELECT device_id, event_id, observed_at, indoor_celsius, hvac_state, estimated_energy_wh FROM telemetry ORDER BY id DESC LIMIT 10;'
```

If you have a local Java 21 JDK, Maven and Go 1.24+, you can also run the unit tests directly.

```sh
mvn -f backend/pom.xml test
(cd simulator && go test ./...)
```

Stop the services with `docker compose down`. The named PostgreSQL volume retains the rows across container restarts and recreation.

## Simulate a fleet

Run the same smoke test with 200 thermostats and five readings per thermostat. It verifies that all 200 MQTT connections overlapped and that PostgreSQL stored 1,000 distinct readings with five rows per thermostat.

```sh
sh scripts/smoke-test.sh 200 5
```

To choose a different publishing interval, run the simulator after the backend starts.

```sh
docker compose run --rm simulator -device-id lab -devices 200 -interval 500ms -count 5
```

Each device has its own goroutine, MQTT connection, timer and temperature. With multiple devices, the simulator appends a numeric suffix to the supplied device ID. The default interval is one second. A count of zero runs until interrupted. Each device waits for Mosquitto to acknowledge a reading before sending its next one, so its actual publishing rate can fall below the configured rate when acknowledgments slow down.

The simulator reports how many devices connected, the peak number of overlapping connections, failed devices, publish attempts and broker acknowledgments. One failed device exits and reports its error while the other devices finish. The simulator exits with a nonzero status if any device failed. The smoke test queries PostgreSQL separately to verify storage.

## Benchmark direct-write ingestion

Run the baseline on a machine with Python 3.10+, Docker and Docker Compose. Each run starts a fresh Compose stack and transient database, with no published MQTT port. The regular ThermoGrid stack and its volume are separate. Run comparable workloads with other resource-intensive workloads stopped.

```sh
python3 scripts/benchmark.py --devices 100 500
python3 scripts/benchmark.py --devices 100 500 1000 --warmup 10 --seconds 30 --drain 10 --repeats 3
```

The quick run uses five seconds of warm-up, 15 seconds of measurement, a five-second drain, and a one-second target publishing interval per device. The simulator starts connecting at the beginning of warm-up. Use `--interval-ms` to change its target interval. Devices wait for their own broker acknowledgment, so the configured target rate and the actual attempt rate are reported separately.

For each run, the script prints a `BASELINE` JSON line and writes the summary, simulator and backend logs, and resource samples under `benchmark-results/`. The session also records the Docker engine's CPU allocation, memory and architecture.

| Measurement | Definition |
| --- | --- |
| Attempted and acknowledged | Publications generated in the measurement window and the subset the broker acknowledged. |
| Persisted events per second | Unique measured events with a PostgreSQL commit timestamp inside the measurement window, divided by the window length. |
| Delivery and backlog | The report counts duplicate rows, commits after the measurement window, and publish attempts without an observed unique row by the drain deadline. A reading may arrive after that deadline. |
| p50, p95, p99 latency | Device-generated timestamp to the first PostgreSQL commit timestamp for each unique reading observed by the drain deadline. PostgreSQL records this timestamp during commit. The measurement ends before the database response reaches Java. |
| Database writes | Distinct insertion transactions and measured rows per transaction. The direct-write path uses one autocommit insert per reading. |
| CPU and memory | Docker samples for Java, PostgreSQL and Mosquitto taken inside the measurement window. Reported memory is peak sampled usage. |

Commit timestamp tracking is enabled for the isolated benchmark database. Use the same setting, device rate, durations and resource allocation when comparing implementations. In direct mode, pending readings are held by MQTT and client buffers while the callback writes to PostgreSQL.

### Measured baseline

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

Repeat the two 1,000-device workloads with:

```sh
python3 scripts/benchmark.py --devices 1000 --interval-ms 250 --seconds 20
python3 scripts/benchmark.py --devices 1000 --interval-ms 100 --seconds 20
```

## Compare batched ingestion

Run both ingestion modes on fresh Compose stacks using the same simulator load, warm-up, measurement window, drain and Docker resources. The PostgreSQL report uses distinct insertion transactions to measure actual rows per transaction for the measured events.

```sh
python3 scripts/benchmark.py --mode both --devices 1000 --interval-ms 100 --seconds 20
```

The regular stack starts in direct-write mode. To run its smoke test in batch mode, select that mode through Compose:

```sh
THERMOGRID_INGESTION_MODE=batch sh scripts/smoke-test.sh 200 5
```

| Benchmark option | Compose environment | Default |
| --- | --- | ---: |
| `--batch-size` | `THERMOGRID_INGESTION_BATCH_SIZE` | 16 readings |
| `--flush-ms` | `THERMOGRID_INGESTION_FLUSH_MS` | 2 ms |
| `--workers` | `THERMOGRID_INGESTION_WORKERS` | 2 workers |
| `--queue-capacity` | `THERMOGRID_INGESTION_QUEUE_CAPACITY` | 256 readings |

The batch callback validates each reading and submits it to a bounded FIFO. Each worker collects a batch up to the size limit or the oldest reading's flush deadline and writes it through HikariCP using a single transaction. During a burst, workers can write separate batches concurrently. Acknowledgments are sent in receive order after the corresponding commit, so a fast worker may have to wait for an older batch before acknowledging its own.

When the application queue is full, the callback waits for space. This bounds the application's pending readings and shifts sustained pressure toward MQTT, where broker buffers are finite. Mosquitto's in-flight delivery window also limits how many QoS 1 readings can reach the subscriber while Java has acknowledgments outstanding. A batch write or acknowledgment failure stops the batch pipeline and disconnects the subscriber. A clean session and abrupt shutdown can lose pending readings. A crash after a database commit but before acknowledgment can still lead to duplicates on replay.

The batched report includes the largest observed queue depth, peak active writers and how often the callback had to wait for queue space. These counters cover warm-up through shutdown. The PostgreSQL counts and latency report apply to the measured readings.

### Measured comparison

The first comparison ran on an Apple Silicon Docker host with 1,000 overlapping connections, a 100 ms send interval, five seconds of warm-up, a 20-second measurement window, and a five-second drain. Each mode attempted and received broker acknowledgments for 200,000 readings in this comparison.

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

Batching increased measured throughput by 35% and reduced p99 latency among committed readings by 57% in this pair. Mosquitto logged outgoing drops for the Java subscriber in both runs. Batch mode observed a peak queue depth of 20, two active writers and zero waits for application queue space. That points to pressure upstream of the application queue during this workload.

An independent repeat on the same host and configuration measured **7,374.40 direct vs. 9,999.60 batched commits/s**, for a 35.6% gain. The p99 among committed readings was 157.6 ms direct and 41.5 ms batched. The batch run persisted all 200,000 attempted readings by the drain deadline, with eight committing after the measurement window. The direct run attempted 200,107 readings and had 51,584 absent at the deadline. Across the two comparisons, batching improved measured throughput by 35.0–35.6%, and the number of readings absent at the drain deadline in batch mode ranged from 0 to 2,127.

## Ingestion and delivery

1. Go publishes JSON to `thermogrid/v1/devices/{deviceId}/telemetry` at MQTT QoS 1. The UUID identifies the observation and `observedAt` records when the simulator generated it.
2. Mosquitto routes the message to the Java subscription `thermogrid/v1/devices/+/telemetry`. The single-level wildcard matches any one device ID segment. Spring creates the telemetry table before the subscriber starts.
3. Jackson decodes the reading into a Java record. The backend checks field ranges and verifies that the payload device ID matches the topic. Invalid messages are logged and intentionally discarded.
4. In direct mode, the Eclipse Paho callback issues one parameterized `INSERT` through Spring's `JdbcTemplate` and returns after the autocommit. In batch mode, a worker commits several readings together. Both paths send the subscriber's acknowledgment to Mosquitto after the relevant database commit.

MQTT QoS 0 sends without acknowledgment. QoS 1 acknowledges delivery and may deliver a duplicate. QoS 2 adds a handshake to deduplicate delivery within the MQTT session. These guarantees apply to each MQTT hop independently of PostgreSQL. A simulator log means the broker acknowledged a publish. A database query verifies persistence.

## Operational limits

- Direct mode issues one insert per reading on the Paho callback thread. Both modes use Spring's HikariCP connection pool.
- A database failure can stop the subscription. After restoring the dependencies, run `docker compose restart backend`. Clean MQTT sessions and a nonpersistent broker can lose readings during disruptions.
- A publisher that resends the same event UUID can produce a duplicate row. A commit and an MQTT acknowledgment are separate operations.
- The local broker allows anonymous MQTT and publishes its port only on loopback. PostgreSQL uses development credentials on the Compose network.
- Humidity is a fixed model input. Energy is the assumed heater wattage multiplied by the heating time for the interval. These are simulator outputs.

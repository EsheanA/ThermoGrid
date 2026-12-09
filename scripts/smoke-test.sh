#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

device_count=${1:-1}
readings_per_device=${2:-5}
if [ "$#" -gt 2 ]; then
    printf 'Usage: sh scripts/smoke-test.sh [devices] [readings-per-device]\n' >&2
    exit 2
fi
for value in "$device_count" "$readings_per_device"; do
    case "$value" in
        ''|0*|*[!0-9]*) printf 'Use positive integers for device and reading counts.\n' >&2; exit 2 ;;
    esac
done
expected_readings=$((device_count * readings_per_device))

docker compose up --build --wait backend
backend_id=$(docker compose ps -q backend)
started_at=$(docker inspect --format '{{.State.StartedAt}}' "$backend_id")

attempt=0
while :; do
    backend_logs=$(docker compose logs --no-color --since "$started_at" backend 2>&1)
    case "$backend_logs" in
        *"Subscribed to telemetry at thermogrid/v1/devices/+/telemetry"*) break ;;
    esac
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 30 ] || [ "$(docker inspect --format '{{.State.Running}}' "$backend_id")" != true ]; then
        printf 'The Java telemetry subscriber did not become ready.\n%s\n' "$backend_logs" >&2
        exit 1
    fi
    sleep 1
done

device_id="smoke-$(date +%s)-$$"
simulator_output=$(
    docker compose run --build --rm -T simulator -device-id "$device_id" \
        -devices "$device_count" -count "$readings_per_device"
) || { printf '%s\n' "$simulator_output" >&2; exit 1; }
printf '%s\n' "$simulator_output"
expected_summary="Fleet summary requested=$device_count connected=$device_count peak_connected=$device_count failed=0 attempted=$expected_readings acknowledged=$expected_readings"
case "$simulator_output" in
    *"$expected_summary"*) ;;
    *) printf 'The simulator did not reach the expected connection and publish counts.\n' >&2; exit 1 ;;
esac

expected="$expected_readings:$expected_readings:$expected_readings:$device_count"
for attempt in $(seq 1 15); do
    result=$(
        docker compose exec -T postgres psql -XAt -U thermogrid -d thermogrid \
            -v ON_ERROR_STOP=1 -v device_id="$device_id" -v readings_per_device="$readings_per_device" <<'SQL'
WITH readings AS (
    SELECT * FROM telemetry
    WHERE device_id = :'device_id' OR starts_with(device_id, :'device_id' || '-')
),
complete_devices AS (
    SELECT device_id FROM readings
    GROUP BY device_id
    HAVING count(*) = :'readings_per_device'::bigint
)
SELECT concat_ws(':',
    count(*),
    count(DISTINCT event_id),
    count(*) FILTER (WHERE observed_at <= CURRENT_TIMESTAMP
        AND indoor_celsius BETWEEN 8 AND 35
        AND target_celsius = 21
        AND humidity_percent = 45
        AND hvac_state IN ('HEATING', 'IDLE')
        AND estimated_energy_wh >= 0),
    (SELECT count(*) FROM complete_devices))
FROM readings;
SQL
    )
    if [ "$result" = "$expected" ]; then
        printf 'Verified %s persisted readings with distinct event IDs across %s devices for %s.\n' \
            "$expected_readings" "$device_count" "$device_id"
        exit 0
    fi
    sleep 1
done

printf 'Smoke check failed for %s. Rows:distinct:valid:complete-devices = %s (expected %s).\n' \
    "$device_id" "$result" "$expected" >&2
docker compose logs --tail 30 backend >&2
exit 1

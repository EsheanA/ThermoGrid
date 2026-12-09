package io.thermogrid;

import java.time.Instant;
import java.util.UUID;
import java.util.regex.Pattern;

record TelemetryEvent(
        UUID eventId,
        String deviceId,
        Instant observedAt,
        Double indoorCelsius,
        Double targetCelsius,
        Double humidityPercent,
        HvacState hvacState,
        Double estimatedEnergyWh
) {
    private static final Pattern DEVICE_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");

    enum HvacState {
        IDLE, HEATING
    }

    void validate() {
        if (eventId == null || observedAt == null || hvacState == null) {
            throw new IllegalArgumentException("eventId, observedAt and hvacState are required");
        }
        if (deviceId == null || !DEVICE_ID.matcher(deviceId).matches()) {
            throw new IllegalArgumentException("invalid deviceId");
        }
        requireRange("indoorCelsius", indoorCelsius, -50, 80);
        requireRange("targetCelsius", targetCelsius, 5, 40);
        requireRange("humidityPercent", humidityPercent, 0, 100);
        requireRange("estimatedEnergyWh", estimatedEnergyWh, 0, Double.MAX_VALUE);
    }

    private static void requireRange(String field, Double value, double min, double max) {
        if (value == null || !Double.isFinite(value) || value < min || value > max) {
            throw new IllegalArgumentException("invalid " + field);
        }
    }
}

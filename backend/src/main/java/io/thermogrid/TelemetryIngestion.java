package io.thermogrid;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.List;

@Component
class TelemetryIngestion {
    static final String TOPIC_PREFIX = "thermogrid/v1/devices/";
    static final String TOPIC_SUFFIX = "/telemetry";
    private static final String INSERT = """
            INSERT INTO telemetry
                (event_id, device_id, observed_at, indoor_celsius, target_celsius,
                 humidity_percent, hvac_state, estimated_energy_wh)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;
    private static final Logger log = LoggerFactory.getLogger(TelemetryIngestion.class);

    private final ObjectReader reader;
    private final JdbcTemplate jdbc;

    TelemetryIngestion(ObjectMapper mapper, JdbcTemplate jdbc) {
        this.reader = mapper.readerFor(TelemetryEvent.class);
        this.jdbc = jdbc;
    }

    void ingest(String topic, byte[] payload) {
        TelemetryEvent event = decode(topic, payload);
        if (event == null) {
            return;
        }
        try {
            jdbc.update(INSERT, event.eventId(), event.deviceId(), event.observedAt().atOffset(ZoneOffset.UTC),
                    event.indoorCelsius(), event.targetCelsius(), event.humidityPercent(),
                    event.hvacState().name(), event.estimatedEnergyWh());
        } catch (DataAccessException e) {
            log.error("Telemetry insert failed for event {} and device {}", event.eventId(), event.deviceId(), e);
            throw e;
        }
    }

    TelemetryEvent decode(String topic, byte[] payload) {
        TelemetryEvent event;
        try {
            event = reader.readValue(payload);
            if (event == null) {
                throw new IllegalArgumentException("expected a JSON object");
            }
            event.validate();
            if (!topic.equals(TOPIC_PREFIX + event.deviceId() + TOPIC_SUFFIX)) {
                throw new IllegalArgumentException("deviceId does not match the topic");
            }
        } catch (IOException | IllegalArgumentException e) {
            // A malformed event cannot succeed on redelivery. Avoid logging the raw payload.
            log.warn("Discarding invalid telemetry on {} ({})", topic,
                    e instanceof IOException ? "invalid JSON or field type" : e.getMessage());
            return null;
        }
        return event;
    }

    void storeBatch(List<TelemetryEvent> events, TransactionTemplate transaction) {
        transaction.executeWithoutResult(status -> jdbc.batchUpdate(INSERT, events, events.size(),
                TelemetryIngestion::bind));
    }

    private static void bind(PreparedStatement statement, TelemetryEvent event) throws SQLException {
        statement.setObject(1, event.eventId());
        statement.setString(2, event.deviceId());
        statement.setObject(3, event.observedAt().atOffset(ZoneOffset.UTC));
        statement.setDouble(4, event.indoorCelsius());
        statement.setDouble(5, event.targetCelsius());
        statement.setDouble(6, event.humidityPercent());
        statement.setString(7, event.hvacState().name());
        statement.setDouble(8, event.estimatedEnergyWh());
    }
}

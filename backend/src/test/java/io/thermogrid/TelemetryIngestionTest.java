package io.thermogrid;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class TelemetryIngestionTest {
    private static final String TOPIC = "thermogrid/v1/devices/demo-1/telemetry";
    private static final String PAYLOAD = """
            {
                "eventId": "0fd44d59-71ca-4dd7-8075-20407036f1c0",
                "deviceId": "demo-1",
                "observedAt": "2026-01-01T00:00:00.123456Z",
                "indoorCelsius": 19.5,
                "targetCelsius": 21.0,
                "humidityPercent": 45.0,
                "hvacState": "HEATING",
                "estimatedEnergyWh": 0.25
            }
            """;

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final TelemetryIngestion ingestion = new TelemetryIngestion(JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build(), jdbc);

    @Test
    void insertsValidEventWithTypedParameters() {
        ingest(TOPIC, PAYLOAD);

        verify(jdbc).update(contains("INSERT INTO telemetry"),
                eq(UUID.fromString("0fd44d59-71ca-4dd7-8075-20407036f1c0")),
                eq("demo-1"), eq(OffsetDateTime.parse("2026-01-01T00:00:00.123456Z")),
                eq(19.5), eq(21.0), eq(45.0), eq("HEATING"), eq(0.25));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{", "null", "{}"})
    void discardsMalformedOrIncompletePayload(String payload) {
        ingest(TOPIC, payload);

        verifyNoInteractions(jdbc);
    }

    @Test
    void discardsInvalidHumidityAndNumericHvacState() {
        ingest(TOPIC, PAYLOAD.replace("45.0", "105.0"));
        ingest(TOPIC, PAYLOAD.replace("\"HEATING\"", "1"));

        verifyNoInteractions(jdbc);
    }

    @Test
    void discardsEventWhenTopicAndPayloadDisagree() {
        ingest("thermogrid/v1/devices/demo-2/telemetry", PAYLOAD);

        verifyNoInteractions(jdbc);
    }

    @Test
    void databaseFailureReachesTheMqttCallback() {
        when(jdbc.update(anyString(), any(Object[].class)))
                .thenThrow(new DataAccessResourceFailureException("database unavailable"));

        assertThrows(DataAccessResourceFailureException.class, () -> ingest(TOPIC, PAYLOAD));
    }

    private void ingest(String topic, String json) {
        ingestion.ingest(topic, json.getBytes(StandardCharsets.UTF_8));
    }
}

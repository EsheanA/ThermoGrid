package io.thermogrid;

import jakarta.annotation.PreDestroy;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;

@Component
class TelemetrySubscriber implements ApplicationRunner, MqttCallback {
    private static final Logger log = LoggerFactory.getLogger(TelemetrySubscriber.class);
    private static final String TOPIC_FILTER = TelemetryIngestion.TOPIC_PREFIX + "+" + TelemetryIngestion.TOPIC_SUFFIX;
    private static final int QOS = 1;

    private final TelemetryIngestion ingestion;
    private final String brokerUrl;
    private final String mode;
    private final BatchIngestion batch;
    private MqttClient client;

    TelemetrySubscriber(TelemetryIngestion ingestion, PlatformTransactionManager transactionManager,
                        @Value("${thermogrid.mqtt.url}") String brokerUrl,
                        @Value("${thermogrid.ingestion.mode}") String mode,
                        @Value("${thermogrid.ingestion.queue-capacity}") int capacity,
                        @Value("${thermogrid.ingestion.batch-size}") int batchSize,
                        @Value("${thermogrid.ingestion.flush-ms}") long flushMs,
                        @Value("${thermogrid.ingestion.workers}") int workers) {
        this.ingestion = ingestion;
        this.brokerUrl = brokerUrl;
        this.mode = mode;
        if ("batch".equals(mode)) {
            var transaction = new TransactionTemplate(transactionManager);
            this.batch = new BatchIngestion(capacity, batchSize, Duration.ofMillis(flushMs), workers,
                    events -> ingestion.storeBatch(events, transaction), this::batchFailed);
        } else if ("direct".equals(mode)) {
            this.batch = null;
        } else {
            throw new IllegalArgumentException("Unknown ingestion mode: " + mode);
        }
    }

    @Override
    public void run(ApplicationArguments args) throws MqttException {
        client = new MqttClient(brokerUrl, "thermogrid-ingest", new MemoryPersistence());
        client.setTimeToWait(10_000);
        client.setCallback(this);
        client.setManualAcks(batch != null);

        MqttConnectOptions options = new MqttConnectOptions();
        options.setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1);
        options.setCleanSession(true);
        options.setConnectionTimeout(5);
        client.connect(options);
        if (batch != null) {
            batch.start();
        }
        client.subscribe(TOPIC_FILTER, QOS);
        log.info("Telemetry ingestion mode={}", mode);
        log.info("Subscribed to telemetry at {}", TOPIC_FILTER);
    }

    @Override
    public void messageArrived(String topic, MqttMessage message) throws InterruptedException {
        if (batch == null) {
            ingestion.ingest(topic, message.getPayload());
            return;
        }
        int packetId = message.getId();
        int qos = message.getQos();
        batch.submit(ingestion.decode(topic, message.getPayload()),
                () -> client.messageArrivedComplete(packetId, qos));
    }

    @Override
    public void connectionLost(Throwable cause) {
        if (batch != null) {
            batch.close();
        }
        log.error("Telemetry subscription lost. Restore dependencies and restart the backend.", cause);
    }

    private void batchFailed(Exception cause) {
        log.error("Telemetry batch pipeline failed", cause);
        try {
            if (client.isConnected()) {
                client.disconnectForcibly(0, 1_000);
            }
        } catch (MqttException e) {
            log.warn("Unable to disconnect the failed MQTT subscription", e);
        }
    }

    @Override
    public void deliveryComplete(IMqttDeliveryToken token) {
        // This MQTT client only subscribes.
    }

    @PreDestroy
    void close() throws MqttException {
        if (batch != null) {
            batch.close();
            BatchIngestion.Stats stats = batch.stats();
            log.info("Batch stats peak_queued={} peak_writers={} queue_full_waits={}",
                    stats.peakQueued(), stats.peakWriters(), stats.queueFullWaits());
        }
        if (client == null) {
            return;
        }
        try {
            if (client.isConnected()) {
                client.disconnect(2_000);
            }
        } finally {
            client.close();
        }
    }
}

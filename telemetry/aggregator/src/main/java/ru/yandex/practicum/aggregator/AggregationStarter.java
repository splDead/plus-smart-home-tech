package ru.yandex.practicum.aggregator;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);

    private final Consumer<String, SensorEventAvro> consumer;
    private final Producer<String, SpecificRecordBase> producer;
    private final SnapshotAggregator aggregator;

    private final Map<TopicPartition, OffsetAndMetadata> processedOffsets = new HashMap<>();

    @Value("${aggregator.kafka.topics.sensors}")
    private String sensorsTopic;

    @Value("${aggregator.kafka.topics.snapshots}")
    private String snapshotsTopic;

    public void start() {
        stopOnShutdown(Thread.currentThread());
        try {
            consumer.subscribe(List.of(sensorsTopic));
            while (true) {
                ConsumerRecords<String, SensorEventAvro> records = consumer.poll(POLL_TIMEOUT);
                if (!records.isEmpty()) {
                    process(records);
                    consumer.commitSync(processedOffsets);
                }
            }
        } catch (WakeupException ignored) {
        } catch (Exception e) {
            log.error("Failed to process sensor events", e);
        } finally {
            try {
                producer.flush();
                consumer.commitSync(processedOffsets);
            } finally {
                log.info("Closing consumer");
                consumer.close();
                log.info("Closing producer");
                producer.close();
            }
        }
    }

    private void process(ConsumerRecords<String, SensorEventAvro> records)
            throws ExecutionException, InterruptedException {
        List<Future<RecordMetadata>> sends = new ArrayList<>();
        Map<TopicPartition, OffsetAndMetadata> batchOffsets = new HashMap<>();
        for (ConsumerRecord<String, SensorEventAvro> record : records) {
            aggregator.updateState(record.value()).ifPresent(snapshot -> sends.add(send(snapshot)));
            batchOffsets.put(new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1));
        }
        producer.flush();
        for (Future<RecordMetadata> send : sends) {
            send.get();
        }
        processedOffsets.putAll(batchOffsets);
        log.info("Processed {} events, saved {} snapshots", records.count(), sends.size());
    }

    private Future<RecordMetadata> send(SensorsSnapshotAvro snapshot) {
        return producer.send(new ProducerRecord<>(snapshotsTopic, null,
                snapshot.getTimestamp().toEpochMilli(), snapshot.getHubId(), snapshot));
    }

    private void stopOnShutdown(Thread pollThread) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                pollThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
    }
}

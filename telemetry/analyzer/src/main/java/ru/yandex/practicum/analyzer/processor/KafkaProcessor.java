package ru.yandex.practicum.analyzer.processor;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.Schema;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import ru.yandex.practicum.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.kafka.deserializer.BaseAvroDeserializer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

@Slf4j
abstract class KafkaProcessor<T extends SpecificRecordBase> implements Runnable {

    private final AnalyzerProperties.Consumer settings;
    private final KafkaConsumer<String, T> consumer;
    private volatile CountDownLatch finished = new CountDownLatch(0);

    protected KafkaProcessor(String bootstrapServers, AnalyzerProperties.Consumer settings, Schema schema) {
        this.settings = settings;
        Map<String, Object> config = new HashMap<>(settings.properties());
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        this.consumer = new KafkaConsumer<>(config, new StringDeserializer(), new BaseAvroDeserializer<>(schema));
    }

    protected abstract void process(ConsumerRecords<String, T> records);

    @Override
    public void run() {
        finished = new CountDownLatch(1);
        try {
            consumer.subscribe(List.of(settings.topic()));
            while (true) {
                process(consumer.poll(settings.pollTimeout()));
            }
        } catch (WakeupException e) {
            log.info("Stopping consumer of topic {}", settings.topic());
        } finally {
            try {
                consumer.close();
            } finally {
                finished.countDown();
            }
        }
    }

    protected void commit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        try {
            consumer.commitSync(offsets);
        } catch (WakeupException e) {
            consumer.commitSync(offsets);
            throw e;
        } catch (CommitFailedException | RebalanceInProgressException e) {
            log.warn("Offsets {} are not committed because of a rebalance", offsets, e);
        }
    }

    @PreDestroy
    void stop() throws InterruptedException {
        consumer.wakeup();
        finished.await();
    }
}

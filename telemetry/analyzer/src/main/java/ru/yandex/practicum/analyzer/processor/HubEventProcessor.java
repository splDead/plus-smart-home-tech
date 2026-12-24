package ru.yandex.practicum.analyzer.processor;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.analyzer.config.AnalyzerProperties;
import ru.yandex.practicum.analyzer.service.HubEventService;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;

import java.util.HashMap;
import java.util.Map;

@Component
public class HubEventProcessor extends KafkaProcessor<HubEventAvro> {

    private final HubEventService hubEventService;

    public HubEventProcessor(AnalyzerProperties properties, HubEventService hubEventService) {
        super(properties.kafka().bootstrapServers(), properties.kafka().hubs(), HubEventAvro.getClassSchema());
        this.hubEventService = hubEventService;
    }

    @Override
    protected void process(ConsumerRecords<String, HubEventAvro> records) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (ConsumerRecord<String, HubEventAvro> record : records) {
            hubEventService.handle(record.value());
            offsets.put(new TopicPartition(record.topic(), record.partition()),
                    new OffsetAndMetadata(record.offset() + 1));
        }
        if (!offsets.isEmpty()) {
            commit(offsets);
        }
    }
}

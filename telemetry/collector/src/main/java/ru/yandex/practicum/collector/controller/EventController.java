package ru.yandex.practicum.collector.controller;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.yandex.practicum.collector.dto.hub.HubEvent;
import ru.yandex.practicum.collector.dto.sensor.SensorEvent;
import ru.yandex.practicum.collector.mapper.EventMapper;

import java.time.Instant;
import java.util.concurrent.ExecutionException;

@Slf4j
@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventController {

    private final Producer<String, SpecificRecordBase> producer;

    @Value("${collector.kafka.topics.sensors}")
    private String sensorsTopic;

    @Value("${collector.kafka.topics.hubs}")
    private String hubsTopic;

    @PostMapping("/sensors")
    public void collectSensorEvent(@Valid @RequestBody SensorEvent event) {
        log.info("Sensor event: {}", event);
        send(sensorsTopic, event.getHubId(), event.getTimestamp(), EventMapper.toAvro(event));
    }

    @PostMapping("/hubs")
    public void collectHubEvent(@Valid @RequestBody HubEvent event) {
        log.info("Hub event: {}", event);
        send(hubsTopic, event.getHubId(), event.getTimestamp(), EventMapper.toAvro(event));
    }

    private void send(String topic, String key, Instant timestamp, SpecificRecordBase value) {
        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), key, value);
        try {
            RecordMetadata metadata = producer.send(record).get();
            log.info("Event from hub {} saved to topic {}, partition {}, offset {}",
                    key, metadata.topic(), metadata.partition(), metadata.offset());
        } catch (ExecutionException e) {
            log.error("Failed to send event from hub {} to topic {}", key, topic, e.getCause());
            throw new KafkaException("Failed to send event to topic " + topic, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while sending event to topic " + topic, e);
        }
    }
}

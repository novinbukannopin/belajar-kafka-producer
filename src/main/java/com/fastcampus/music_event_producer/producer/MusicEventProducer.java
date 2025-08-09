package com.fastcampus.music_event_producer.producer;

import com.fastcampus.music_event_producer.domain.MusicEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Component
@Slf4j
public class MusicEventProducer {

    KafkaTemplate<String, String> kafkaTemplate;
    ObjectMapper om;

    @Value( "${spring.kafka.topic}")
    private String topic;

    public MusicEventProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.om = new ObjectMapper();
    }

    public CompletableFuture<SendResult<String, String>> sendMusicEvent(MusicEvent musicEvent) throws JsonProcessingException {
        String key = "music-event-" + musicEvent.musicEventId().toString();
        String value = om.writeValueAsString(musicEvent);

        return kafkaTemplate.send(createProducerRecord(key, value, topic))
                .whenComplete((result, exception) -> {
                    if (exception != null) {
                        handleFailure(key, value, exception);
                    } else {
                        handleSuccess(key, value, result);
                    }
                });
    };

    private void handleFailure(String key, String value, Throwable exception) {
        log.error("Failed to send message: key={}, value={}, error={}", key, value, exception.getMessage());
    }

    private void handleSuccess( String key, String value, SendResult<String, String> result) {
        log.info("Message sent successfully: key={}, value={}, partition={}, offset={}",
                key, value, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
    }

    private ProducerRecord<String, String> createProducerRecord(String key, String value, String topic){
        RecordHeader headerEventSource = new RecordHeader("event-source", "API".getBytes());
        RecordHeader headerUser = new RecordHeader("user", "anonymous".getBytes());
        RecordHeader headerLabel = new RecordHeader("label", "fastcampus".getBytes());
        RecordHeader headerTimestamp = new RecordHeader("timestamp", String.valueOf(System.currentTimeMillis()).getBytes());

        List<Header> headers = List.of(headerEventSource, headerUser, headerLabel, headerTimestamp);
        return new ProducerRecord<>(topic, null, key, value, headers);
    }
}

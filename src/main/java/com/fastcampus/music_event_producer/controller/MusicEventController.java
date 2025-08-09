package com.fastcampus.music_event_producer.controller;

import com.fastcampus.music_event_producer.domain.MusicEvent;
import com.fastcampus.music_event_producer.producer.MusicEventProducer;
import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Slf4j
public class MusicEventController {

    @Autowired
    MusicEventProducer producer;

    @PostMapping("/v1/music-event")
    public ResponseEntity<MusicEvent> postMusicEvent(
            @RequestBody MusicEvent musicEvent
    ) throws JsonProcessingException {
        log.info("Received request: {}", musicEvent);

        producer.sendMusicEvent(musicEvent);

        log.info("Sent response: {}", musicEvent);
        return ResponseEntity.status(HttpStatus.CREATED).body(musicEvent);
    }
}

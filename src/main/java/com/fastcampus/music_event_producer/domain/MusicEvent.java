package com.fastcampus.music_event_producer.domain;

public record MusicEvent (
    Integer musicEventId,
    MusicEventType musicEventType,

    Music music
) {

}

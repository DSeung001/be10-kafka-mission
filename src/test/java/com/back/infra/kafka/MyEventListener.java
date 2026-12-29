package com.back.infra.kafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.CountDownLatch;

@Component
public class MyEventListener {

    private final CountDownLatch latch = new CountDownLatch(1);
    private MyEvent receivedEvent;

    // 토픽 = 레코드들이 저장되는 저장소
    // 카프카에서 이벤트를 레코드로 칭함
    // MyEvent 레코드들을 받는 컨슈머
    @KafkaListener(topics = "MyEvent")
    public void handle(MyEvent event) {
        System.out.println("handle MyEvent: " + event.msg());
        this.receivedEvent = event;
        latch.countDown();
    }

    public CountDownLatch getLatch() {
        return latch;
    }

    public MyEvent getReceivedEvent() {
        return receivedEvent;
    }
}

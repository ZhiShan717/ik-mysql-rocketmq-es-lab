package com.example.iksync;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import static com.example.iksync.Models.*;

@Component
public class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final SyncStore store;
    private final RocketMQTemplate mq;
    private final ObjectMapper mapper;
    private final String topic;

    public OutboxPublisher(SyncStore store, RocketMQTemplate mq, ObjectMapper mapper,
                           @Value("${lab.topic}") String topic) {
        this.store = store;
        this.mq = mq;
        this.mapper = mapper;
        this.topic = topic;
    }

    @Scheduled(fixedDelayString = "${lab.outbox-delay-ms}", initialDelay = 1000)
    public void publishCommitted() {
        // This nontransactional poll uses READ_COMMITTED; uncommitted rows are invisible.
        for (Pending row : store.pending()) {
            try {
                String json = mapper.writeValueAsString(new ChangeEvent(row.eventId(), row.dishId(), row.version()));
                SendResult sent = mq.syncSend(topic, MessageBuilder.withPayload(json)
                        .setHeader(RocketMQHeaders.KEYS, row.eventId()).build(), 10000);
                if (sent.getSendStatus() != SendStatus.SEND_OK) {
                    throw new IllegalStateException("Broker send status: " + sent.getSendStatus());
                }
                store.sent(row, sent);
                log.info("OUTBOX SENT eventId={} dishId={} version={} msgId={}",
                        row.eventId(), row.dishId(), row.version(), sent.getMsgId());
            } catch (Exception failure) {
                store.sendFailed(row, failure);
                log.warn("OUTBOX PENDING eventId={} reason={}", row.eventId(), errorText(failure));
            }
        }
    }
}

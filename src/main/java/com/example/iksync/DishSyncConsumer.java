package com.example.iksync;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQPushConsumerLifecycleListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import static com.example.iksync.Models.*;

@Component
@RocketMQMessageListener(topic = "${lab.topic}", consumerGroup = "${lab.consumer-group}",
        consumeThreadNumber = 2, consumeThreadMax = 2)
public class DishSyncConsumer implements RocketMQListener<MessageExt>, RocketMQPushConsumerLifecycleListener {
    private static final Logger log = LoggerFactory.getLogger(DishSyncConsumer.class);
    private final SyncStore store;
    private final EsGateway es;
    private final ObjectMapper mapper;

    public DishSyncConsumer(SyncStore store, EsGateway es, ObjectMapper mapper) {
        this.store = store;
        this.es = es;
        this.mapper = mapper;
    }

    @Override
    public void prepareStart(DefaultMQPushConsumer consumer) {
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeMessageBatchMaxSize(1);
    }

    @Override
    public void onMessage(MessageExt message) {
        ChangeEvent event = null;
        Long version = null;
        Integer httpStatus = null;
        String outcome = "FAILED";
        Exception failure = null;
        try {
            event = mapper.readValue(message.getBody(), ChangeEvent.class);
            checkId(event.dishId());
            Dish latest = store.find(event.dishId(), false);
            if (latest == null || latest.version() < event.version()) {
                throw new IllegalStateException("Committed dish/version is not available");
            }
            version = latest.version();
            HttpResult result = es.index(latest);
            httpStatus = result.httpStatus();
            if (httpStatus >= 200 && httpStatus < 300) {
                outcome = "APPLIED";
            } else if (httpStatus == 409 && "version_conflict_engine_exception".equals(
                    result.body().path("error").path("type").asText())) {
                outcome = "STALE_SKIPPED";
            } else {
                throw new IllegalStateException("ES HTTP " + httpStatus + ": " + result.body());
            }
        } catch (Exception error) {
            failure = error;
        }
        // Persist the actual callback metadata before returning or requesting broker retry.
        store.attempt(event, message, version, httpStatus, outcome, failure);
        log.info("SYNC source=MQ outcome={} dishId={} msgId={} reconsumeTimes={} dbVersion={} esHttpStatus={}",
                outcome, event == null ? null : event.dishId(), message.getMsgId(),
                message.getReconsumeTimes(), version, httpStatus);
        if (failure != null) {
            throw new IllegalStateException("Dish sync failed; request RocketMQ redelivery", failure);
        }
    }
}
